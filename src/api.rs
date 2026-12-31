//! The HTTP API. Only KairoX calls it, with the token the two share.
//!
//! | Request                    | What it does |
//! |----------------------------|--------------|
//! | `POST /events`             | save events: a list, or `{"stream": ..., "events": [...]}` |
//! | `POST /events/query`       | search, a page at a time |
//! | `POST /events/count`       | count, in total or per time step and group |
//! | `GET  /events/streams`     | streams and how long they are kept |
//! | `PUT  /events/streams/{s}` | `{"retention_days": 365}`, or `null` for ever |
//! | `POST /alarms`             | save steps of alarms, like events |
//! | `POST /alarms/active`      | the alarms that are open now |
//! | `POST /alarms/query`       | search the steps, a page at a time |
//! | `POST /alarms/history`     | one alarm: its steps, how long, who |
//! | `POST /alarms/rebuild`     | work out the present state from the steps again |
//! | `GET  /status`             | version, Cassandra, events waiting on disk |
//! | `GET  /health`             | 200 while the process answers (no token) |

use crate::alarm::{NewAlarm, step_json};
use crate::alarms;
use crate::buffer::{Saved, Saver};
use crate::event::{Event, NewEvent, check_stream, now_micros};
use crate::query::{self, Query, QueryError};
use crate::store::{Error, Store};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::sync::Arc;
use subtle::ConstantTimeEq;

const MAX_EVENTS: usize = 10_000;
const MAX_BODY: usize = 32 << 20;
/// Problems listed in one answer.
const MAX_ERRORS: usize = 20;

#[derive(Clone)]
pub struct App {
    pub store: Arc<dyn Store>,
    pub saver: Arc<Saver>,
    pub token: Arc<str>,
}

pub fn router(app: App) -> Router {
    Router::new()
        .route("/events", post(save))
        .route("/events/query", post(search))
        .route("/events/count", post(count))
        .route("/events/streams", get(streams))
        .route("/events/streams/{stream}", put(set_stream))
        .route("/alarms", post(save_alarms))
        .route("/alarms/active", post(active))
        .route("/alarms/query", post(search_alarms))
        .route("/alarms/history", post(history))
        .route("/alarms/rebuild", post(rebuild))
        .route("/status", get(status))
        .layer(axum::middleware::from_fn_with_state(app.clone(), check_token))
        .route("/health", get(|| async { "ok" }))
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(app)
}

fn errors(code: StatusCode, list: Vec<String>) -> Response {
    (code, Json(json!({ "errors": list }))).into_response()
}

fn invalid(e: impl std::fmt::Display) -> Response {
    errors(StatusCode::BAD_REQUEST, vec![e.to_string()])
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let code = match self {
            Error::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Error::Other(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        errors(code, vec![self.to_string()])
    }
}

impl IntoResponse for QueryError {
    fn into_response(self) -> Response {
        match self {
            QueryError::Invalid(e) => invalid(e),
            QueryError::Store(e) => e.into_response(),
        }
    }
}

async fn check_token(State(app): State<App>, req: Request, next: Next) -> Response {
    let given = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).unwrap_or_default();
    let given = given.strip_prefix("Bearer ").unwrap_or_default();
    if !bool::from(given.as_bytes().ct_eq(app.token.as_bytes())) {
        return errors(StatusCode::UNAUTHORIZED, vec!["this service only answers KairoX".into()]);
    }
    next.run(req).await
}

fn parse<T: DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body).map_err(|e| invalid(format!("invalid request: {e}")))
}

/// The list in a request: itself, or under `name` beside a stream for all.
fn list(body: &Bytes, name: &str) -> Result<(Option<String>, Vec<Value>), Response> {
    let shape = || invalid(format!("send a list of {name}, or {{\"stream\": \"name\", \"{name}\": [...]}}"));
    let (stream, list) = match parse::<Value>(body)? {
        Value::Array(l) => (None, l),
        Value::Object(mut o) => {
            let (stream, list) = (o.remove("stream"), o.remove(name));
            if let Some(k) = o.keys().next() {
                return Err(invalid(format!("unknown field '{k}' beside stream and {name}")));
            }
            match (stream, list) {
                (None, Some(Value::Array(l))) => (None, l),
                (Some(Value::String(s)), Some(Value::Array(l))) => (Some(s), l),
                _ => return Err(shape()),
            }
        }
        _ => return Err(shape()),
    };
    if list.len() > MAX_EVENTS {
        return Err(errors(StatusCode::PAYLOAD_TOO_LARGE, vec![format!("at most {MAX_EVENTS} {name} in one request")]));
    }
    Ok((stream, list))
}

/// Save a list of events or alarm steps.
async fn save_list<T: DeserializeOwned>(
    app: &App,
    body: &Bytes,
    name: &str,
    check: impl Fn(T, Option<&str>, i64) -> Result<Event, String>,
) -> Response {
    let (stream, list) = match list(body, name) {
        Ok(l) => l,
        Err(r) => return r,
    };
    let received = now_micros();
    let (mut events, mut wrong) = (Vec::with_capacity(list.len()), vec![]);
    for (i, v) in list.into_iter().enumerate() {
        let e = serde_json::from_value::<T>(v).map_err(|e| e.to_string());
        // The later of two steps with the same time counts as received later.
        match e.and_then(|e| check(e, stream.as_deref(), received + i as i64)) {
            Ok(e) => events.push(e),
            Err(e) if wrong.len() < MAX_ERRORS => wrong.push(format!("{name}[{i}]: {e}")),
            Err(_) => break,
        }
    }
    // All or nothing, so a sender never has to work out what was kept.
    if !wrong.is_empty() {
        return errors(StatusCode::BAD_REQUEST, wrong);
    }
    let n = events.len();
    if n == 0 {
        return Json(json!({ "saved": 0 })).into_response();
    }
    match app.saver.save(events).await {
        Ok(Saved::Stored) => Json(json!({ "saved": n })).into_response(),
        Ok(Saved::Waiting) => (StatusCode::ACCEPTED, Json(json!({ "saved": n, "waiting": true }))).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn save(State(app): State<App>, body: Bytes) -> Response {
    save_list(&app, &body, "events", NewEvent::check).await
}

async fn save_alarms(State(app): State<App>, body: Bytes) -> Response {
    save_list(&app, &body, "alarms", NewAlarm::check).await
}

async fn active(State(app): State<App>, body: Bytes) -> Response {
    let q = match parse(&body) {
        Ok(q) => q,
        Err(r) => return r,
    };
    match alarms::active(app.store.as_ref(), q, now_micros()).await {
        Ok(a) => Json(json!({ "alarms": a.alarms, "total": a.total, "waiting": app.saver.waiting() })).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn search_alarms(State(app): State<App>, body: Bytes) -> Response {
    let mut q: Query = match parse(&body) {
        Ok(q) => q,
        Err(r) => return r,
    };
    q.filter.alarm_steps = true;
    match query::search(app.store.as_ref(), q, now_micros()).await {
        Ok(p) => {
            let steps: Vec<Value> = p.events.iter().map(step_json).collect();
            Json(json!({ "alarms": steps, "next": p.next, "read": p.read, "waiting": app.saver.waiting() }))
                .into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn history(State(app): State<App>, body: Bytes) -> Response {
    let q = match parse(&body) {
        Ok(q) => q,
        Err(r) => return r,
    };
    match alarms::history(app.store.as_ref(), q, now_micros()).await {
        Ok(h) => {
            let steps: Vec<Value> = h.steps.iter().map(step_json).collect();
            let times: Vec<Value> = h.occurrences.iter().map(|o| o.json()).collect();
            Json(
                json!({ "occurrences": times, "steps": steps, "complete": h.complete, "waiting": app.saver.waiting() }),
            )
            .into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn rebuild(State(app): State<App>, body: Bytes) -> Response {
    let q = match parse(&body) {
        Ok(q) => q,
        Err(r) => return r,
    };
    match alarms::rebuild(app.store.as_ref(), q, now_micros()).await {
        Ok((steps, next)) => Json(json!({ "steps": steps, "next": next })).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn search(State(app): State<App>, body: Bytes) -> Response {
    let q = match parse(&body) {
        Ok(q) => q,
        Err(r) => return r,
    };
    match query::search(app.store.as_ref(), q, now_micros()).await {
        Ok(p) => {
            let events: Vec<Value> = p.events.iter().map(|e| e.json()).collect();
            Json(json!({ "events": events, "next": p.next, "read": p.read, "waiting": app.saver.waiting() }))
                .into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn count(State(app): State<App>, body: Bytes) -> Response {
    let q = match parse(&body) {
        Ok(q) => q,
        Err(r) => return r,
    };
    match query::count(app.store.as_ref(), q, now_micros()).await {
        Ok(c) => Json(json!({
            "total": c.total, "buckets": c.buckets, "next": c.next, "read": c.read, "waiting": app.saver.waiting(),
        }))
        .into_response(),
        Err(e) => e.into_response(),
    }
}

fn stream_json(name: &str, days: Option<u32>) -> Value {
    json!({ "name": name, "retention_days": days })
}

async fn streams(State(app): State<App>) -> Response {
    match app.store.streams().await {
        Ok(l) => {
            let l: Vec<Value> = l.iter().map(|s| stream_json(&s.name, s.retention_days)).collect();
            Json(json!({ "streams": l })).into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn set_stream(State(app): State<App>, Path(stream): Path<String>, body: Bytes) -> Response {
    let v: Value = match parse(&body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    // Spelled out: a missing or misspelt field must not mean "for ever".
    let days = match v.as_object().filter(|o| o.len() == 1).and_then(|o| o.get("retention_days")) {
        Some(Value::Null) => None,
        Some(d) => match d.as_u64() {
            Some(d @ 1..=36_500) => Some(d as u32),
            _ => return invalid("retention_days must be 1 to 36500, or null to keep events for ever"),
        },
        None => return invalid("send {\"retention_days\": days or null}"),
    };
    if let Err(e) = check_stream(&stream) {
        return invalid(e);
    }
    match app.store.set_retention(&stream, days).await {
        Ok(()) => Json(stream_json(&stream, days)).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn status(State(app): State<App>) -> Response {
    let problem = app.store.check().await.err().map(|e| e.to_string());
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "cassandra": problem.is_none(),
        "problem": problem,
        "waiting": app.saver.waiting(),
        "all_checked": app.saver.all_checked(),
    }))
    .into_response()
}
