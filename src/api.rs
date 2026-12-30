//! The HTTP API. Only KairoX calls it, with the token the two share.
//!
//! | Request                    | What it does |
//! |----------------------------|--------------|
//! | `POST /events`             | save events: a list, or `{"stream": ..., "events": [...]}` |
//! | `POST /events/query`       | search, a page at a time |
//! | `POST /events/count`       | count, in total or per time step and group |
//! | `GET  /events/streams`     | streams and how long they are kept |
//! | `PUT  /events/streams/{s}` | `{"retention_days": 365}`, or `null` for ever |
//! | `GET  /status`             | version, Cassandra, events waiting on disk |
//! | `GET  /health`             | 200 while the process answers (no token) |

use crate::buffer::{Saved, Saver};
use crate::event::{NewEvent, check_stream, now_micros};
use crate::query::{self, QueryError};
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

async fn save(State(app): State<App>, body: Bytes) -> Response {
    let (stream, list) = match parse::<Value>(&body) {
        Ok(Value::Array(l)) => (None, l),
        Ok(Value::Object(mut o)) => {
            let stream = o.remove("stream");
            let list = o.remove("events");
            match (stream, list, o.keys().next()) {
                (_, _, Some(k)) => return invalid(format!("unknown field '{k}' beside stream and events")),
                (None, Some(Value::Array(l)), _) => (None, l),
                (Some(Value::String(s)), Some(Value::Array(l)), _) => (Some(s), l),
                _ => return invalid("send a list of events, or {\"stream\": \"name\", \"events\": [...]}"),
            }
        }
        Ok(_) => return invalid("send a list of events"),
        Err(r) => return r,
    };
    if list.len() > MAX_EVENTS {
        return errors(StatusCode::PAYLOAD_TOO_LARGE, vec![format!("at most {MAX_EVENTS} events in one request")]);
    }
    let received = now_micros();
    let (mut events, mut wrong) = (Vec::with_capacity(list.len()), vec![]);
    for (i, v) in list.into_iter().enumerate() {
        let e = serde_json::from_value::<NewEvent>(v).map_err(|e| e.to_string());
        match e.and_then(|e| e.check(stream.as_deref(), received)) {
            Ok(e) => events.push(e),
            Err(e) if wrong.len() < MAX_ERRORS => wrong.push(format!("events[{i}]: {e}")),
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
