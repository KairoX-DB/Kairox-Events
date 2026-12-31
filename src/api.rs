//! The HTTP API. Only KairoX calls it, with the token the two share.
//!
//! | Request                    | What it does |
//! |----------------------------|--------------|
//! | `POST /events`             | save events: a list, or `{"stream": ..., "events": [...]}` |
//! | `POST /events/query`       | search, a page at a time |
//! | `POST /events/count`       | count, in total or per time step and group |
//! | `POST /events/export`      | whole events, oldest first, to write to a file |
//! | `POST /events/import`      | save the rows of such a file |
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
use crate::alarms::{self, ActiveQuery, HistoryQuery};
use crate::buffer::{Saved, Saver};
use crate::event::{Event, NewEvent, check_stream, from_row, now_micros, to_row};
use crate::query::{self, Count, Query, QueryError};
use crate::store::{Error, Store};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, RawQuery, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;

/// On an answer "waiting": when the events were received, microseconds since
/// 1970. On a request: they are a copy, received by another server then.
pub const RECEIVED: &str = "x-kairox-received";
/// How long to look for a Cassandra that was away a moment ago.
const PROBE: Duration = Duration::from_secs(2);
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
        .route("/events/query", post(answer::<Query>))
        .route("/events/count", post(answer::<Count>))
        .route("/events/export", post(answer::<Export>))
        .route("/events/import", post(import))
        .route("/events/streams", get(streams))
        .route("/events/streams/{stream}", put(set_stream))
        .route("/alarms", post(save_alarms))
        .route("/alarms/active", post(answer::<ActiveQuery>))
        .route("/alarms/query", post(answer::<Steps>))
        .route("/alarms/history", post(answer::<HistoryQuery>))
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
    headers: &HeaderMap,
    body: &Bytes,
    name: &str,
    check: impl Fn(T, Option<&str>, i64) -> Result<Event, String>,
) -> Response {
    let (stream, list) = match list(body, name) {
        Ok(l) => l,
        Err(r) => return r,
    };
    // A copy of what another server is waiting to save. It is saved here
    // like any event, exactly as received there, so whichever server
    // reaches Cassandra first saves the same.
    let copy = match headers.get(RECEIVED).map(|v| v.to_str().ok().and_then(|v| v.parse::<i64>().ok())) {
        None => None,
        Some(Some(t)) if app.saver.takes_copies() => Some(t),
        Some(Some(_)) => {
            return Error::Unavailable("no room for copies of another server's events".into()).into_response();
        }
        Some(None) => return invalid(format!("{RECEIVED} must be microseconds since 1970")),
    };
    let received = copy.unwrap_or_else(now_micros);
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
    // The other server is waiting for a copy on a disk, no more. Trying the
    // store first could take longer than it waits.
    let done = match copy {
        Some(_) => app.saver.keep(events).await.map(|_| Saved::Waiting),
        None => app.saver.save(events).await,
    };
    match done {
        Ok(Saved::Stored) => Json(json!({ "saved": n })).into_response(),
        Ok(Saved::Waiting) => {
            let answer = Json(json!({ "saved": n, "waiting": true }));
            (StatusCode::ACCEPTED, [(RECEIVED, received.to_string())], answer).into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn save(State(app): State<App>, headers: HeaderMap, body: Bytes) -> Response {
    save_list(&app, &headers, &body, "events", NewEvent::check).await
}

async fn save_alarms(State(app): State<App>, headers: HeaderMap, body: Bytes) -> Response {
    save_list(&app, &headers, &body, "alarms", NewAlarm::check).await
}

/// A question about what is saved.
#[async_trait::async_trait]
trait Ask: DeserializeOwned + Clone + Send + Sync {
    async fn ask(self, on: &dyn Store) -> Result<Value, QueryError>;
}

#[async_trait::async_trait]
impl Ask for Query {
    async fn ask(self, on: &dyn Store) -> Result<Value, QueryError> {
        let p = query::search(on, self, now_micros()).await?;
        let events: Vec<Value> = p.events.iter().map(|e| e.json()).collect();
        Ok(json!({ "events": events, "next": p.next, "read": p.read }))
    }
}

#[async_trait::async_trait]
impl Ask for Count {
    async fn ask(self, on: &dyn Store) -> Result<Value, QueryError> {
        let c = query::count(on, self, now_micros()).await?;
        Ok(json!({ "total": c.total, "buckets": c.buckets, "next": c.next, "read": c.read }))
    }
}

#[async_trait::async_trait]
impl Ask for ActiveQuery {
    async fn ask(self, on: &dyn Store) -> Result<Value, QueryError> {
        let a = alarms::active(on, self, now_micros()).await?;
        Ok(json!({ "alarms": a.alarms, "total": a.total }))
    }
}

/// A search for steps of alarms.
#[derive(Clone, serde::Deserialize)]
#[serde(transparent)]
struct Steps(Query);

#[async_trait::async_trait]
impl Ask for Steps {
    async fn ask(mut self, on: &dyn Store) -> Result<Value, QueryError> {
        self.0.filter.alarm_steps = true;
        let p = query::search(on, self.0, now_micros()).await?;
        let steps: Vec<Value> = p.events.iter().map(step_json).collect();
        Ok(json!({ "alarms": steps, "next": p.next, "read": p.read }))
    }
}

#[async_trait::async_trait]
impl Ask for HistoryQuery {
    async fn ask(self, on: &dyn Store) -> Result<Value, QueryError> {
        let h = alarms::history(on, self, now_micros()).await?;
        let steps: Vec<Value> = h.steps.iter().map(step_json).collect();
        let times: Vec<Value> = h.occurrences.iter().map(|o| o.json()).collect();
        Ok(json!({ "occurrences": times, "steps": steps, "complete": h.complete }))
    }
}

/// Events of an export, as rows that [`import`] reads.
#[derive(Clone, serde::Deserialize)]
#[serde(transparent)]
struct Export(Query);

#[async_trait::async_trait]
impl Ask for Export {
    async fn ask(mut self, on: &dyn Store) -> Result<Value, QueryError> {
        self.0.order = query::Order::OldestFirst;
        let p = query::search(on, self.0, now_micros()).await?;
        Ok(json!({ "rows": p.events.iter().map(to_row).collect::<Vec<_>>(), "next": p.next }))
    }
}

/// Answer a question from Cassandra and what waits for it. With
/// `"partial": true` in the request, from what waits alone while Cassandra
/// can't be reached; the answer says so.
async fn answer<T: Ask>(State(app): State<App>, body: Bytes) -> Response {
    let mut v: Value = match parse(&body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let partial = match v.as_object_mut().and_then(|o| o.remove("partial")) {
        None => false,
        Some(Value::Bool(p)) => p,
        Some(_) => return invalid("partial must be true or false"),
    };
    let q: T = match serde_json::from_value(v) {
        Ok(q) => q,
        Err(e) => return invalid(format!("invalid request: {e}")),
    };
    let left_out = app.saver.left_out();
    let all = app.saver.view();
    let mut r = if partial && app.saver.down() {
        // It may be back already, but don't wait long for that.
        let e = Error::Unavailable("cassandra does not answer".into());
        tokio::time::timeout(PROBE, q.clone().ask(&all)).await.unwrap_or(Err(e.into()))
    } else {
        q.clone().ask(&all).await
    };
    let alone = partial && matches!(r, Err(QueryError::Store(Error::Unavailable(_))));
    if alone {
        r = q.ask(&app.saver.waiting_only()).await;
    }
    match r {
        Ok(mut v) => {
            v["waiting"] = app.saver.waiting().into();
            v["partial"] = (alone || left_out > 0).into();
            if alone {
                v["problem"] = "Cassandra can't be reached: these are only the events that wait for it".into();
            } else if left_out > 0 {
                v["problem"] = format!("{left_out} events that wait for Cassandra are not searched").into();
            }
            Json(v).into_response()
        }
        Err(e) => e.into_response(),
    }
}

/// Save rows of an export, or events and alarm steps as senders push them.
/// Unlike [`save`], what is wrong is left out and reported.
async fn import(State(app): State<App>, body: Bytes) -> Response {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Import {
        rows: Vec<Value>,
        /// Only check them.
        #[serde(default)]
        dry_run: bool,
    }
    let i: Import = match parse(&body) {
        Ok(i) => i,
        Err(r) => return r,
    };
    if i.rows.len() > MAX_EVENTS {
        return errors(StatusCode::PAYLOAD_TOO_LARGE, vec![format!("at most {MAX_EVENTS} rows in one request")]);
    }
    let now = now_micros();
    let (mut events, mut wrong) = (Vec::with_capacity(i.rows.len()), vec![]);
    for (n, v) in i.rows.into_iter().enumerate() {
        match from_row(v, now + n as i64) {
            Ok(e) => events.push(e),
            Err(e) => wrong.push(json!({ "row": n, "error": e })),
        }
    }
    let saved = events.len();
    let mut waiting = false;
    if !i.dry_run && saved > 0 {
        match app.saver.save(events).await {
            Ok(s) => waiting = s == Saved::Waiting,
            Err(e) => return e.into_response(),
        }
    }
    Json(json!({ "saved": saved, "waiting": waiting, "rejected": wrong })).into_response()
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

fn stream_json(name: &str, days: Option<u32>) -> Value {
    json!({ "name": name, "retention_days": days })
}

/// The streams, with those that only wait for Cassandra. `?partial=true`:
/// only the latter while Cassandra can't be reached.
async fn streams(State(app): State<App>, RawQuery(q): RawQuery) -> Response {
    let mut r = app.saver.view().streams().await;
    if q.as_deref() == Some("partial=true") && matches!(r, Err(Error::Unavailable(_))) {
        r = app.saver.waiting_only().streams().await;
    }
    match r {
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
        "not_searched": app.saver.left_out(),
        "all_checked": app.saver.all_checked(),
    }))
    .into_response()
}
