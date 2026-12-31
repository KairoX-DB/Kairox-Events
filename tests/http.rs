use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use kairox_events::api::{App, router};
use kairox_events::buffer::Saver;
use kairox_events::store::Memory;
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

struct Server(axum::Router, #[allow(dead_code)] tempfile::TempDir);

fn server() -> Server {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Memory::default());
    let saver = Saver::start(store.clone(), dir.path(), 1 << 20).unwrap();
    Server(router(App { store, saver, token: TOKEN.into() }), dir)
}

impl Server {
    async fn call(&self, method: &str, path: &str, token: &str, body: Value) -> (StatusCode, Value) {
        self.call_with(method, path, token, body, ("x-none", "")).await
    }

    async fn call_with(
        &self,
        method: &str,
        path: &str,
        token: &str,
        body: Value,
        header: (&str, &str),
    ) -> (StatusCode, Value) {
        let r = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {token}"))
            .header(header.0, header.1)
            .body(Body::from(body.to_string()))
            .unwrap();
        let r = self.0.clone().oneshot(r).await.unwrap();
        let code = r.status();
        let b = r.into_body().collect().await.unwrap().to_bytes();
        (code, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }
}

#[tokio::test]
async fn save_and_read_back() {
    let s = server();
    let t = "2026-12-29T08:30:00.125001Z";
    let batch = json!({"stream": "boiler01", "events": [{"time": t, "id": "a", "source": "TIC101", "severity": 900}]});
    for _ in 0..2 {
        assert_eq!(s.call("POST", "/events", TOKEN, batch.clone()).await, (StatusCode::OK, json!({"saved": 1})));
    }
    let q = json!({"filter": {"streams": ["boiler01"], "from": "2026-12-29T00:00:00Z", "to": "2026-12-30T00:00:00Z"}});
    let (code, v) = s.call("POST", "/events/query", TOKEN, q.clone()).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(v["events"].as_array().unwrap().len(), 1);
    assert_eq!((&v["events"][0]["time"], &v["events"][0]["severity"]), (&json!(t), &json!(900)));
    assert_eq!(s.call("POST", "/events/count", TOKEN, q).await.1["total"], 1);
    let (_, v) = s.call("GET", "/events/streams", TOKEN, Value::Null).await;
    assert_eq!(v, json!({"streams": [{"name": "boiler01", "retention_days": null}]}));
}

#[tokio::test]
async fn one_bad_event_saves_none() {
    let s = server();
    let t = "2026-12-29T08:30:00Z";
    let (code, v) = s
        .call("POST", "/events", TOKEN, json!({"stream": "s", "events": [{"time": t}, {"time": t, "severity": 0}]}))
        .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(v["errors"][0].as_str().unwrap().starts_with("events[1]: severity"), "{v}");
    assert_eq!(s.call("GET", "/events/streams", TOKEN, Value::Null).await.1, json!({"streams": []}));
}

#[tokio::test]
async fn refuses_strangers_and_nonsense() {
    let s = server();
    for path in ["/status", "/events/streams"] {
        for token in ["", "wrong", &TOKEN[1..]] {
            assert_eq!(s.call("GET", path, token, Value::Null).await.0, StatusCode::UNAUTHORIZED);
        }
    }
    assert_eq!(s.call("GET", "/health", "", Value::Null).await.0, StatusCode::OK);
    for (path, body) in [
        ("/events", json!("x")),
        ("/events", json!({"stream": "s"})),
        ("/events", json!([{"time": "2026-12-29T08:30:00Z"}])),
        ("/events/query", json!({"filter": {}})),
        ("/events/query", json!({"filter": {"streams": ["s"], "sevrity_min": 3}})),
        ("/events/query", json!({"filter": {"streams": ["s"]}, "limit": 0})),
        ("/events/query", json!({"filter": {"streams": ["s"]}, "after": "x"})),
        ("/events/count", json!({"filter": {"streams": ["s"]}, "every_seconds": 0})),
    ] {
        assert_eq!(s.call("POST", path, TOKEN, body.clone()).await.0, StatusCode::BAD_REQUEST, "{path} {body}");
    }
    for body in [json!({}), json!({"retention_days": 0}), json!({"retension_days": 5}), json!({"retention_days": "5"})]
    {
        assert_eq!(s.call("PUT", "/events/streams/s", TOKEN, body).await.0, StatusCode::BAD_REQUEST);
    }
    let (code, v) = s.call("PUT", "/events/streams/s", TOKEN, json!({"retention_days": 30})).await;
    assert_eq!((code, v["retention_days"].clone()), (StatusCode::OK, json!(30)));
}

#[tokio::test]
async fn alarms_end_to_end() {
    let s = server();
    let t = "2026-12-29T08:30:00Z";
    let raised = json!({"alarm": "TIC101.HighHigh", "time": t, "id": "7", "action": "raised", "limit": 400});
    let batch = json!({"stream": "boiler01", "alarms": [raised, {"alarm": "x", "time": t, "action": "raised"}]});
    for _ in 0..2 {
        assert_eq!(s.call("POST", "/alarms", TOKEN, batch.clone()).await, (StatusCode::OK, json!({"saved": 2})));
    }
    let (code, v) =
        s.call("POST", "/alarms/active", TOKEN, json!({"filter": {"streams": ["boiler01"]}, "limit": 1})).await;
    assert_eq!((code, &v["total"], v["alarms"].as_array().unwrap().len()), (StatusCode::OK, &json!(2), 1));
    let q = json!({"stream": "boiler01", "alarm": "TIC101.HighHigh", "from": t, "to": t});
    let (_, v) = s.call("POST", "/alarms/history", TOKEN, q).await;
    assert_eq!(
        (&v["steps"][0]["id"], &v["steps"][0]["limit"], &v["complete"]),
        (&json!("7"), &json!(400), &json!(true))
    );
    assert_eq!(v["steps"].as_array().unwrap().len(), 1, "sent twice, saved once");
    assert_eq!(v["occurrences"][0]["raised"], "2026-12-29T08:30:00.000000Z");
    let q = json!({"filter": {"streams": ["boiler01"], "from": t, "to": t}});
    assert_eq!(s.call("POST", "/alarms/query", TOKEN, q).await.1["alarms"].as_array().unwrap().len(), 2);
    let (code, v) =
        s.call("POST", "/alarms", TOKEN, json!({"stream": "s", "alarms": [{"alarm": "a", "time": t}]})).await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    assert!(v["errors"][0].as_str().unwrap().starts_with("alarms[0]: "), "{v}");
    assert_eq!(s.call("POST", "/alarms/active", "wrong", json!({})).await.0, StatusCode::UNAUTHORIZED);
}

/// A copy is saved as the first server received it, and an export read back
/// changes nothing.
#[tokio::test]
async fn copies_and_files() {
    let (a, b) = (server(), server());
    let t = "2026-12-29T08:30:00Z";
    let batch = json!({"stream": "s", "events": [{"time": t, "message": "m"}, {"time": t, "message": "n"}]});
    let received = ("x-kairox-received", "1798533000500000");
    assert_eq!(a.call_with("POST", "/events", TOKEN, batch.clone(), received).await.0, StatusCode::ACCEPTED);
    assert_eq!(
        a.call_with("POST", "/events", TOKEN, batch, ("x-kairox-received", "x")).await.0,
        StatusCode::BAD_REQUEST
    );
    let steps = json!({"stream": "s", "alarms": [{"alarm": "A", "time": t, "action": "raised", "severity": 7}]});
    a.call("POST", "/alarms", TOKEN, steps).await;
    let q = json!({"filter": {"streams": ["s"], "from": t, "to": t}, "limit": 2});
    let (code, p) = a.call("POST", "/events/export", TOKEN, q.clone()).await;
    assert_eq!((code, p["rows"].as_array().unwrap().len()), (StatusCode::OK, 2));
    let mut rest = q.clone();
    rest["after"] = p["next"].clone();
    let (_, p2) = a.call("POST", "/events/export", TOKEN, rest).await;
    let mut rows = [p["rows"].as_array().unwrap().clone(), p2["rows"].as_array().unwrap().clone()].concat();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().any(|r| r["received"] == "2026-12-29T08:30:00.500001Z"), "{rows:?}");

    rows.push(json!({"name": "m"}));
    let (_, r) = b.call("POST", "/events/import", TOKEN, json!({"rows": rows, "dry_run": true})).await;
    assert_eq!((&r["saved"], &r["rejected"][0]["row"]), (&json!(3), &json!(3)), "{r}");
    assert_eq!(b.call("GET", "/events/streams", TOKEN, Value::Null).await.1, json!({"streams": []}));
    for _ in 0..2 {
        assert_eq!(b.call("POST", "/events/import", TOKEN, json!({"rows": rows})).await.0, StatusCode::OK);
    }
    for path in ["/events/export", "/events/query", "/alarms/active"] {
        let q = if path == "/alarms/active" { json!({"filter": {"streams": ["s"]}}) } else { q.clone() };
        assert_eq!(a.call("POST", path, TOKEN, q.clone()).await, b.call("POST", path, TOKEN, q).await, "{path}");
    }
}
