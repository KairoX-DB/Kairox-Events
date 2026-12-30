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
        let r = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {token}"))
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
