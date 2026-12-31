use kairox_events::api::{App, router};
use kairox_events::buffer::{HOLD, Saver};
use kairox_events::cassandra::{Cassandra, Config};
use kairox_events::store::Store;
use kairox_events::{event, retention};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

type Failure = Box<dyn std::error::Error>;

fn var(name: &str) -> Option<String> {
    std::env::var(format!("KAIROX_EVENTS_{name}")).ok().filter(|v| !v.is_empty())
}

/// A secret from `<name>`, or from the file `<name>_FILE` names.
fn secret(name: &str) -> Result<Option<String>, Failure> {
    match var(&format!("{name}_FILE")) {
        Some(f) => Ok(Some(std::fs::read_to_string(&f).map_err(|e| format!("{f}: {e}"))?.trim().to_string())),
        None => Ok(var(name)),
    }
}

fn listen() -> Result<SocketAddr, Failure> {
    let a = var("LISTEN").unwrap_or_else(|| "127.0.0.1:8094".into());
    Ok(a.parse().map_err(|e| format!("KAIROX_EVENTS_LISTEN {a}: {e}"))?)
}

/// `kairox-events health`, for the container's health check.
fn health() -> Result<(), Failure> {
    let mut a = listen()?;
    if a.ip().is_unspecified() {
        a.set_ip([127, 0, 0, 1].into());
    }
    let mut s = TcpStream::connect_timeout(&a, Duration::from_secs(3))?;
    s.set_read_timeout(Some(Duration::from_secs(3)))?;
    s.write_all(b"GET /health HTTP/1.0\r\n\r\n")?;
    let mut answer = String::new();
    s.read_to_string(&mut answer)?;
    if answer.contains(" 200 ") { Ok(()) } else { Err("not healthy".into()) }
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    if std::env::args().nth(1).as_deref() == Some("health") {
        return health();
    }
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let token = secret("TOKEN")?.ok_or("set KAIROX_EVENTS_TOKEN or KAIROX_EVENTS_TOKEN_FILE")?;
    if token.len() < 32 {
        return Err("the token must be at least 32 characters".into());
    }
    let store: Arc<dyn Store> = Arc::new(Cassandra::new(Config {
        nodes: var("CASSANDRA")
            .unwrap_or_else(|| "127.0.0.1:9042".into())
            .split(',')
            .map(|s| s.trim().to_string())
            .collect(),
        keyspace: var("KEYSPACE").unwrap_or_else(|| "kairox".into()),
        datacenter: var("DATACENTER"),
        username: var("CASSANDRA_USER"),
        password: secret("CASSANDRA_PASSWORD")?,
        timeout: Duration::from_secs(10),
    })?);
    let data = PathBuf::from(var("DATA").unwrap_or_else(|| "/data".into()));
    let max_mb: u64 = var("BUFFER_MB").map_or(Ok(2048), |v| v.parse()).map_err(|e| format!("BUFFER_MB: {e}"))?;
    let search_mb: usize = var("SEARCH_MB").map_or(Ok(256), |v| v.parse()).map_err(|e| format!("SEARCH_MB: {e}"))?;
    let saver = Saver::start_with(store.clone(), &data.join("buffer"), max_mb << 20, search_mb << 20, HOLD)?;

    let kept = store.clone();
    tokio::spawn(async move {
        loop {
            match retention::run(kept.as_ref(), event::now_micros()).await {
                Ok(0) => {}
                Ok(n) => tracing::info!("deleted {n} days of events past their retention"),
                Err(e) => tracing::warn!("deleting old events: {e}"),
            }
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
    });

    let addr = listen()?;
    let l = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!("KairoX Events {} listens on {addr}", env!("CARGO_PKG_VERSION"));
    let app = router(App { store, saver, token: token.into() });
    axum::serve(l, app)
        .with_graceful_shutdown(async {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signals");
            tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
        })
        .await?;
    Ok(())
}
