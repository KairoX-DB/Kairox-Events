//! Saving events, also while Cassandra is down.
//!
//! Events normally go straight to Cassandra, and the sender is answered
//! once it has them. When Cassandra can't be reached they go to a log on
//! this server's disk (`fsync`ed before the answer) and are written to
//! Cassandra when it returns. Until then they exist on this disk only.

use crate::event::{Body, Event};
use crate::store::{Error, Result, Store};
use kairox_wal::{Wal, WalConfig};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

/// Events written to Cassandra at once when the log is emptied.
const DRAIN_BYTES: usize = 2 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Saved {
    Stored,
    /// On this server's disk, waiting for Cassandra.
    Waiting,
}

pub struct Saver {
    store: Arc<dyn Store>,
    wal: Wal,
    waiting: AtomicU64,
    /// Cassandra failed last time: don't make senders wait for a timeout.
    down: AtomicBool,
}

type Row = (String, i64, String, Body);

fn encode(events: &[Event]) -> Vec<u8> {
    let rows: Vec<_> = events.iter().map(|e| (&e.stream, e.time, &e.id, &e.body)).collect();
    serde_json::to_vec(&rows).unwrap_or_default()
}

fn decode(b: &[u8]) -> std::result::Result<Vec<Event>, serde_json::Error> {
    let rows: Vec<Row> = serde_json::from_slice(b)?;
    Ok(rows.into_iter().map(|(stream, time, id, body)| Event { stream, time, id, body }).collect())
}

impl Saver {
    /// Open the log in `dir` and start emptying it into `store`.
    pub fn start(store: Arc<dyn Store>, dir: &Path, max_bytes: u64) -> std::io::Result<Arc<Saver>> {
        let wal = Wal::open(WalConfig { max_bytes, segment_bytes: 16 << 20, ..WalConfig::new(dir) })?;
        let mut waiting = 0;
        let mut r = wal.reader(wal.acked() + 1);
        loop {
            let records = r.read(DRAIN_BYTES)?;
            if records.is_empty() {
                break;
            }
            waiting += records.iter().map(|(_, b)| decode(b).map_or(0, |e| e.len() as u64)).sum::<u64>();
        }
        let s = Arc::new(Saver { store, wal, waiting: AtomicU64::new(waiting), down: AtomicBool::new(waiting > 0) });
        tokio::spawn(s.clone().drain());
        Ok(s)
    }

    /// Events on this server's disk that Cassandra does not have yet.
    pub fn waiting(&self) -> u64 {
        self.waiting.load(SeqCst)
    }

    pub async fn save(&self, events: Vec<Event>) -> Result<Saved> {
        let record = encode(&events);
        let n = events.len() as u64;
        if !self.down.load(SeqCst) {
            match self.store.write(events).await {
                Ok(()) => return Ok(Saved::Stored),
                Err(Error::Unavailable(e)) => {
                    if !self.down.swap(true, SeqCst) {
                        tracing::warn!("Cassandra can't save events, keeping them on disk: {e}");
                    }
                }
                Err(e) => return Err(e),
            }
        }
        self.waiting.fetch_add(n, SeqCst);
        self.wal.append(record).await.map_err(|e| {
            self.waiting.fetch_sub(n, SeqCst);
            Error::Unavailable(format!("Cassandra is down and the disk buffer refused the events: {e}"))
        })?;
        Ok(Saved::Waiting)
    }

    async fn drain(self: Arc<Self>) {
        let mut head = self.wal.subscribe();
        let mut reader = self.wal.reader(self.wal.acked() + 1);
        loop {
            // Also wakes when Cassandra failed but the log took nothing.
            if self.wal.head() < reader.position() {
                if self.down.load(SeqCst) && self.store.check().await.is_ok() {
                    self.down.store(false, SeqCst);
                }
                let _ = tokio::time::timeout(Duration::from_secs(1), head.changed()).await;
                continue;
            }
            let records = match reader.read(DRAIN_BYTES) {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!("reading the disk buffer: {e}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            let Some(last) = records.last().map(|r| r.0) else { continue };
            let mut events = Vec::new();
            for (lsn, b) in &records {
                match decode(b) {
                    Ok(e) => events.extend(e),
                    Err(e) => tracing::error!(lsn, "unreadable record in the disk buffer, skipped: {e}"),
                }
            }
            // Never dropped: the same events again until Cassandra has them.
            let mut wait = Duration::from_secs(1);
            while let Err(e) = self.store.write(events.clone()).await {
                tracing::warn!(waiting = self.waiting(), "Cassandra still can't save the waiting events: {e}");
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(10));
            }
            if let Err(e) = self.wal.ack(last) {
                // They would be written again after a restart, which is harmless.
                tracing::error!("disk buffer: {e}");
            }
            self.waiting.fetch_sub(events.len() as u64, SeqCst);
            self.down.store(false, SeqCst);
        }
    }
}
