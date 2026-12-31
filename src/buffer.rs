//! Saving events so that "saved" is true whatever stops next.
//!
//! Every event goes to a log on this server's disk (`fsync`ed) before the
//! sender is answered, and then to Cassandra. Cassandra's own answer is not
//! enough: unless set up otherwise, it answers before its commit log is
//! safely on disk, and loses the newest writes when it is killed (the last
//! fraction of a second) or the power fails (up to 10 seconds).
//!
//! So an event leaves the log only when Cassandra is seen to have it at
//! least [`HOLD`] after it was written there. Whatever is missing then is
//! written again. After Cassandra was away, everything still in the log is
//! written again at once. Repeating is harmless: an event is stored once.

use crate::event::{Body, Event};
use crate::store::{Error, Result, Store};
use crate::tail::{Tail, View};
use kairox_wal::{Wal, WalConfig};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// Bytes of the log handled at once.
const CHUNK: usize = 2 << 20;
/// Longer than Cassandra takes to put its commit log on disk
/// (`commitlog_sync_period`, 10 seconds unless changed).
pub const HOLD: Duration = Duration::from_secs(30);
/// How long a sender waits for Cassandra before it is told "waiting".
const PATIENCE: Duration = Duration::from_secs(3);
/// Memory for waiting events that searches look through, in bytes.
pub const SEARCH_BYTES: usize = 256 << 20;
/// Times a missing event is written again. One that is still missing is
/// hidden by a delete of its day (see [`crate::retention`]).
const TRIES: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Saved {
    Stored,
    /// On this server's disk, waiting for Cassandra.
    Waiting,
}

#[derive(Debug, Clone, Copy, Default)]
struct Progress {
    /// Cassandra took every record up to this one.
    written: u64,
    /// Cassandra failed last time: don't let senders wait for it.
    down: bool,
}

pub struct Saver {
    store: Arc<dyn Store>,
    wal: Wal,
    /// Events Cassandra has not taken yet.
    waiting: AtomicU64,
    /// The same events, for searches.
    tail: Arc<Tail>,
    max_bytes: u64,
    progress: watch::Sender<Progress>,
    /// Records up to here were written at this time, to be checked.
    to_check: Mutex<VecDeque<(u64, Instant)>>,
    hold: Duration,
}

type Row = (String, i64, String, Body);

/// One record of the log: how often these events were found missing, and
/// the events.
fn encode(tries: u32, events: &[Event]) -> Vec<u8> {
    let rows: Vec<_> = events.iter().map(|e| (&e.stream, e.time, &e.id, &e.body)).collect();
    serde_json::to_vec(&(tries, rows)).unwrap_or_default()
}

fn decode(b: &[u8]) -> std::result::Result<(u32, Vec<Event>), serde_json::Error> {
    let (tries, rows): (u32, Vec<Row>) = serde_json::from_slice(b)?;
    Ok((tries, rows.into_iter().map(|(stream, time, id, body)| Event { stream, time, id, body }).collect()))
}

/// The events of some records, with the tries of each.
fn events(records: &[(u64, Vec<u8>)]) -> Vec<(u32, Vec<Event>)> {
    let one = |(lsn, b): &(u64, Vec<u8>)| match decode(b) {
        Ok(e) => Some(e),
        Err(e) => {
            tracing::error!(lsn, "unreadable record in the log, skipped: {e}");
            None
        }
    };
    records.iter().filter_map(one).collect()
}

impl Saver {
    /// Open the log in `dir` and start moving it into `store`.
    pub fn start(store: Arc<dyn Store>, dir: &Path, max_bytes: u64) -> std::io::Result<Arc<Saver>> {
        Self::start_with(store, dir, max_bytes, SEARCH_BYTES, HOLD)
    }

    /// [`Saver::start`] with other memory for searches and another [`HOLD`].
    pub fn start_with(
        store: Arc<dyn Store>,
        dir: &Path,
        max_bytes: u64,
        search_bytes: usize,
        hold: Duration,
    ) -> std::io::Result<Arc<Saver>> {
        let wal = Wal::open(WalConfig { max_bytes, segment_bytes: 16 << 20, ..WalConfig::new(dir) })?;
        let tail = Arc::new(Tail::new(search_bytes));
        let mut waiting = 0;
        let mut r = wal.reader(wal.acked() + 1);
        loop {
            let records = r.read(CHUNK)?;
            if records.is_empty() {
                break;
            }
            for r in records {
                let lsn = r.0;
                for (_, e) in events(&[r]) {
                    waiting += e.len() as u64;
                    tail.add(lsn, e);
                }
            }
        }
        let s = Arc::new(Saver {
            store,
            waiting: AtomicU64::new(waiting),
            tail,
            max_bytes,
            progress: watch::channel(Progress { written: wal.acked(), down: false }).0,
            to_check: Default::default(),
            hold,
            wal,
        });
        tokio::spawn(s.clone().write_loop());
        tokio::spawn(s.clone().check_loop());
        Ok(s)
    }

    /// Events on this server's disk that Cassandra does not have yet.
    pub fn waiting(&self) -> u64 {
        self.waiting.load(SeqCst)
    }

    /// Of those, the events a search does not find: they no longer fit in
    /// the memory for it.
    pub fn left_out(&self) -> u64 {
        self.tail.left_out()
    }

    /// Everything saved, for reading.
    pub fn view(&self) -> View {
        self.view_of(self.store.clone())
    }

    /// `store`, and what waits here.
    pub fn view_of(&self, store: Arc<dyn Store>) -> View {
        View::new(store, self.tail.clone())
    }

    /// Only the events Cassandra does not have yet.
    pub fn waiting_only(&self) -> View {
        View::waiting_only(self.tail.clone())
    }

    /// Cassandra failed the last time it was asked to save something.
    pub fn down(&self) -> bool {
        self.progress.borrow().down
    }

    /// Is there room for copies of another server's events? Half the log
    /// stays free for this server's own.
    pub fn takes_copies(&self) -> bool {
        self.wal.bytes() < self.max_bytes / 2
    }

    /// Every event is in Cassandra and was seen there after [`HOLD`].
    pub fn all_checked(&self) -> bool {
        self.wal.acked() >= self.wal.head()
    }

    /// Put events in the log, where the write loop finds them.
    async fn log(&self, tries: u32, events: Vec<Event>) -> std::io::Result<u64> {
        let n = events.len() as u64;
        self.waiting.fetch_add(n, SeqCst);
        match self.wal.append(encode(tries, &events)).await {
            Ok(lsn) => {
                self.tail.add(lsn, events);
                Ok(lsn)
            }
            Err(e) => {
                self.waiting.fetch_sub(n, SeqCst);
                Err(e)
            }
        }
    }

    pub async fn save(&self, events: Vec<Event>) -> Result<Saved> {
        let lsn = self.keep(events).await?;
        let mut p = self.progress.subscribe();
        let done = p.wait_for(|p| p.down || p.written >= lsn);
        Ok(match tokio::time::timeout(PATIENCE, done).await {
            Ok(Ok(p)) if p.written >= lsn => Saved::Stored,
            _ => Saved::Waiting,
        })
    }

    /// Write events to the log on this disk, without waiting for the store.
    pub async fn keep(&self, events: Vec<Event>) -> Result<u64> {
        let r = self.log(0, events).await;
        r.map_err(|e| Error::Unavailable(format!("the log on this server's disk did not take the events: {e}")))
    }

    fn to_check(&self) -> std::sync::MutexGuard<'_, VecDeque<(u64, Instant)>> {
        self.to_check.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write the log to Cassandra, in order.
    async fn write_loop(self: Arc<Self>) {
        let mut head = self.wal.subscribe();
        let mut reader = self.wal.reader(self.wal.acked() + 1);
        loop {
            let records = match reader.read(CHUNK) {
                Ok(r) => r,
                Err(e) => {
                    tracing::error!("reading the log: {e}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            let Some(last) = records.last().map(|r| r.0) else {
                // Everything is written: senders can wait for Cassandra again.
                self.progress.send_if_modified(|p| std::mem::replace(&mut p.down, false));
                let _ = tokio::time::timeout(Duration::from_secs(1), head.changed()).await;
                continue;
            };
            let batch: Vec<Event> = events(&records).into_iter().flat_map(|(_, e)| e).collect();
            if let Err(e) = self.store.write(batch).await {
                tracing::warn!(waiting = self.waiting(), "Cassandra can't save events, they wait on disk: {e}");
                self.progress.send_modify(|p| p.down = true);
                let mut wait = Duration::from_millis(500);
                while self.store.check().await.is_err() {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_secs(5));
                }
                reader = self.rewind();
                // A write that fails while the check succeeds: don't spin.
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
            self.tail.written(last);
            self.to_check().push_back((last, Instant::now()));
            let before = self.progress.borrow().written;
            // A short read means that the backlog is gone. Comparing with
            // the head would not do: it moves on while senders push.
            let backlog = records.iter().map(|r| r.1.len()).sum::<usize>() >= CHUNK / 2;
            let new: Vec<_> = records.into_iter().filter(|r| r.0 > before).collect();
            let n: usize = events(&new).iter().map(|(_, e)| e.len()).sum();
            self.waiting.fetch_sub(n as u64, SeqCst);
            self.progress.send_modify(|p| {
                p.written = p.written.max(last);
                // Still catching up: senders would wait behind the backlog.
                p.down = p.down && backlog;
            });
        }
    }

    /// Cassandra was away and may have lost its newest writes: write again
    /// everything the log still holds.
    fn rewind(&self) -> kairox_wal::WalReader {
        self.to_check().clear();
        self.store.forget();
        self.wal.reader(self.wal.acked() + 1)
    }

    /// Drop records from the log once Cassandra is seen to have kept them.
    async fn check_loop(self: Arc<Self>) {
        loop {
            // A few seconds of records together: each round reads the log
            // from the start of a segment.
            tokio::time::sleep(self.hold / 6).await;
            let due = self.to_check().iter().take_while(|(_, at)| at.elapsed() >= self.hold).last().copied();
            let Some(due) = due else { continue };
            if let Err(e) = self.check_up_to(due).await {
                tracing::warn!("checking saved events, will try again: {e}");
            }
        }
    }

    async fn check_up_to(&self, due: (u64, Instant)) -> Result<()> {
        let io = |e: std::io::Error| Error::Other(format!("log: {e}"));
        let mut reader = self.wal.reader(self.wal.acked() + 1);
        loop {
            let mut records = reader.read(CHUNK).map_err(io)?;
            records.retain(|r| r.0 <= due.0);
            let Some(last) = records.last().map(|r| r.0) else { break };
            let mut again: Vec<(u32, Vec<Event>)> = vec![];
            for (tries, list) in events(&records) {
                match again.iter_mut().find(|(t, _)| *t == tries) {
                    Some((_, l)) => l.extend(list),
                    None => again.push((tries, list)),
                }
            }
            for (tries, list) in again {
                let missing = self.store.missing(&list).await?;
                let n = missing.len() as u64;
                if n == 0 {
                    continue;
                }
                if tries >= TRIES {
                    tracing::error!(
                        events = n,
                        stream = missing[0].stream,
                        first = missing[0].id,
                        "events can't be found in Cassandra after being written {TRIES} times, giving up; their day was probably deleted before"
                    );
                    continue;
                }
                tracing::warn!(events = n, "Cassandra lost events it had confirmed, writing them again");
                self.store.forget();
                self.log(tries + 1, missing).await.map_err(io)?;
            }
            {
                let mut q = self.to_check();
                // Written again in the meantime: those writes are too young.
                if !q.contains(&due) {
                    return Ok(());
                }
                self.wal.ack(last).map_err(io)?;
                while q.front().is_some_and(|f| f.0 <= last) {
                    q.pop_front();
                }
            }
            if last >= due.0 {
                break;
            }
        }
        Ok(())
    }
}
