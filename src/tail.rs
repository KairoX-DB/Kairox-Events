//! Events on this server's disk that Cassandra does not have yet, held in
//! memory too so that searches find them, and [`View`], which is Cassandra
//! and these together.

use crate::alarm::Current;
use crate::event::Event;
use crate::store::{Error, Events, Memory, Partition, Result, Store, Stream};
use async_trait::async_trait;
use futures::StreamExt;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// What an event needs in memory beside its text, roughly.
const OVERHEAD: usize = 500;

#[derive(Default)]
struct Records {
    /// By number in the log.
    held: BTreeMap<u64, (usize, Vec<Event>)>,
    bytes: usize,
    /// Records that no longer fitted, and the events in each.
    left_out: BTreeMap<u64, u64>,
    /// Cassandra has every record up to here.
    written: u64,
}

pub struct Tail {
    store: Memory,
    records: Mutex<Records>,
    max_bytes: usize,
}

impl Tail {
    pub fn new(max_bytes: usize) -> Tail {
        Tail { store: Memory::default(), records: Default::default(), max_bytes }
    }

    /// Hold a record of the log until [`Tail::written`]. Beyond the limit
    /// the oldest records go: they are the next ones Cassandra gets.
    pub fn add(&self, lsn: u64, events: Vec<Event>) {
        let mut r = self.records.lock().unwrap_or_else(|e| e.into_inner());
        if lsn <= r.written {
            return;
        }
        self.store.insert(&events);
        let bytes = events.iter().map(|e| e.data().len() + OVERHEAD).sum();
        r.bytes += bytes;
        r.held.insert(lsn, (bytes, events));
        while r.bytes > self.max_bytes
            && let Some((lsn, (bytes, events))) = r.held.pop_first()
        {
            r.bytes -= bytes;
            r.left_out.insert(lsn, events.len() as u64);
            self.store.remove(&events);
        }
    }

    /// Cassandra has every record up to this one.
    pub fn written(&self, lsn: u64) {
        let mut r = self.records.lock().unwrap_or_else(|e| e.into_inner());
        r.written = r.written.max(lsn);
        while let Some(first) = r.held.first_entry().filter(|f| *f.key() <= lsn) {
            let (bytes, events) = first.remove();
            r.bytes -= bytes;
            self.store.remove(&events);
        }
        r.left_out = r.left_out.split_off(&(lsn + 1));
        // Cassandra's state of every alarm is as new as ours now.
        if r.held.is_empty() && r.left_out.is_empty() {
            self.store.clear();
        }
    }

    /// Waiting events that a search does not find.
    pub fn left_out(&self) -> u64 {
        self.records.lock().unwrap_or_else(|e| e.into_inner()).left_out.values().sum()
    }
}

/// Everything saved: what the store has and what still waits for it.
/// Only for reading.
pub struct View {
    /// `None`: only what waits.
    store: Option<Arc<dyn Store>>,
    tail: Arc<Tail>,
}

impl View {
    pub fn new(store: Arc<dyn Store>, tail: Arc<Tail>) -> View {
        View { store: Some(store), tail }
    }

    pub fn waiting_only(tail: Arc<Tail>) -> View {
        View { store: None, tail }
    }
}

fn read_only<T>() -> Result<T> {
    Err(Error::Other("a view can't be written to".into()))
}

/// The newer of both, field by field.
fn newest(mut a: Current, b: Current) -> Current {
    if a.cells.is_empty() {
        return b;
    }
    for (f, c) in b.cells {
        if a.cells.get(f).is_none_or(|old| c.newer(old)) {
            a.cells.insert(f, c);
        }
    }
    a
}

/// Two streams in the same order as one. Of an event in both, the one from
/// `first` stays, which is the store's: it keeps what it got first.
fn merge(first: Events, second: Events, newest_first: bool) -> Events {
    let start = (first.peekable(), second.peekable());
    let next = move |(mut a, mut b): (futures::stream::Peekable<Events>, futures::stream::Peekable<Events>)| async move {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let order = match (std::pin::Pin::new(&mut a).peek().await, std::pin::Pin::new(&mut b).peek().await) {
            (Some(Ok(x)), Some(Ok(y))) => {
                let o = (x.time, &x.id).cmp(&(y.time, &y.id));
                if newest_first { o.reverse() } else { o }
            }
            (Some(_), _) => Less,
            (None, _) => Greater,
        };
        let e = match order {
            Less => a.next().await,
            Greater => b.next().await,
            Equal => {
                b.next().await;
                a.next().await
            }
        }?;
        Some((e, (a, b)))
    };
    Box::pin(futures::stream::unfold(start, next))
}

/// The tail is always asked first: an event leaves it only after the store
/// has it, so it is seen in at least one of them.
#[async_trait]
impl Store for View {
    async fn slots(&self, stream: &str, from: i64, to: i64) -> Result<Vec<i64>> {
        let mut v = self.tail.store.slots(stream, from, to).await?;
        if let Some(s) = &self.store {
            v.extend(s.slots(stream, from, to).await?);
            v.sort_unstable();
            v.dedup();
        }
        Ok(v)
    }

    async fn read(&self, p: &Partition, from: i64, to: i64, newest_first: bool) -> Result<Events> {
        let waiting = self.tail.store.rows(p, from, to, newest_first);
        let none = waiting.is_empty();
        let waiting: Events = Box::pin(futures::stream::iter(waiting.into_iter().map(Ok)));
        let Some(s) = &self.store else { return Ok(waiting) };
        let saved = s.read(p, from, to, newest_first).await?;
        Ok(if none { saved } else { merge(saved, waiting, newest_first) })
    }

    async fn streams(&self) -> Result<Vec<Stream>> {
        let mut all: BTreeMap<String, Stream> =
            self.tail.store.streams().await?.into_iter().map(|s| (s.name.clone(), s)).collect();
        if let Some(s) = &self.store {
            all.extend(s.streams().await?.into_iter().map(|s| (s.name.clone(), s)));
        }
        Ok(all.into_values().collect())
    }

    async fn alarms(&self, stream: &str) -> Result<Vec<Current>> {
        let waiting = self.tail.store.alarms(stream).await?;
        let Some(s) = &self.store else { return Ok(waiting) };
        let saved = s.alarms(stream).await?;
        if waiting.is_empty() {
            return Ok(saved);
        }
        let mut all: BTreeMap<(String, String), Current> = BTreeMap::new();
        for a in saved.into_iter().chain(waiting) {
            let old = all.entry((a.alarm.clone(), a.branch.clone())).or_default();
            *old = newest(std::mem::take(old), a);
        }
        Ok(all.into_values().collect())
    }

    async fn alarm(&self, stream: &str, alarm: &str, branch: &str) -> Result<Current> {
        let waiting = self.tail.store.alarm(stream, alarm, branch).await?;
        let Some(s) = &self.store else { return Ok(waiting) };
        Ok(newest(s.alarm(stream, alarm, branch).await?, waiting))
    }

    async fn check(&self) -> Result<()> {
        match &self.store {
            Some(s) => s.check().await,
            None => Ok(()),
        }
    }

    async fn write(&self, _: Vec<Event>) -> Result<()> {
        read_only()
    }

    async fn set_retention(&self, _: &str, _: Option<u32>) -> Result<()> {
        read_only()
    }

    async fn delete(&self, _: &str, _: i64, _: &[i64], _: &BTreeSet<String>) -> Result<()> {
        read_only()
    }

    async fn write_alarms(&self, _: &[Event]) -> Result<()> {
        read_only()
    }

    async fn delete_alarms(&self, _: &str, _: &[Current]) -> Result<()> {
        read_only()
    }
}
