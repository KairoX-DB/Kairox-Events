//! Where events are kept. [`crate::cassandra`] is the real store;
//! [`Memory`] is for tests and trying things out.
//!
//! Events are kept twice, each copy cut into partitions of bounded size:
//! by stream and 10 minutes, and by source and day. An index says which 10
//! minutes hold anything, so a quiet month costs one read, not 4,320.

use crate::event::Event;
use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Mutex;

/// Width of a slot in microseconds (10 minutes).
pub const SLOT: i64 = 600_000_000;
/// Width of a day in microseconds.
pub const DAY: i64 = 86_400_000_000;

pub fn slot_of(time: i64) -> i64 {
    time.div_euclid(SLOT)
}

pub fn day_of(time: i64) -> i64 {
    time.div_euclid(DAY)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Cassandra is down or busy: the caller should try again.
    Unavailable(String),
    Other(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Unavailable(m) | Error::Other(m) => f.write_str(m),
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Partition {
    Slot { stream: String, slot: i64 },
    Source { stream: String, source: String, day: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stream {
    pub name: String,
    /// Days events are kept; `None` keeps them forever.
    pub retention_days: Option<u32>,
}

pub type Events = BoxStream<'static, Result<Event>>;

#[async_trait]
pub trait Store: Send + Sync {
    /// Save every event, or fail. An event whose stream, time and id are
    /// already there stays as it is. Safe to repeat after a failure.
    async fn write(&self, events: Vec<Event>) -> Result<()>;

    /// Slots of a stream from `from` to `to` (inclusive) that may hold
    /// events, in order.
    async fn slots(&self, stream: &str, from: i64, to: i64) -> Result<Vec<i64>>;

    /// Events of a partition with `from <= time <= to`, ordered by time and
    /// id, or backwards.
    async fn read(&self, p: &Partition, from: i64, to: i64, newest_first: bool) -> Result<Events>;

    /// Every stream, by name.
    async fn streams(&self) -> Result<Vec<Stream>>;

    async fn set_retention(&self, stream: &str, days: Option<u32>) -> Result<()>;

    /// Delete these slots, the `sources` partitions of their day, and last
    /// the slots' index entries.
    async fn delete(&self, stream: &str, day: i64, slots: &[i64], sources: &BTreeSet<String>) -> Result<()>;

    /// Is the store reachable?
    async fn check(&self) -> Result<()>;

    /// The store may have lost writes it confirmed: trust nothing
    /// remembered about what is in it.
    fn forget(&self) {}

    /// Which of these (time, id) this partition does not hold.
    async fn absent(&self, p: Partition, mut want: HashSet<(i64, String)>) -> Result<Vec<(String, i64, String)>> {
        let from = want.iter().map(|w| w.0).min().unwrap_or_default();
        let to = want.iter().map(|w| w.0).max().unwrap_or_default();
        let mut found = self.read(&p, from, to, false).await?;
        while let Some(e) = found.try_next().await? {
            want.remove(&(e.time, e.id));
        }
        let (Partition::Slot { stream, .. } | Partition::Source { stream, .. }) = p;
        Ok(want.into_iter().map(|(time, id)| (stream.clone(), time, id)).collect())
    }

    /// Which of these events a search would not find: absent from one of
    /// the two copies, or from the index. Events past their stream's
    /// retention are not missed.
    async fn missing(&self, events: &[Event]) -> Result<Vec<Event>> {
        let today = day_of(crate::event::now_micros());
        let streams: HashMap<String, Option<u32>> =
            self.streams().await?.into_iter().map(|s| (s.name, s.retention_days)).collect();
        let expired = |e: &Event| match streams.get(&e.stream) {
            Some(Some(keep)) => day_of(e.time) < today - i64::from(*keep),
            _ => false,
        };
        let mut spans: HashMap<&str, (i64, i64)> = HashMap::new();
        let mut parts: BTreeMap<Partition, Vec<&Event>> = BTreeMap::new();
        for e in events.iter().filter(|e| !expired(e)) {
            let slot = slot_of(e.time);
            let s = spans.entry(&e.stream).or_insert((slot, slot));
            *s = (s.0.min(slot), s.1.max(slot));
            for p in partitions(e) {
                parts.entry(p).or_default().push(e);
            }
        }
        let mut indexed: HashSet<(&str, i64)> = HashSet::new();
        for (stream, (from, to)) in &spans {
            if streams.contains_key(*stream) {
                indexed.extend(self.slots(stream, *from, *to).await?.into_iter().map(|s| (*stream, s)));
            }
        }
        let mut reads = Vec::with_capacity(parts.len());
        for (p, list) in parts {
            reads.push(self.absent(p, list.into_iter().map(|e| (e.time, e.id.clone())).collect()));
        }
        let gone: Vec<Vec<(String, i64, String)>> =
            futures::stream::iter(reads).buffer_unordered(16).try_collect().await?;
        let gone: HashSet<_> = gone.into_iter().flatten().collect();
        let lost = |e: &&Event| {
            !expired(e)
                && (gone.contains(&(e.stream.clone(), e.time, e.id.clone()))
                    || !indexed.contains(&(e.stream.as_str(), slot_of(e.time))))
        };
        Ok(events.iter().filter(lost).cloned().collect())
    }
}

/// Where an event is kept.
fn partitions(e: &Event) -> Vec<Partition> {
    let mut v = vec![Partition::Slot { stream: e.stream.clone(), slot: slot_of(e.time) }];
    if !e.body.source.is_empty() {
        v.push(Partition::Source { stream: e.stream.clone(), source: e.body.source.clone(), day: day_of(e.time) });
    }
    v
}

type Rows = BTreeMap<Partition, BTreeMap<(i64, String), Event>>;

#[derive(Default)]
pub struct Memory {
    rows: Mutex<Rows>,
    streams: Mutex<BTreeMap<String, Option<u32>>>,
}

#[async_trait]
impl Store for Memory {
    async fn write(&self, events: Vec<Event>) -> Result<()> {
        let mut rows = self.rows.lock().unwrap();
        let mut streams = self.streams.lock().unwrap();
        for e in events {
            streams.entry(e.stream.clone()).or_default();
            for p in partitions(&e) {
                rows.entry(p).or_default().entry((e.time, e.id.clone())).or_insert_with(|| e.clone());
            }
        }
        Ok(())
    }

    async fn slots(&self, stream: &str, from: i64, to: i64) -> Result<Vec<i64>> {
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .keys()
            .filter_map(|p| match p {
                Partition::Slot { stream: s, slot } if s == stream && (from..=to).contains(slot) => Some(*slot),
                _ => None,
            })
            .collect())
    }

    async fn read(&self, p: &Partition, from: i64, to: i64, newest_first: bool) -> Result<Events> {
        let rows = self.rows.lock().unwrap();
        let mut v: Vec<Result<Event>> = rows
            .get(p)
            .into_iter()
            .flat_map(|r| r.values())
            .filter(|e| (from..=to).contains(&e.time))
            .cloned()
            .map(Ok)
            .collect();
        if newest_first {
            v.reverse();
        }
        Ok(Box::pin(futures::stream::iter(v)))
    }

    async fn streams(&self) -> Result<Vec<Stream>> {
        let s = self.streams.lock().unwrap();
        Ok(s.iter().map(|(n, r)| Stream { name: n.clone(), retention_days: *r }).collect())
    }

    async fn set_retention(&self, stream: &str, days: Option<u32>) -> Result<()> {
        self.streams.lock().unwrap().insert(stream.into(), days);
        Ok(())
    }

    async fn delete(&self, stream: &str, day: i64, slots: &[i64], sources: &BTreeSet<String>) -> Result<()> {
        let mut rows = self.rows.lock().unwrap();
        for s in slots {
            rows.remove(&Partition::Slot { stream: stream.into(), slot: *s });
        }
        for s in sources {
            rows.remove(&Partition::Source { stream: stream.into(), source: s.clone(), day });
        }
        Ok(())
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }
}
