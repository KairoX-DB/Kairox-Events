//! Searching and counting events, on any [`Store`].
//!
//! A search reads events in time order and stops when it has a page, or
//! when it has read `max_read` events. Either way it says where it stopped,
//! so the caller can go on from there: a search for a rare word over years
//! is many bounded requests, never one that ties up the server.

use crate::event::{Event, Time, check_stream};
use crate::store::{DAY, Events, Partition, Result, SLOT, Store, day_of, slot_of};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

const HOUR: i64 = 3_600_000_000;
/// Partitions opened ahead of the one being read.
const AHEAD: usize = 32;
/// Up to this many sources are read from the by-source copy.
const MAX_SOURCE_READS: usize = 20;
const MAX_LIMIT: usize = 10_000;
const MAX_READ: usize = 1_000_000;
const DEFAULT_READ: usize = 200_000;
const MAX_LIST: usize = 1000;
const MAX_GROUPS: usize = 10_000;

/// Which events. Lists are "any of"; different fields must all match.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Filter {
    pub streams: Vec<String>,
    /// Default: 24 hours before `to`.
    pub from: Option<Time>,
    /// Inclusive. Default: an hour from now, for sources whose clock is ahead.
    pub to: Option<Time>,
    pub sources: Vec<String>,
    pub categories: Vec<String>,
    pub types: Vec<String>,
    pub users: Vec<String>,
    pub stations: Vec<String>,
    /// Steps of these alarms.
    pub alarms: Vec<String>,
    /// Only steps of alarms.
    #[serde(skip)]
    pub alarm_steps: bool,
    pub severity_min: Option<u16>,
    pub severity_max: Option<u16>,
    /// Words anywhere in the message, ignoring case.
    pub text: Option<String>,
    /// Attributes that must have exactly these values.
    pub attributes: BTreeMap<String, Value>,
    /// Most events to read in this request.
    pub max_read: Option<usize>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Order {
    #[default]
    NewestFirst,
    OldestFirst,
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Query {
    pub filter: Filter,
    pub order: Order,
    pub limit: Option<usize>,
    /// `next` of the page before.
    pub after: Option<String>,
}

#[derive(Debug)]
pub struct Page {
    pub events: Vec<Event>,
    /// Where to go on; `None` when everything was read.
    pub next: Option<String>,
    /// Events read, matching or not.
    pub read: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupBy {
    Stream,
    Source,
    Category,
    Type,
    Severity,
    User,
    Station,
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Count {
    pub filter: Filter,
    /// Count per time step of this many seconds.
    pub every_seconds: Option<i64>,
    pub group_by: Option<GroupBy>,
    pub after: Option<String>,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct Bucket {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    pub count: u64,
}

#[derive(Debug)]
pub struct Counted {
    pub total: u64,
    pub buckets: Vec<Bucket>,
    pub next: Option<String>,
    pub read: usize,
}

/// What went wrong: the request, or the store.
#[derive(Debug)]
pub enum QueryError {
    Invalid(String),
    Store(crate::store::Error),
}

impl From<crate::store::Error> for QueryError {
    fn from(e: crate::store::Error) -> Self {
        QueryError::Store(e)
    }
}

impl From<String> for QueryError {
    fn from(e: String) -> Self {
        QueryError::Invalid(e)
    }
}

/// Position of an event in the order all searches use.
type Key = (i64, String, String);

fn key(e: &Event) -> Key {
    (e.time, e.stream.clone(), e.id.clone())
}

fn cursor(k: &Key) -> String {
    format!("{}:{}:{}", k.0, k.1, k.2)
}

fn parse_cursor(s: &str) -> std::result::Result<Key, String> {
    let bad = || "after must be the 'next' of an earlier answer".to_string();
    let mut p = s.splitn(3, ':');
    let (Some(t), Some(stream), Some(id)) = (p.next(), p.next(), p.next()) else { return Err(bad()) };
    Ok((t.parse().map_err(|_| bad())?, stream.into(), id.into()))
}

/// A checked filter.
struct Plan {
    f: Filter,
    from: i64,
    to: i64,
    text: Option<String>,
    max_read: usize,
    newest_first: bool,
    after: Option<Key>,
}

impl Plan {
    fn new(mut f: Filter, order: Order, after: Option<&str>, now: i64) -> std::result::Result<Plan, String> {
        if f.streams.is_empty() {
            return Err("name at least one stream".into());
        }
        for l in [
            &mut f.streams,
            &mut f.sources,
            &mut f.categories,
            &mut f.types,
            &mut f.users,
            &mut f.stations,
            &mut f.alarms,
        ] {
            if l.len() > MAX_LIST {
                return Err(format!("a list may hold at most {MAX_LIST} entries"));
            }
            l.sort();
            l.dedup();
        }
        f.streams.iter().try_for_each(|s| check_stream(s))?;
        let mut to = f.to.as_ref().map_or(Ok(now + HOUR), Time::micros)?;
        let mut from = f.from.as_ref().map_or(Ok(to - DAY), Time::micros)?;
        if from > to {
            return Err("from must not be after to".into());
        }
        let newest_first = order == Order::NewestFirst;
        let after = after.map(parse_cursor).transpose()?;
        if let Some((t, ..)) = &after {
            if newest_first { to = to.min(*t) } else { from = from.max(*t) }
        }
        let text = f.text.as_ref().map(|t| t.trim().to_lowercase()).filter(|t| !t.is_empty());
        let max_read = f.max_read.unwrap_or(DEFAULT_READ).clamp(1, MAX_READ);
        Ok(Plan { f, from, to, text, max_read, newest_first, after })
    }

    fn matches(&self, e: &Event) -> bool {
        let (f, b) = (&self.f, &e.body);
        let any = |l: &Vec<String>, v: &String| l.is_empty() || l.binary_search(v).is_ok();
        let alarm = b.alarm.as_ref();
        (!f.alarm_steps || alarm.is_some())
            && (f.alarms.is_empty() || alarm.is_some_and(|a| f.alarms.binary_search(&a.alarm).is_ok()))
            && any(&f.sources, &b.source)
            && any(&f.categories, &b.category)
            && any(&f.types, &b.kind)
            && any(&f.users, &b.user)
            && any(&f.stations, &b.station)
            && f.severity_min.is_none_or(|m| b.severity.is_some_and(|s| s >= m))
            && f.severity_max.is_none_or(|m| b.severity.is_some_and(|s| s <= m))
            && f.attributes.iter().all(|(k, v)| b.attributes.get(k) == Some(v))
            && self.text.as_ref().is_none_or(|t| b.message.to_lowercase().contains(t))
    }

    /// The partitions to read, grouped by time, in reading order.
    async fn partitions(&self, store: &dyn Store) -> Result<Vec<Vec<Partition>>> {
        let names: Vec<String> = match self.f.alarms.is_empty() {
            true => self.f.sources.clone(),
            false => self.f.alarms.iter().map(|a| crate::alarm::partition(a)).collect(),
        };
        let by_source = !names.is_empty() && !names.iter().any(String::is_empty) && names.len() <= MAX_SOURCE_READS;
        let mut groups: BTreeMap<i64, Vec<Partition>> = BTreeMap::new();
        for stream in &self.f.streams {
            let slots = store.slots(stream, slot_of(self.from), slot_of(self.to)).await?;
            if by_source {
                let mut days: Vec<i64> = slots.iter().map(|s| day_of(s * SLOT)).collect();
                days.dedup();
                for day in days {
                    let of = |s: &String| Partition::Source { stream: stream.clone(), source: s.clone(), day };
                    groups.entry(day).or_default().extend(names.iter().map(of));
                }
            } else {
                for slot in slots {
                    groups.entry(slot).or_default().push(Partition::Slot { stream: stream.clone(), slot });
                }
            }
        }
        let mut v: Vec<_> = groups.into_values().collect();
        if self.newest_first {
            v.reverse();
        }
        Ok(v)
    }

    /// Give every matching event to `take`, in order, until it returns
    /// false or `max_read` events were read. Returns the last position when
    /// it stopped early, and the events read.
    async fn run(&self, store: &dyn Store, mut take: impl FnMut(Event) -> bool) -> Result<(Option<String>, usize)> {
        let groups = self.partitions(store).await?;
        let mut opened = futures::stream::iter(groups)
            .map(|g| async move {
                let open = g.iter().map(|p| store.read(p, self.from, self.to, self.newest_first));
                futures::future::try_join_all(open).await
            })
            .buffered(AHEAD);
        let mut read = 0;
        while let Some(parts) = opened.next().await {
            let mut merge = Merge::new(parts?, self.newest_first).await?;
            while let Some(e) = merge.next().await? {
                let k = key(&e);
                if let Some(a) = &self.after
                    && (if self.newest_first { k >= *a } else { k <= *a })
                {
                    continue;
                }
                read += 1;
                let go_on = !self.matches(&e) || take(e);
                if !go_on || read >= self.max_read {
                    return Ok((Some(cursor(&k)), read));
                }
            }
        }
        Ok((None, read))
    }
}

/// Several ordered partitions as one ordered stream.
struct Merge {
    parts: Vec<(Event, Events)>,
    newest_first: bool,
}

impl Merge {
    async fn new(parts: Vec<Events>, newest_first: bool) -> Result<Merge> {
        let mut m = Merge { parts: Vec::with_capacity(parts.len()), newest_first };
        for mut p in parts {
            if let Some(e) = p.next().await {
                m.parts.push((e?, p));
            }
        }
        Ok(m)
    }

    async fn next(&mut self) -> Result<Option<Event>> {
        let ord = |a: &Event, b: &Event| (a.time, &a.stream, &a.id).cmp(&(b.time, &b.stream, &b.id));
        let it = self.parts.iter().enumerate();
        let first = if self.newest_first {
            it.max_by(|a, b| ord(&a.1.0, &b.1.0))
        } else {
            it.min_by(|a, b| ord(&a.1.0, &b.1.0))
        };
        let Some(i) = first.map(|(i, _)| i) else { return Ok(None) };
        let e = match self.parts[i].1.next().await {
            Some(n) => std::mem::replace(&mut self.parts[i].0, n?),
            None => self.parts.swap_remove(i).0,
        };
        Ok(Some(e))
    }
}

pub async fn search(store: &dyn Store, q: Query, now: i64) -> std::result::Result<Page, QueryError> {
    let limit = q.limit.unwrap_or(100);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(format!("limit must be 1 to {MAX_LIMIT}").into());
    }
    let plan = Plan::new(q.filter, q.order, q.after.as_deref(), now)?;
    let mut events = Vec::new();
    let (next, read) = plan
        .run(store, |e| {
            events.push(e);
            events.len() < limit
        })
        .await?;
    Ok(Page { events, next, read })
}

pub async fn count(store: &dyn Store, c: Count, now: i64) -> std::result::Result<Counted, QueryError> {
    let step = match c.every_seconds {
        Some(s) if !(1..=366 * 86_400).contains(&s) => {
            return Err("every_seconds must be 1 second to 366 days".to_string().into());
        }
        s => s.map(|s| s * 1_000_000),
    };
    let plan = Plan::new(c.filter, Order::OldestFirst, c.after.as_deref(), now)?;
    let mut total = 0u64;
    let mut groups: BTreeMap<(Option<i64>, Option<String>), u64> = BTreeMap::new();
    let mut too_many = false;
    let (next, read) = plan
        .run(store, |e| {
            total += 1;
            let b = &e.body;
            let g = c.group_by.map(|g| match g {
                GroupBy::Stream => e.stream.clone(),
                GroupBy::Source => b.source.clone(),
                GroupBy::Category => b.category.clone(),
                GroupBy::Type => b.kind.clone(),
                GroupBy::Severity => b.severity.map(|s| s.to_string()).unwrap_or_default(),
                GroupBy::User => b.user.clone(),
                GroupBy::Station => b.station.clone(),
            });
            *groups.entry((step.map(|s| e.time.div_euclid(s) * s), g)).or_default() += 1;
            too_many = groups.len() > MAX_GROUPS;
            !too_many
        })
        .await?;
    if too_many {
        return Err(format!("the answer has more than {MAX_GROUPS} rows; use a longer time step or a filter").into());
    }
    let buckets = if step.is_none() && c.group_by.is_none() {
        vec![]
    } else {
        groups
            .into_iter()
            .map(|((t, group), count)| Bucket { time: t.map(crate::event::time_text), group, count })
            .collect()
    };
    Ok(Counted { total, buckets, next, read })
}
