//! Questions about alarms: what is open, and what happened to this one?

use crate::alarm::{Current, FLAGS, Occurrence, occurrences};
use crate::event::{Event, Time, check_stream};
use crate::query::{Filter, Order, Query, QueryError, search};
use crate::store::{DAY, Store};
use futures::{StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

const MAX_LIMIT: usize = 10_000;
/// Most steps in one history.
const MAX_STEPS: usize = 10_000;
/// Alarms per answer whose start is looked up in their steps.
const MAX_LOOKUPS: usize = 200;

/// Which open alarms. Lists are "any of"; different fields must all match.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ActiveFilter {
    pub streams: Vec<String>,
    pub alarms: Vec<String>,
    pub sources: Vec<String>,
    pub types: Vec<String>,
    pub severity_min: Option<u16>,
    pub severity_max: Option<u16>,
    /// Flags with exactly these values. For `shelved`, `suppressed` and
    /// `out_of_service` unknown counts as false.
    pub state: BTreeMap<String, bool>,
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ActiveQuery {
    pub filter: ActiveFilter,
    pub limit: Option<usize>,
}

pub struct Active {
    pub alarms: Vec<Value>,
    /// Open alarms that match, also beyond the limit.
    pub total: usize,
}

fn any(l: &[String], v: &Value) -> bool {
    l.is_empty() || v.as_str().is_some_and(|v| l.iter().any(|x| x == v))
}

impl ActiveFilter {
    fn matches(&self, a: &Current) -> bool {
        let severity = a.get("severity").as_u64();
        (self.alarms.is_empty() || self.alarms.contains(&a.alarm))
            && any(&self.sources, a.get("source"))
            && any(&self.types, a.get("type"))
            && self.severity_min.is_none_or(|m| severity.is_some_and(|s| s >= m.into()))
            && self.severity_max.is_none_or(|m| severity.is_some_and(|s| s <= m.into()))
            && self.state.iter().all(|(k, want)| match a.get(k) {
                Value::Bool(b) => b == want,
                _ => !want && matches!(k.as_str(), "shelved" | "suppressed" | "out_of_service"),
            })
    }
}

/// The open alarms, the most severe first and then the last changed first.
pub async fn active(store: &dyn Store, q: ActiveQuery, now: i64) -> Result<Active, QueryError> {
    let limit = q.limit.unwrap_or(1000);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(format!("limit must be 1 to {MAX_LIMIT}").into());
    }
    if q.filter.streams.is_empty() {
        return Err("name at least one stream".to_string().into());
    }
    q.filter.streams.iter().try_for_each(|s| check_stream(s))?;
    if let Some(k) = q.filter.state.keys().find(|k| !FLAGS.contains(&k.as_str())) {
        return Err(format!("unknown field 'state.{k}'; known are {}", FLAGS.join(", ")).into());
    }
    let mut open: Vec<(&String, Current)> = vec![];
    for stream in &q.filter.streams {
        let l = store.alarms(stream).await?;
        open.extend(l.into_iter().filter(|a| a.open() && q.filter.matches(a)).map(|a| (stream, a)));
    }
    let total = open.len();
    let key = |a: &(&String, Current)| (a.1.get("severity").as_u64(), a.1.changed());
    open.sort_by_key(|a| std::cmp::Reverse(key(a)));
    open.truncate(limit);
    // Who sends only states does not say when they began.
    let unknown = |a: &Current| {
        let on = |f| a.get(f) == &Value::Bool(true);
        (on("active") && a.get("active_since").is_null()) || (on("acknowledged") && a.get("acknowledged_at").is_null())
    };
    let ask: Vec<usize> = (0..open.len()).filter(|i| unknown(&open[*i].1)).take(MAX_LOOKUPS).collect();
    let open = &open;
    let found: BTreeMap<usize, Occurrence> = futures::stream::iter(ask)
        .map(|i| async move {
            let (stream, a) = &open[i];
            let q = HistoryQuery { stream: stream.to_string(), alarm: a.alarm.clone(), ..Default::default() };
            let l = history(store, q, now).await?.occurrences;
            Ok::<_, QueryError>(l.into_iter().rfind(|o| o.branch == a.branch).map(|o| (i, o)))
        })
        .buffer_unordered(16)
        .try_filter_map(|o| async { Ok(o) })
        .try_collect()
        .await?;
    let one = |(i, (stream, a)): (usize, &(&String, Current))| {
        let mut v = a.json(stream);
        if let Some(o) = found.get(&i) {
            let text = |t: Option<i64>| t.map(crate::event::time_text);
            if v["active"] == true && v["active_since"].is_null() {
                v["active_since"] = json!(text(o.raised));
            }
            if v["acknowledged"] == true && v["acknowledged_at"].is_null() {
                v["acknowledged_at"] = json!(text(o.acknowledged));
                v["acknowledged_by"] = json!(o.acknowledged_by);
            }
        }
        v
    };
    Ok(Active { alarms: open.iter().enumerate().map(one).collect(), total })
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryQuery {
    pub stream: String,
    pub alarm: String,
    /// Default: 30 days before `to`.
    pub from: Option<Time>,
    pub to: Option<Time>,
}

pub struct History {
    /// Newest first.
    pub steps: Vec<Event>,
    /// Oldest first.
    pub occurrences: Vec<Occurrence>,
    /// False when there are more steps than one answer holds: the oldest
    /// are missing.
    pub complete: bool,
}

/// The steps of one alarm, and what they add up to.
pub async fn history(store: &dyn Store, q: HistoryQuery, now: i64) -> Result<History, QueryError> {
    let to = q.to.as_ref().map_or(Ok(now + DAY), Time::micros)?;
    let from = q.from.as_ref().map_or(Ok(to - 30 * DAY), Time::micros)?;
    let filter = Filter {
        streams: vec![q.stream],
        alarms: vec![q.alarm],
        from: Some(Time::Micros(from)),
        to: Some(Time::Micros(to)),
        ..Default::default()
    };
    let page = search(store, Query { filter, limit: Some(MAX_STEPS), ..Default::default() }, now).await?;
    let occurrences = occurrences(&page.events);
    Ok(History { steps: page.events, occurrences, complete: page.next.is_none() })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rebuild {
    pub streams: Vec<String>,
    pub from: Time,
    #[serde(default)]
    pub to: Option<Time>,
    #[serde(default)]
    pub after: Option<String>,
}

/// Work the saved steps into the present state again, for a table that was
/// lost or restored. Safe at any time: a newer state stays. Returns how many
/// steps it did and where to go on.
pub async fn rebuild(store: &dyn Store, q: Rebuild, now: i64) -> Result<(usize, Option<String>), QueryError> {
    let filter = Filter { streams: q.streams, from: Some(q.from), to: q.to, alarm_steps: true, ..Default::default() };
    let q = Query { filter, order: Order::OldestFirst, limit: Some(MAX_LIMIT), after: q.after };
    let page = search(store, q, now).await?;
    store.write_alarms(&page.events).await?;
    Ok((page.events.len(), page.next))
}
