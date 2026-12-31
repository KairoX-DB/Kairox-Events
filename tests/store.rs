//! What every store must do. Runs on the memory store, and on a real
//! Cassandra when `KAIROX_EVENTS_TEST_CASSANDRA` holds its address.

use futures::TryStreamExt;
use kairox_events::alarm::Current;
use kairox_events::alarm::NewAlarm;
use kairox_events::alarms::{self, ActiveQuery};
use kairox_events::buffer::{Saved, Saver};
use kairox_events::cassandra::{Cassandra, Config};
use kairox_events::event::{Event, NewEvent};
use kairox_events::query::{Count, Counted, Page, Query, count, search};
use kairox_events::retention;
use kairox_events::store::{DAY, Error, Memory, Partition, Result, Store, slot_of};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

/// 2026-12-29T00:00:00Z
const T: i64 = 1_798_502_400_000_000;
const SEC: i64 = 1_000_000;

async fn cassandra() -> Option<Arc<dyn Store>> {
    let node = std::env::var("KAIROX_EVENTS_TEST_CASSANDRA").ok()?;
    let s = scylla::client::session_builder::SessionBuilder::new().known_node(&node).build().await.unwrap();
    let ks = "kairox_events_test";
    s.query_unpaged(
        format!("CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"),
        &[],
    )
    .await
    .unwrap();
    s.await_schema_agreement().await.unwrap();
    Some(Arc::new(
        Cassandra::new(Config {
            nodes: vec![node],
            keyspace: ks.into(),
            datacenter: None,
            username: None,
            password: None,
            timeout: Duration::from_secs(10),
        })
        .unwrap(),
    ))
}

/// A stream name no other test or run uses.
fn fresh(name: &str) -> String {
    format!("{name}-{}", kairox_events::event::now_micros())
}

fn ev(stream: &str, v: Value, received: i64) -> Event {
    serde_json::from_value::<NewEvent>(v).unwrap().check(Some(stream), received).unwrap()
}

async fn find(s: &dyn Store, q: Value) -> Page {
    search(s, serde_json::from_value::<Query>(q).unwrap(), T + DAY).await.unwrap()
}

async fn tally(s: &dyn Store, q: Value) -> Counted {
    count(s, serde_json::from_value::<Count>(q).unwrap(), T + DAY).await.unwrap()
}

fn ids(p: &Page) -> Vec<&str> {
    p.events.iter().map(|e| e.id.as_str()).collect()
}

/// Run a check on each store there is.
macro_rules! on_every_store {
    ($($name:ident),*) => { $(
        mod $name {
            #[tokio::test]
            async fn memory() {
                super::$name(std::sync::Arc::new(super::Memory::default())).await;
            }
            #[tokio::test]
            async fn cassandra() {
                match super::cassandra().await {
                    Some(s) => super::$name(s).await,
                    None => eprintln!("skipped: KAIROX_EVENTS_TEST_CASSANDRA is not set"),
                }
            }
        }
    )* };
}
on_every_store!(
    stored_once,
    never_changes,
    filters,
    pages,
    reads_are_bounded,
    counts,
    two_streams,
    old_events_go,
    alarms_in_any_order,
    alarm_history,
    lost_alarm_state_is_noticed,
    closed_alarms_go,
    rebuilt
);

fn al(stream: &str, v: Value, received: i64) -> Event {
    serde_json::from_value::<NewAlarm>(v).unwrap().check(Some(stream), T + received).unwrap()
}

async fn open(s: &dyn Store, stream: &str, state: Value) -> Vec<Value> {
    let q = json!({"filter": {"streams": [stream], "state": state}});
    alarms::active(s, serde_json::from_value::<ActiveQuery>(q).unwrap(), T + DAY).await.unwrap().alarms
}

async fn story(s: &dyn Store, stream: &str, alarm: &str) -> alarms::History {
    let q = json!({"stream": stream, "alarm": alarm, "from": T - DAY, "to": T + DAY});
    alarms::history(s, serde_json::from_value(q).unwrap(), T + DAY).await.unwrap()
}

/// The life of one alarm, one step a second.
fn life(st: &str, alarm: &str) -> Vec<Event> {
    [
        json!({"action": "raised", "severity": 900, "source": "P1", "value": 412.5}),
        json!({"action": "acknowledged", "user": "asha"}),
        json!({"action": "shelved"}),
        json!({"action": "cleared"}),
        json!({"action": "raised", "severity": 500}),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, mut v)| {
        v["alarm"] = alarm.into();
        v["time"] = (T + i as i64 * SEC).into();
        al(st, v, i as i64)
    })
    .collect()
}

async fn alarms_in_any_order(s: Arc<dyn Store>) {
    let st = fresh("alarms");
    let (a, mut b) = (life(&st, "A"), life(&st, "B"));
    b.reverse();
    for e in a.iter().chain(&b).chain(&a[..2]) {
        s.write(vec![e.clone()]).await.unwrap();
    }
    s.write(life(&st, "C")[..4].to_vec()).await.unwrap();
    s.write(vec![al(&st, json!({"alarm": "A", "branch": "old", "time": T, "action": "raised"}), 0)]).await.unwrap();
    let mut l = open(&*s, &st, json!({})).await;
    assert_eq!(l.len(), 3, "C is closed: {l:?}");
    // The two with a severity come first.
    assert_eq!(l.pop().unwrap()["branch"], "old");
    l.sort_by_key(|a| a["alarm"].to_string());
    for (a, name) in l.iter().zip(["A", "B"]) {
        assert_eq!((&a["alarm"], &a["active"], &a["acknowledged"]), (&json!(name), &json!(true), &json!(false)));
        assert_eq!((&a["severity"], &a["source"], &a["shelved"]), (&json!(500), &json!("P1"), &json!(true)));
        assert_eq!(a["active_since"], "2026-12-29T00:00:04.000000Z");
        assert_eq!(a["acknowledged_by"], Value::Null, "that was the time before");
    }
    assert_eq!(open(&*s, &st, json!({"shelved": false})).await.len(), 1);
}

async fn alarm_history(s: Arc<dyn Store>) {
    let st = fresh("history");
    s.write(life(&st, "A")).await.unwrap();
    s.write(life(&st, "B")).await.unwrap();
    let h = story(&*s, &st, "A").await;
    assert_eq!((h.steps.len(), h.occurrences.len(), h.complete), (5, 2, true));
    let o = h.occurrences[0].json();
    assert_eq!((&o["seconds_to_acknowledge"], &o["seconds_active"]), (&json!(1.0), &json!(3.0)));
    assert_eq!(o["acknowledged_by"], "asha");
    // Alarm steps are events too, but a source with the alarm's name has none.
    let f = |v: &str| json!({"filter": {"streams": [st], "from": T, "to": T + 9 * SEC, v: ["A"]}});
    assert_eq!(find(&*s, f("sources")).await.events.len(), 0);
    let all = json!({"filter": {"streams": [st], "from": T, "to": T + 9 * SEC, "categories": ["alarm"]}});
    assert_eq!(find(&*s, all).await.events.len(), 10);

    // A sender of whole states does not say when they began.
    let state = |t: i64, v: Value| al(&st, json!({"alarm": "S", "time": T + t * SEC, "user": "ravi", "state": v}), t);
    s.write(vec![
        state(1, json!({"active": false, "acknowledged": true})),
        state(2, json!({"active": true, "acknowledged": false})),
        state(3, json!({"active": true, "acknowledged": true})),
        state(4, json!({"active": true, "acknowledged": true})),
    ])
    .await
    .unwrap();
    let l = open(&*s, &st, json!({"acknowledged": true})).await;
    assert_eq!(l.len(), 1);
    assert_eq!(l[0]["active_since"], "2026-12-29T00:00:02.000000Z");
    assert_eq!(
        (&l[0]["acknowledged_at"], &l[0]["acknowledged_by"]),
        (&json!("2026-12-29T00:00:03.000000Z"), &json!("ravi"))
    );
}

/// The check before a step leaves the disk also looks at the present state.
async fn lost_alarm_state_is_noticed(s: Arc<dyn Store>) {
    let st = fresh("noticed");
    let steps = life(&st, "A");
    s.write(steps.clone()).await.unwrap();
    assert_eq!(s.missing(&steps).await.unwrap(), vec![]);
    let now = s.alarms(&st).await.unwrap();
    s.delete_alarms(&st, &now).await.unwrap();
    assert_eq!(s.alarms(&st).await.unwrap(), vec![]);
    assert_eq!(s.missing(&steps).await.unwrap().len(), steps.len());
}

async fn closed_alarms_go(s: Arc<dyn Store>) {
    let st = fresh("closed");
    s.write(life(&st, "open")).await.unwrap();
    s.write(life(&st, "closed")[..4].to_vec()).await.unwrap();
    s.set_retention(&st, Some(1)).await.unwrap();
    let names = |l: Vec<Current>| l.into_iter().map(|a| a.alarm).collect::<Vec<_>>();
    retention::run(&*s, T + DAY).await.unwrap();
    assert_eq!(s.alarms(&st).await.unwrap().len(), 2, "not old enough");
    retention::run(&*s, T + 3 * DAY).await.unwrap();
    assert_eq!(names(s.alarms(&st).await.unwrap()), ["open"], "an open alarm stays, however old");
    assert_eq!(story(&*s, &st, "closed").await.steps.len(), 0);
    let again = al(&st, json!({"alarm": "closed", "time": T + 4 * DAY, "action": "raised"}), 4 * DAY);
    s.write(vec![again]).await.unwrap();
    assert_eq!(s.alarms(&st).await.unwrap().len(), 2);
}

async fn rebuilt(s: Arc<dyn Store>) {
    let st = fresh("rebuilt");
    s.write(life(&st, "A")).await.unwrap();
    let q = json!({"streams": [st], "from": T, "to": T + DAY});
    let before = s.alarms(&st).await.unwrap();
    let r = alarms::rebuild(&*s, serde_json::from_value(q).unwrap(), T + DAY).await.unwrap();
    assert_eq!(r, (5, None));
    assert_eq!(s.alarms(&st).await.unwrap(), before);
}

async fn stored_once(s: Arc<dyn Store>) {
    let st = fresh("once");
    let batch = || {
        vec![
            ev(&st, json!({"time": T, "id": "a", "source": "P1"}), 1),
            // Same microsecond and source: a different event.
            ev(&st, json!({"time": T, "id": "b", "source": "P1"}), 1),
            // Same id at another time: a different event too.
            ev(&st, json!({"time": T + 1, "id": "a", "source": "P1"}), 1),
        ]
    };
    s.write(batch()).await.unwrap();
    s.write(batch()).await.unwrap();
    for sources in [json!([]), json!(["P1"])] {
        let p = find(&*s, json!({"filter": {"streams": [st], "from": T, "to": T + 1, "sources": sources}})).await;
        assert_eq!(ids(&p), ["a", "b", "a"]);
        assert_eq!(p.next, None);
    }
}

async fn never_changes(s: Arc<dyn Store>) {
    let st = fresh("first");
    let now = kairox_events::event::now_micros();
    let e = |m: &str, received| {
        let v =
            json!({"time": T, "id": "a", "source": "P1", "message": m, "user": if m == "second" { "eve" } else { "" }});
        vec![ev(&st, v, received)]
    };
    s.write(e("first", now)).await.unwrap();
    s.write(e("second", now + 5 * SEC)).await.unwrap();
    for sources in [json!([]), json!(["P1"])] {
        let p = find(&*s, json!({"filter": {"streams": [st], "from": T, "to": T, "sources": sources}})).await;
        assert_eq!(p.events, e("first", now), "the first version stays, whole");
    }
}

async fn filters(s: Arc<dyn Store>) {
    let st = fresh("filter");
    s.write(vec![
        ev(
            &st,
            json!({"time": T, "id": "1", "source": "P1", "category": "alarm", "type": "High", "severity": 900,
            "message": "Boiler Temperature high", "attributes": {"limit": 400}}),
            1,
        ),
        ev(
            &st,
            json!({"time": T + SEC, "id": "2", "source": "P2", "category": "action", "user": "asha",
            "station": "OS1", "message": "Setpoint changed", "value": 12.5}),
            1,
        ),
        ev(&st, json!({"time": T + 2 * SEC, "id": "3", "source": "P1", "severity": 100}), 1),
    ])
    .await
    .unwrap();
    for (f, want) in [
        (json!({}), vec!["1", "2", "3"]),
        (json!({"sources": ["P1"]}), vec!["1", "3"]),
        (json!({"sources": ["P2", "P1", "P9"]}), vec!["1", "2", "3"]),
        (json!({"sources": ["P1"], "severity_min": 500}), vec!["1"]),
        (json!({"severity_max": 500}), vec!["3"]),
        (json!({"categories": ["alarm", "action"]}), vec!["1", "2"]),
        (json!({"types": ["High"]}), vec!["1"]),
        (json!({"users": ["asha"], "stations": ["OS1"]}), vec!["2"]),
        (json!({"text": "TEMPERATURE"}), vec!["1"]),
        (json!({"attributes": {"limit": 400}}), vec!["1"]),
        (json!({"attributes": {"limit": 401}}), vec![]),
        (json!({"from": T + SEC, "to": T + SEC}), vec!["2"]),
        (json!({"from": T + 3 * SEC}), vec![]),
    ] {
        let mut filter = json!({"streams": [st], "from": T, "to": T + 10 * SEC});
        filter.as_object_mut().unwrap().extend(f.as_object().unwrap().clone());
        let p = find(&*s, json!({"filter": filter, "order": "oldest_first"})).await;
        assert_eq!(ids(&p), want, "{f}");
    }
    let q = json!({"filter": {"streams": [st], "from": T, "to": T + SEC}, "limit": 1});
    let e = find(&*s, q).await.events.remove(0);
    assert_eq!((e.json()["value"].clone(), e.json()["user"].clone()), (json!(12.5), json!("asha")));
}

/// Three days with several events in the same microsecond, across slots
/// and days: pages of any size give every event once, in order.
async fn pages(s: Arc<dyn Store>) {
    let st = fresh("pages");
    let events: Vec<Event> = (0..300)
        .map(|i| {
            ev(
                &st,
                json!({"time": T + (i / 3) * 2_500 * SEC, "id": format!("e{i:03}"), "source": format!("P{}", i % 2)}),
                1,
            )
        })
        .collect();
    s.write(events).await.unwrap();
    let all: Vec<String> = (0..300).map(|i| format!("e{i:03}")).collect();
    for (order, sources) in
        [("oldest_first", json!([])), ("newest_first", json!([])), ("newest_first", json!(["P0", "P1"]))]
    {
        for limit in [1, 7, 300, 1000] {
            let (mut got, mut after) = (vec![], Value::Null);
            loop {
                let f = json!({"streams": [st], "from": T, "to": T + 4 * DAY, "sources": sources});
                let p = find(&*s, json!({"filter": f, "order": order, "limit": limit, "after": after})).await;
                got.extend(p.events.into_iter().map(|e| e.id));
                match p.next {
                    Some(n) => after = n.into(),
                    None => break,
                }
            }
            if order == "newest_first" {
                got.reverse();
            }
            assert_eq!(got, all, "{order} by {limit}");
            if limit == 1 && sources != json!([]) {
                break;
            }
        }
    }
}

/// A search for something rare stops after `max_read` events and can go on.
async fn reads_are_bounded(s: Arc<dyn Store>) {
    let st = fresh("bounded");
    let events = (0..100)
        .map(|i| ev(&st, json!({"time": T + i * SEC, "message": if i == 5 { "needle" } else { "hay" }}), 1))
        .collect();
    s.write(events).await.unwrap();
    let f = json!({"streams": [st], "from": T, "to": T + DAY, "text": "needle", "max_read": 40});
    let (mut after, mut found, mut requests) = (Value::Null, 0, 0);
    loop {
        let p = find(&*s, json!({"filter": f, "after": after})).await;
        assert!(p.read <= 40);
        found += p.events.len();
        requests += 1;
        match p.next {
            Some(n) => after = n.into(),
            None => break,
        }
    }
    assert_eq!((found, requests), (1, 3));
}

async fn counts(s: Arc<dyn Store>) {
    let st = fresh("counts");
    let events =
        (0..120).map(|i| ev(&st, json!({"time": T + i * 30 * SEC, "source": format!("P{}", i % 3)}), 1)).collect();
    s.write(events).await.unwrap();
    let f = json!({"streams": [st], "from": T, "to": T + DAY});
    let c = tally(&*s, json!({"filter": f})).await;
    assert_eq!((c.total, c.buckets.len(), c.next), (120, 0, None));
    let c = tally(&*s, json!({"filter": f, "group_by": "source"})).await;
    let rows: Vec<_> = c.buckets.iter().map(|b| (b.group.as_deref().unwrap(), b.count)).collect();
    assert_eq!(rows, [("P0", 40), ("P1", 40), ("P2", 40)]);
    let c = tally(&*s, json!({"filter": f, "every_seconds": 1800})).await;
    let rows: Vec<_> = c.buckets.iter().map(|b| (b.time.as_deref().unwrap(), b.count)).collect();
    assert_eq!(rows, [("2026-12-29T00:00:00.000000Z", 60), ("2026-12-29T00:30:00.000000Z", 60)]);
}

async fn two_streams(s: Arc<dyn Store>) {
    let (a, b) = (fresh("a"), fresh("b"));
    s.write(vec![ev(&a, json!({"time": T, "id": "1"}), 1), ev(&b, json!({"time": T, "id": "2"}), 1)]).await.unwrap();
    let p = find(&*s, json!({"filter": {"streams": [a], "from": T, "to": T}})).await;
    assert_eq!(ids(&p), ["1"], "nothing of the other stream");
    let p = find(&*s, json!({"filter": {"streams": [a, b], "from": T, "to": T}})).await;
    assert_eq!(p.events.len(), 2);
    let names: BTreeSet<String> = s.streams().await.unwrap().into_iter().map(|s| s.name).collect();
    assert!(names.contains(&a) && names.contains(&b));
}

async fn old_events_go(s: Arc<dyn Store>) {
    let (st, other) = (fresh("old"), fresh("kept"));
    let events = |st: &str| (0..10).map(|d| ev(st, json!({"time": T - d * DAY, "source": "P1"}), 1)).collect();
    s.write(events(&st)).await.unwrap();
    s.write(events(&other)).await.unwrap();
    s.set_retention(&st, Some(3)).await.unwrap();
    // Writing more events must not forget the setting.
    s.write(vec![ev(&st, json!({"time": T + 1}), 1)]).await.unwrap();
    assert!(s.streams().await.unwrap().iter().any(|x| x.name == st && x.retention_days == Some(3)));
    retention::run(&*s, T + 5).await.unwrap();
    let total = async |st: &str, sources: Value| {
        let f = json!({"streams": [st], "from": T - 30 * DAY, "to": T, "sources": sources});
        tally(&*s, json!({"filter": f})).await.total
    };
    assert_eq!(total(&st, json!([])).await, 4);
    assert_eq!(total(&other, json!([])).await, 10);
    let gone = Partition::Source { stream: st.clone(), source: "P1".into(), day: (T - 5 * DAY) / DAY };
    let left: Vec<Event> = s.read(&gone, i64::MIN, i64::MAX, false).await.unwrap().try_collect().await.unwrap();
    assert!(left.is_empty(), "the by-source copy goes too");
    assert_eq!(s.slots(&st, 0, slot_of(T - 4 * DAY)).await.unwrap(), Vec::<i64>::new());
    s.set_retention(&st, None).await.unwrap();
    assert!(s.streams().await.unwrap().iter().any(|x| x.name == st && x.retention_days.is_none()));
}

/// A store that can be switched off.
#[derive(Default)]
struct Flaky {
    inner: Memory,
    down: AtomicBool,
    /// Confirm writes without keeping them, as a Cassandra does that is
    /// killed before its commit log is on disk.
    forgetful: AtomicBool,
}

impl Flaky {
    fn up(&self) -> Result<()> {
        if self.down.load(SeqCst) { Err(Error::Unavailable("down".into())) } else { Ok(()) }
    }
}

#[async_trait::async_trait]
impl Store for Flaky {
    async fn write(&self, events: Vec<Event>) -> Result<()> {
        self.up()?;
        if self.forgetful.load(SeqCst) {
            return Ok(());
        }
        self.inner.write(events).await
    }
    async fn slots(&self, s: &str, from: i64, to: i64) -> Result<Vec<i64>> {
        self.up()?;
        self.inner.slots(s, from, to).await
    }
    async fn read(&self, p: &Partition, from: i64, to: i64, n: bool) -> Result<kairox_events::store::Events> {
        self.up()?;
        self.inner.read(p, from, to, n).await
    }
    async fn streams(&self) -> Result<Vec<kairox_events::store::Stream>> {
        self.inner.streams().await
    }
    async fn set_retention(&self, s: &str, d: Option<u32>) -> Result<()> {
        self.inner.set_retention(s, d).await
    }
    async fn delete(&self, s: &str, day: i64, slots: &[i64], so: &BTreeSet<String>) -> Result<()> {
        self.inner.delete(s, day, slots, so).await
    }
    async fn alarms(&self, s: &str) -> Result<Vec<Current>> {
        self.up()?;
        self.inner.alarms(s).await
    }
    async fn alarm(&self, s: &str, a: &str, b: &str) -> Result<Current> {
        self.up()?;
        self.inner.alarm(s, a, b).await
    }
    async fn write_alarms(&self, l: &[Event]) -> Result<()> {
        self.up()?;
        self.inner.write_alarms(l).await
    }
    async fn delete_alarms(&self, s: &str, l: &[Current]) -> Result<()> {
        self.inner.delete_alarms(s, l).await
    }
    async fn check(&self) -> Result<()> {
        self.up()
    }
}

async fn until(what: &str, f: impl Fn() -> bool) {
    for _ in 0..150 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out: {what}");
}

#[tokio::test]
async fn events_wait_on_disk_while_cassandra_is_down() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    let e = |i: i64| vec![ev("s", json!({"time": T + i, "id": format!("{i}")}), 1)];
    s.down.store(true, SeqCst);
    let saver = Saver::start(s.clone(), dir.path(), 64 << 20).unwrap();
    assert_eq!(saver.save(e(1)).await, Ok(Saved::Waiting));
    assert_eq!(saver.save(e(2)).await, Ok(Saved::Waiting));
    assert_eq!(saver.waiting(), 2);
    s.down.store(false, SeqCst);
    until("the log is emptied", || saver.waiting() == 0).await;
    let p = find(&*s, json!({"filter": {"streams": ["s"], "from": T, "to": T + 9}, "order": "oldest_first"})).await;
    assert_eq!(ids(&p), ["1", "2"]);
    assert_eq!(saver.save(e(3)).await, Ok(Saved::Stored));
}

/// Events that Cassandra confirmed and then lost are written again, whether
/// or not the add-on noticed that Cassandra was away.
#[tokio::test]
async fn confirmed_and_lost_events_come_back() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    let saver = Saver::start_with(s.clone(), dir.path(), 64 << 20, 64 << 20, Duration::from_millis(600)).unwrap();
    let e = |i: i64| vec![ev("s", json!({"time": T + i, "id": format!("{i}"), "source": "P"}), 1)];
    assert_eq!(saver.save(e(1)).await, Ok(Saved::Stored));
    s.forgetful.store(true, SeqCst);
    assert_eq!(saver.save(e(2)).await, Ok(Saved::Stored));
    s.forgetful.store(false, SeqCst);
    assert_eq!(saver.save(e(3)).await, Ok(Saved::Stored));
    assert!(!saver.all_checked());
    until("everything is checked", || saver.all_checked()).await;
    let p = find(&*s, json!({"filter": {"streams": ["s"], "from": T, "to": T + 9}, "order": "oldest_first"})).await;
    assert_eq!(ids(&p), ["1", "2", "3"]);
}

/// An event that never appears (its day was deleted) doesn't stay forever.
#[tokio::test]
async fn gives_up_on_events_that_never_appear() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    s.forgetful.store(true, SeqCst);
    let saver = Saver::start_with(s, dir.path(), 64 << 20, 64 << 20, Duration::from_millis(120)).unwrap();
    assert_eq!(saver.save(vec![ev("s", json!({"time": T, "id": "1"}), 1)]).await, Ok(Saved::Stored));
    until("it gives up", || saver.all_checked()).await;
}

/// A log of more than one read is written again once, not for ever.
#[tokio::test]
async fn a_large_backlog_is_finished() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    s.down.store(true, SeqCst);
    let saver = Saver::start_with(s.clone(), dir.path(), 64 << 20, 64 << 20, Duration::from_millis(600)).unwrap();
    for i in 0..15 {
        let e = |j: i64| ev("s", json!({"time": T + i * 100 + j, "message": "x".repeat(1000)}), 1);
        assert_eq!(saver.save((0..100).map(e).collect()).await, Ok(Saved::Waiting));
    }
    s.down.store(false, SeqCst);
    until("everything is checked", || saver.all_checked()).await;
    assert_eq!(saver.save(vec![ev("s", json!({"time": T}), 1)]).await, Ok(Saved::Stored));
}

/// Events still waiting when the process stops are written by the next one.
#[tokio::test]
async fn waiting_events_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let down = Arc::new(Flaky::default());
    down.down.store(true, SeqCst);
    // A runtime of its own, dropped with everything in it.
    let path = dir.path().to_path_buf();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let saver = Saver::start(down, &path, 64 << 20).unwrap();
            let e = vec![ev("s", json!({"time": T, "id": "1"}), 1)];
            assert_eq!(saver.save(e).await, Ok(Saved::Waiting));
        })
    })
    .join()
    .unwrap();
    let s = Arc::new(Memory::default());
    let saver = Saver::start(s.clone(), dir.path(), 64 << 20).unwrap();
    until("the log is emptied", || saver.waiting() == 0).await;
    let p = find(&*s, json!({"filter": {"streams": ["s"], "from": T, "to": T}})).await;
    assert_eq!(ids(&p), ["1"]);
}

/// A full disk buffer refuses, it never says "saved".
#[tokio::test]
async fn a_full_buffer_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    s.down.store(true, SeqCst);
    let saver = Saver::start(s, dir.path(), 4096).unwrap();
    let e = |i: i64| vec![ev("s", json!({"time": T + i, "message": "x".repeat(1000)}), 1)];
    let mut saved = 0;
    let refused = loop {
        match saver.save(e(saved)).await {
            Ok(_) => saved += 1,
            Err(e) => break e,
        }
        assert!(saved < 100);
    };
    assert!(matches!(refused, Error::Unavailable(_)));
    assert_eq!(saver.waiting(), saved as u64);
}

/// What waits for Cassandra is found like the rest, in the right order and
/// once, also when Cassandra has it already.
#[tokio::test]
async fn waiting_events_are_found() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    let e = |i: i64, src: &str| ev("s", json!({"time": T + i, "id": format!("{i}"), "source": src}), 1);
    let saver = Saver::start(s.clone(), dir.path(), 64 << 20).unwrap();
    assert_eq!(saver.save(vec![e(1, "A"), e(3, "A"), e(5, "B")]).await, Ok(Saved::Stored));
    saver.save(vec![al("s", json!({"alarm": "X", "time": T, "action": "raised"}), 0)]).await.unwrap();
    s.down.store(true, SeqCst);
    let mut late = vec![e(2, "A"), e(3, "A"), e(4, "B"), ev("t", json!({"time": T, "id": "t"}), 1)];
    late.push(al("s", json!({"alarm": "X", "time": T + 9, "action": "acknowledged", "user": "asha"}), 9));
    assert_eq!(saver.save(late).await, Ok(Saved::Waiting));

    // Cassandra answers again, but the add-on has not caught up: only reads.
    let calm = Arc::new(Memory::default());
    calm.write(vec![e(1, "A"), e(3, "A"), e(5, "B")]).await.unwrap();
    calm.write(vec![al("s", json!({"alarm": "X", "time": T, "action": "raised"}), 0)]).await.unwrap();
    let view = saver.view_of(calm);
    let filter = json!({"streams": ["s"], "from": T, "to": T + 8, "types": [""]});
    for (order, want) in [("oldest_first", ["1", "2", "3", "4", "5"]), ("newest_first", ["5", "4", "3", "2", "1"])] {
        let mut got = vec![];
        let mut after = Value::Null;
        // Two at a time, so that pages end inside both.
        loop {
            let p = find(&view, json!({"filter": filter, "order": order, "limit": 2, "after": after})).await;
            got.extend(p.events.iter().filter(|e| e.body.alarm.is_none()).map(|e| e.id.clone()));
            match p.next {
                Some(n) => after = n.into(),
                None => break,
            }
        }
        assert_eq!(got, want);
    }
    let p = find(&view, json!({"filter": {"streams": ["s"], "from": T, "to": T + 8, "sources": ["A"]}})).await;
    assert_eq!(ids(&p), ["3", "2", "1"]);
    assert_eq!(tally(&view, json!({"filter": {"streams": ["t"], "from": T, "to": T}})).await.total, 1);
    assert_eq!(view.streams().await.unwrap().len(), 2);
    let a = open(&view, "s", json!({})).await;
    assert_eq!((a.len(), &a[0]["active"], &a[0]["acknowledged_by"]), (1, &json!(true), &json!("asha")));
    assert_eq!(story(&view, "s", "X").await.steps.len(), 2);

    // Without Cassandra: what waits.
    let alone = saver.waiting_only();
    let p = find(&alone, json!({"filter": filter})).await;
    assert_eq!(ids(&p), ["4", "3", "2"]);

    s.down.store(false, SeqCst);
    until("the log is emptied", || saver.waiting() == 0).await;
    assert!(saver.waiting_only().streams().await.unwrap().is_empty(), "nothing is held twice");
    let p = find(&saver.view(), json!({"filter": filter, "order": "oldest_first"})).await;
    assert_eq!(p.events.iter().filter(|e| e.body.alarm.is_none()).count(), 5);
}

/// Searches keep to their memory and say what they leave out.
#[tokio::test]
async fn too_many_waiting_events_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Flaky::default());
    s.down.store(true, SeqCst);
    let saver = Saver::start_with(s.clone(), dir.path(), 64 << 20, 10_000, Duration::from_millis(600)).unwrap();
    for i in 0..20 {
        let e = ev("s", json!({"time": T + i, "id": format!("{i:02}"), "message": "x".repeat(400)}), 1);
        assert_eq!(saver.save(vec![e]).await, Ok(Saved::Waiting));
    }
    let q = json!({"filter": {"streams": ["s"], "from": T, "to": T + 99}});
    let p = find(&saver.waiting_only(), q.clone()).await;
    assert!(!p.events.is_empty() && p.events[0].id == "19", "the newest stay");
    assert_eq!(p.events.len() as u64 + saver.left_out(), 20);
    s.down.store(false, SeqCst);
    until("the log is emptied", || saver.waiting() == 0).await;
    assert_eq!(saver.left_out(), 0);
    assert_eq!(find(&saver.view(), q).await.events.len(), 20);
}
