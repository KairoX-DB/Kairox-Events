//! Alarms: what a sender pushes, and what follows from it.
//!
//! Each step of an alarm (raised, acknowledged, cleared, ...) is saved as an
//! event, so searching, retention and the log on disk are those of events.
//! Beside it, one row per alarm holds its present state. Every field of that
//! row has a time of its own and the newest wins, so steps may arrive late,
//! twice or in any order and still give the same row.
//!
//! Nothing here raises, acknowledges or closes an alarm by itself.

use crate::event::{Body, Event, MAX_FIELD, NewEvent, Time, field, hash, time_text};
use crate::store::{DAY, Result, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// The category of every alarm step, as an event.
pub const CATEGORY: &str = "alarm";

/// The parts of an alarm's state that are true, false or unknown (`null`).
pub const FLAGS: [&str; 8] =
    ["active", "acknowledged", "confirmed", "shelved", "suppressed", "out_of_service", "enabled", "open"];
/// Every field of the present state, in the order the store keeps them.
pub const FIELDS: [&str; 23] = [
    "active",
    "acknowledged",
    "confirmed",
    "shelved",
    "suppressed",
    "out_of_service",
    "enabled",
    "open",
    "lost",
    "active_since",
    "acknowledged_at",
    "acknowledged_by",
    "action",
    "name",
    "source",
    "type",
    "severity",
    "message",
    "value",
    "limit",
    "unit",
    "comment",
    "attributes",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Raised,
    Acknowledged,
    Confirmed,
    Cleared,
    Shelved,
    Unshelved,
    Suppressed,
    Unsuppressed,
    OutOfService,
    InService,
    Enabled,
    Disabled,
    /// Another severity, message or value; the state stays.
    Changed,
    Commented,
    /// The sender no longer sees the alarm: it ended, nobody knows when.
    Lost,
}

/// What an alarm step has beyond an event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    pub alarm: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub branch: String,
    /// The sender's id of the step.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<Action>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub unit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub comment: String,
    /// The state this step sets, from its action and its state together.
    /// What it does not say is not here.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub state: Map<String, Value>,
}

impl Step {
    /// Check a step that comes from a file.
    pub(crate) fn check(&self) -> std::result::Result<(), String> {
        let texts = [&self.alarm, &self.branch, &self.id, &self.name, &self.unit];
        texts.iter().try_for_each(|t| field("alarm", Some(t.to_string())).map(drop))?;
        if self.alarm.is_empty() {
            return Err("alarm is empty".into());
        }
        let wrong = |(k, v): &(&String, &Value)| match k.as_str() {
            k if FLAGS.contains(&k) || k == "lost" => !(v.is_boolean() || v.is_null()),
            "active_since" | "acknowledged_at" => !(v.is_i64() || v.is_null()),
            "acknowledged_by" => !(v.is_string() || v.is_null()),
            _ => true,
        };
        match self.state.iter().find(wrong) {
            Some((k, v)) => Err(format!("the alarm's state can't hold {k} = {v}")),
            None => Ok(()),
        }
    }
}

/// An alarm step in a request.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewAlarm {
    stream: Option<String>,
    alarm: String,
    branch: Option<String>,
    time: Time,
    id: Option<String>,
    action: Option<Action>,
    state: Option<Map<String, Value>>,
    needs_ack: Option<bool>,
    name: Option<String>,
    source: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    severity: Option<u16>,
    message: Option<String>,
    value: Option<Value>,
    limit: Option<Value>,
    unit: Option<String>,
    user: Option<String>,
    station: Option<String>,
    comment: Option<String>,
    attributes: Option<BTreeMap<String, Value>>,
}

impl NewAlarm {
    pub fn check(self, stream: Option<&str>, received: i64) -> std::result::Result<Event, String> {
        let time = self.time.micros()?;
        if time > received + DAY {
            // It would win over every real change until then.
            return Err(format!("time {} is more than a day in the future", time_text(time)));
        }
        let state = state(self.action, self.state, self.needs_ack, time, self.user.as_deref())?;
        if matches!(self.limit, Some(Value::Array(_) | Value::Object(_))) {
            return Err("limit must be a number, a text or true/false".into());
        }
        let step = Step {
            alarm: field("alarm", Some(self.alarm))?,
            branch: field("branch", self.branch)?,
            id: field("id", self.id)?,
            action: self.action,
            name: field("name", self.name)?,
            limit: self.limit,
            unit: field("unit", self.unit)?,
            comment: self.comment.unwrap_or_default(),
            state,
        };
        if step.alarm.is_empty() {
            return Err("alarm is empty".into());
        }
        let event = NewEvent {
            stream: self.stream,
            time: self.time,
            // Set below.
            id: Some("alarm".into()),
            category: Some(CATEGORY.into()),
            kind: self.kind,
            source: self.source,
            severity: self.severity,
            message: self.message,
            value: self.value,
            user: self.user,
            station: self.station,
            attributes: self.attributes,
        };
        let mut e = event.check(stream, 0)?;
        e.body.alarm = Some(step);
        // Senders share ids between alarms, and repeat one with other
        // content. Both are steps of their own.
        e.id = format!("alarm:{}", hash(&e.body));
        e.body.received = received;
        e.check_size()?;
        Ok(e)
    }
}

/// What the action and the state say together. The state wins.
fn state(
    action: Option<Action>,
    given: Option<Map<String, Value>>,
    needs_ack: Option<bool>,
    time: i64,
    user: Option<&str>,
) -> std::result::Result<Map<String, Value>, String> {
    if action.is_none() && given.as_ref().is_none_or(Map::is_empty) {
        return Err("say what happened with action, state or both".into());
    }
    if needs_ack.is_some() && action != Some(Action::Raised) {
        return Err("needs_ack belongs to the action raised".into());
    }
    let mut s = Map::new();
    let mut set = |l: &[(&str, Value)]| s.extend(l.iter().map(|(k, v)| (k.to_string(), v.clone())));
    match action {
        Some(Action::Raised) => {
            let ack = if needs_ack == Some(false) { Value::Null } else { false.into() };
            set(&[
                ("active", true.into()),
                ("acknowledged", ack),
                ("confirmed", Value::Null),
                ("open", Value::Null),
                ("active_since", time.into()),
            ]);
        }
        Some(Action::Acknowledged) => set(&[
            ("acknowledged", true.into()),
            ("acknowledged_at", time.into()),
            ("acknowledged_by", user.unwrap_or_default().into()),
        ]),
        Some(Action::Confirmed) => set(&[("confirmed", true.into())]),
        Some(Action::Cleared) => set(&[("active", false.into())]),
        Some(Action::Shelved) => set(&[("shelved", true.into())]),
        Some(Action::Unshelved) => set(&[("shelved", false.into())]),
        Some(Action::Suppressed) => set(&[("suppressed", true.into())]),
        Some(Action::Unsuppressed) => set(&[("suppressed", false.into())]),
        Some(Action::OutOfService) => set(&[("out_of_service", true.into())]),
        Some(Action::InService) => set(&[("out_of_service", false.into())]),
        Some(Action::Enabled) => set(&[("enabled", true.into())]),
        Some(Action::Disabled) => set(&[("enabled", false.into())]),
        Some(Action::Lost) => set(&[("lost", true.into())]),
        Some(Action::Changed | Action::Commented) | None => {}
    }
    for (k, v) in given.unwrap_or_default() {
        let v = match (k.as_str(), v) {
            ("active_since", Value::Null) => Value::Null,
            ("active_since", v) => {
                serde_json::from_value::<Time>(v).map_err(|_| "state.active_since must be a time")?.micros()?.into()
            }
            (k, v @ (Value::Bool(_) | Value::Null)) if FLAGS.contains(&k) => v,
            (k, _) if FLAGS.contains(&k) => return Err(format!("state.{k} must be true, false or null")),
            _ => return Err(format!("unknown field 'state.{k}'; known are {} and active_since", FLAGS.join(", "))),
        };
        s.insert(k, v);
    }
    // Whoever reports on the alarm sees it.
    if s.contains_key("active") && action != Some(Action::Lost) {
        s.insert("lost".into(), false.into());
    }
    // What a new state makes untrue.
    if s.get("active") == Some(&Value::Bool(false)) {
        s.insert("active_since".into(), Value::Null);
    }
    if s.get("acknowledged").is_some_and(|a| a != &Value::Bool(true)) {
        s.insert("acknowledged_at".into(), Value::Null);
        s.insert("acknowledged_by".into(), Value::Null);
    }
    Ok(s)
}

/// One field of the present state.
#[derive(Debug, Clone, PartialEq)]
pub struct Cell {
    pub time: i64,
    pub received: i64,
    pub value: Value,
}

impl Cell {
    /// The stored text. Of two with the same time Cassandra keeps the
    /// greater text, which is the one received later.
    pub fn text(&self) -> String {
        format!("{:016x}{:016x}{}", self.received, self.time, self.value)
    }

    pub fn parse(s: &str) -> Option<Cell> {
        let hex = |r| i64::from_str_radix(s.get(r)?, 16).ok();
        Some(Cell { received: hex(0..16)?, time: hex(16..32)?, value: serde_json::from_str(s.get(32..)?).ok()? })
    }

    pub fn newer(&self, than: &Cell) -> bool {
        (self.time, self.text()) > (than.time, than.text())
    }
}

/// The present state of one alarm.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Current {
    pub alarm: String,
    pub branch: String,
    pub cells: BTreeMap<&'static str, Cell>,
}

/// The fields an alarm step sets.
pub fn cells(e: &Event) -> Vec<(&'static str, Cell)> {
    let (b, Some(a)) = (&e.body, &e.body.alarm) else { return vec![] };
    let text = |s: &String| (!s.is_empty()).then(|| Value::from(s.as_str()));
    let value = |name: &str| match name {
        "action" => a.action.map(|a| json!(a)),
        "name" => text(&a.name),
        "source" => text(&b.source),
        "type" => text(&b.kind),
        "severity" => b.severity.map(Value::from),
        "message" => text(&b.message),
        "value" => b.value.clone(),
        "limit" => a.limit.clone(),
        "unit" => text(&a.unit),
        "comment" => text(&a.comment),
        "attributes" => (!b.attributes.is_empty()).then(|| json!(b.attributes)),
        state => a.state.get(state).cloned(),
    };
    let cell = |v| Cell { time: e.time, received: b.received, value: v };
    FIELDS.iter().filter_map(|f| Some((*f, cell(value(f)?)))).collect()
}

impl Current {
    pub fn apply(&mut self, e: &Event) {
        for (f, c) in cells(e) {
            if self.cells.get(f).is_none_or(|old| c.newer(old)) {
                self.cells.insert(f, c);
            }
        }
    }

    /// Does the state hold this step, or something newer in its place?
    pub fn holds(&self, e: &Event) -> bool {
        cells(e).iter().all(|(f, c)| self.cells.get(f).is_some_and(|have| !c.newer(have)))
    }

    pub fn get(&self, f: &str) -> &Value {
        self.cells.get(f).map_or(&Value::Null, |c| &c.value)
    }

    fn is(&self, f: &str) -> bool {
        self.get(f) == &Value::Bool(true)
    }

    /// When anything last changed.
    pub fn changed(&self) -> i64 {
        self.cells.values().map(|c| c.time).max().unwrap_or_default()
    }

    /// Does it still need somebody's attention?
    pub fn open(&self) -> bool {
        if self.is("lost") {
            return false;
        }
        match self.get("open") {
            Value::Bool(b) => *b,
            _ if self.get("enabled") == &Value::Bool(false) => false,
            _ => self.is("active") || self.get("acknowledged") == &Value::Bool(false),
        }
    }

    pub fn json(&self, stream: &str) -> Value {
        let mut o = Map::new();
        o.insert("stream".into(), stream.into());
        o.insert("alarm".into(), self.alarm.as_str().into());
        o.insert("branch".into(), self.branch.as_str().into());
        for f in FIELDS.iter().filter(|f| !matches!(**f, "open" | "lost")) {
            let v = match self.get(f) {
                Value::Number(t) if matches!(*f, "active_since" | "acknowledged_at") => {
                    t.as_i64().map(time_text).unwrap_or_default().into()
                }
                v => v.clone(),
            };
            o.insert(f.to_string(), v);
        }
        o.insert("open".into(), self.open().into());
        o.insert("changed".into(), time_text(self.changed()).into());
        Value::Object(o)
    }
}

/// An alarm step as the API returns it.
pub fn step_json(e: &Event) -> Value {
    let mut v = e.json();
    let Some(a) = &e.body.alarm else { return v };
    if let (Some(o), Ok(Value::Object(step))) = (v.as_object_mut(), serde_json::to_value(a)) {
        o.remove("category");
        o.insert("id".into(), Value::Null);
        o.extend(step);
        if let Some(Value::Object(s)) = o.get_mut("state") {
            s.retain(|k, _| FLAGS.contains(&k.as_str()) || k == "active_since");
            if let Some(t) = s.get("active_since").and_then(Value::as_i64) {
                s.insert("active_since".into(), time_text(t).into());
            }
        }
    }
    v
}

/// One time an alarm was active, from its steps.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Occurrence {
    pub branch: String,
    /// `None`: it was active before the steps we have.
    pub raised: Option<i64>,
    pub acknowledged: Option<i64>,
    pub acknowledged_by: String,
    /// When it cleared, or when the sender lost sight of it.
    pub ended: Option<i64>,
    pub lost: bool,
}

impl Occurrence {
    pub fn json(&self) -> Value {
        let time = |t: Option<i64>| t.map(time_text);
        let secs = |a: Option<i64>, b: Option<i64>| Some((b? - a?) as f64 / 1e6);
        let cleared = if self.lost { None } else { self.ended };
        json!({
            "branch": self.branch,
            "raised": time(self.raised),
            "acknowledged": time(self.acknowledged),
            "acknowledged_by": self.acknowledged_by,
            "cleared": time(cleared),
            "lost": time(self.ended.filter(|_| self.lost)),
            "seconds_to_acknowledge": secs(self.raised, self.acknowledged),
            "seconds_active": secs(self.raised, cleared),
        })
    }
}

/// Put the steps of one alarm together, oldest first.
pub fn occurrences(steps: &[Event]) -> Vec<Occurrence> {
    let mut steps: Vec<(&Event, &Step)> = steps.iter().filter_map(|e| Some((e, e.body.alarm.as_ref()?))).collect();
    steps.sort_by_key(|(e, _)| (e.time, e.body.received));
    let mut all: Vec<Occurrence> = vec![];
    // The newest occurrence of each branch.
    let mut last: BTreeMap<&str, usize> = BTreeMap::new();
    let mut seen: BTreeMap<&str, bool> = BTreeMap::new();
    for (e, a) in steps {
        let flag = |f: &str| a.state.get(f).and_then(Value::as_bool);
        let since = a.state.get("active_since").and_then(Value::as_i64);
        let known = seen.insert(&a.branch, true).is_some();
        let active = last.get(a.branch.as_str()).is_some_and(|i| all[*i].ended.is_none());
        if flag("active") == Some(true) && !active {
            // The first report of an alarm that may have been active before.
            let raised = since.or((known || a.action == Some(Action::Raised)).then_some(e.time));
            last.insert(&a.branch, all.len());
            all.push(Occurrence { branch: a.branch.clone(), raised, ..Default::default() });
        } else if !last.contains_key(a.branch.as_str()) && (flag("active").is_some() || flag("acknowledged").is_some())
        {
            last.insert(&a.branch, all.len());
            all.push(Occurrence { branch: a.branch.clone(), ..Default::default() });
        }
        let Some(o) = last.get(a.branch.as_str()).map(|i| &mut all[*i]) else { continue };
        if flag("acknowledged") == Some(true) && o.acknowledged.is_none() {
            o.acknowledged = Some(e.time);
            o.acknowledged_by = e.body.user.clone();
        }
        let lost = flag("lost") == Some(true);
        if (flag("active") == Some(false) || lost) && o.ended.is_none() {
            o.ended = Some(e.time);
            o.lost = lost;
        }
    }
    all
}

/// Forget the alarms that are closed and changed last before `day`.
pub async fn forget_closed(store: &dyn Store, stream: &str, day: i64) -> Result<()> {
    let old = |a: &Current| !a.open() && a.changed() < day * DAY;
    let old: Vec<Current> = store.alarms(stream).await?.into_iter().filter(old).collect();
    if old.is_empty() { Ok(()) } else { store.delete_alarms(stream, &old).await }
}

/// The name under which an alarm's steps are kept beside those of sources.
/// A source can't hold a control character, so they never meet.
pub fn partition(alarm: &str) -> String {
    format!("\u{1}{alarm}")
}

/// As [`partition`], of an event that is an alarm step.
pub fn partition_of(b: &Body) -> Option<String> {
    b.alarm.as_ref().map(|a| partition(&a.alarm))
}

const _: () = assert!(MAX_FIELD < 1024);

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const T: i64 = 1_798_502_400_000_000;

    fn step(v: Value, received: i64) -> std::result::Result<Event, String> {
        let mut o = json!({"alarm": "A", "time": T});
        o.as_object_mut().unwrap().extend(v.as_object().unwrap().clone());
        serde_json::from_value::<NewAlarm>(o).map_err(|e| e.to_string())?.check(Some("s"), T + received)
    }

    fn now(steps: &[Value]) -> Current {
        let mut c = Current::default();
        for (i, s) in steps.iter().enumerate() {
            c.apply(&step(s.clone(), i as i64).unwrap());
        }
        c
    }

    #[test]
    fn open_until_cleared_and_acknowledged() {
        let (raised, ack) =
            (json!({"action": "raised"}), json!({"action": "acknowledged", "time": T + 1, "user": "asha"}));
        let cleared = json!({"action": "cleared", "time": T + 2});
        assert!(now(std::slice::from_ref(&raised)).open());
        assert!(now(&[raised.clone(), ack.clone()]).open(), "still active");
        assert!(now(&[raised.clone(), cleared.clone()]).open(), "nobody acknowledged it");
        let c = now(&[raised, ack, cleared]);
        assert!(!c.open());
        assert_eq!(c.json("s")["acknowledged_by"], "asha");
        assert!(
            !now(&[json!({"action": "raised", "needs_ack": false}), json!({"action": "cleared", "time": T + 1})])
                .open()
        );
    }

    #[test]
    fn the_sender_decides_when_it_says_so() {
        assert!(!now(&[json!({"state": {"active": false, "acknowledged": false, "open": false}})]).open());
        assert!(now(&[json!({"state": {"active": false, "acknowledged": true, "open": true}})]).open());
        let c = now(&[json!({"action": "cleared", "state": {"active": true}})]);
        assert!(c.is("active"), "the state wins over the action");
        assert!(!now(&[json!({"action": "raised"}), json!({"action": "disabled", "time": T + 1})]).open());
    }

    #[test]
    fn lost_closes_and_a_new_report_opens() {
        let l = [
            json!({"action": "raised"}),
            json!({"action": "lost", "time": T + 1}),
            json!({"state": {"active": true}, "time": T + 2}),
        ];
        assert!(!now(&l[..2]).open());
        assert!(now(&l).open());
    }

    #[test]
    fn at_the_same_time_the_last_received_wins() {
        let (on, off) = (json!({"state": {"active": true}}), json!({"state": {"active": false}}));
        assert!(!now(&[on.clone(), off.clone()]).open());
        assert!(now(&[off, on]).open());
    }

    #[test]
    fn refuses_what_it_can_not_mean() {
        for wrong in [
            json!({}),
            json!({"state": {}}),
            json!({"action": "exploded"}),
            json!({"state": {"actve": true}}),
            json!({"state": {"active": "yes"}}),
            json!({"action": "cleared", "needs_ack": false}),
            json!({"action": "raised", "alarm": ""}),
            json!({"action": "raised", "colour": "red"}),
            json!({"action": "raised", "time": T + 2 * DAY}),
            json!({"action": "raised", "limit": [1]}),
        ] {
            assert!(step(wrong.clone(), 0).is_err(), "{wrong}");
        }
    }

    #[test]
    fn what_makes_a_step_the_same() {
        let id = |v: Value, r| step(v, r).unwrap().id;
        let a = json!({"id": "1", "action": "raised"});
        assert_eq!(id(a.clone(), 0), id(a.clone(), 5), "sent again");
        assert_ne!(id(a.clone(), 0), id(json!({"id": "1", "action": "raised", "alarm": "B"}), 0));
        assert_ne!(id(a.clone(), 0), id(json!({"id": "1", "action": "raised", "branch": "b"}), 0));
        assert_ne!(id(a, 0), id(json!({"id": "1", "action": "raised", "severity": 5}), 0));
    }

    #[test]
    fn a_stored_cell_reads_back() {
        let c = Cell { time: T, received: T + 9, value: json!({"a": "é|"}) };
        assert_eq!(Cell::parse(&c.text()), Some(c));
        assert_eq!(Cell::parse("é"), None);
    }

    #[test]
    fn how_long_and_who() {
        let s = 1_000_000;
        let steps: Vec<Event> = [
            json!({"action": "acknowledged", "time": T + s, "user": "ravi"}),
            json!({"action": "cleared", "time": T + 2 * s}),
            json!({"action": "raised", "time": T + 10 * s}),
            json!({"action": "changed", "severity": 9, "time": T + 11 * s}),
            json!({"action": "acknowledged", "time": T + 13 * s, "user": "asha"}),
            json!({"action": "cleared", "time": T + 20 * s}),
            json!({"action": "raised", "time": T + 30 * s}),
            json!({"action": "lost", "time": T + 40 * s}),
        ]
        .into_iter()
        .map(|v| step(v, 0).unwrap())
        .collect();
        let o: Vec<Value> = occurrences(&steps).iter().map(Occurrence::json).collect();
        assert_eq!(o.len(), 3);
        assert_eq!(
            (&o[0]["raised"], &o[0]["seconds_active"], &o[0]["acknowledged_by"]),
            (&Value::Null, &Value::Null, &json!("ravi"))
        );
        assert_eq!((&o[1]["seconds_to_acknowledge"], &o[1]["seconds_active"]), (&json!(3.0), &json!(10.0)));
        assert_eq!((&o[2]["cleared"], &o[2]["seconds_active"]), (&Value::Null, &Value::Null));
        assert!(o[2]["lost"].is_string());
    }

    proptest! {
        /// Any order, with repeats, gives the same state.
        #[test]
        fn order_does_not_matter(
            steps in proptest::collection::vec((0..6i64, 0..7usize), 1..12),
            seed in proptest::collection::vec(any::<prop::sample::Index>(), 20),
        ) {
            let kinds = [
                json!({"action": "raised", "severity": 7}), json!({"action": "acknowledged", "user": "u"}),
                json!({"action": "cleared"}), json!({"action": "lost"}), json!({"state": {"active": true, "open": true}}),
                json!({"state": {"active": false, "acknowledged": null}}), json!({"action": "shelved", "comment": "c"}),
            ];
            let events: Vec<Event> = steps.iter().enumerate().map(|(i, (t, k))| {
                let mut v = kinds[*k].clone();
                v["time"] = (T + t).into();
                step(v, i as i64).unwrap()
            }).collect();
            let mut right = Current::default();
            events.iter().for_each(|e| right.apply(e));
            let mut other = Current::default();
            seed.iter().for_each(|i| other.apply(i.get(&events)));
            events.iter().rev().for_each(|e| other.apply(e));
            prop_assert_eq!(&right, &other);
            prop_assert!(events.iter().all(|e| right.holds(e)));
        }
    }
}
