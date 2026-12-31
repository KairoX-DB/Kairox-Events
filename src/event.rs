//! One event as senders push it, as it is stored and as it is returned.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// 1980-01-01: anything older is a time sent in the wrong unit.
const MIN_TIME: i64 = 315_532_800_000_000;
/// 2200-01-01.
const MAX_TIME: i64 = 7_258_118_400_000_000;
/// Longest short field (id, source, category, ...), in bytes.
pub(crate) const MAX_FIELD: usize = 512;
const MAX_MESSAGE: usize = 32 * 1024;
const MAX_ATTRIBUTES: usize = 100;
/// Longest stored form of one event, in bytes.
const MAX_EVENT: usize = 64 * 1024;

/// What an event says, apart from where it belongs (stream, time, id).
/// Stored as one JSON text, so an event is always whole.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Body {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub category: String,
    #[serde(default, rename = "type", skip_serializing_if = "String::is_empty")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<u16>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub user: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub station: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, Value>,
    /// Set when the event is a step of an alarm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm: Option<crate::alarm::Step>,
    /// When KairoX received it, microseconds since 1970.
    #[serde(default)]
    pub received: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub stream: String,
    /// The source's own time, microseconds since 1970.
    pub time: i64,
    pub id: String,
    pub body: Body,
}

/// An event in a request. Unknown fields are refused rather than dropped.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewEvent {
    pub stream: Option<String>,
    pub time: Time,
    pub id: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default, rename = "type")]
    pub kind: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub severity: Option<u16>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub value: Option<Value>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub station: Option<String>,
    #[serde(default)]
    pub attributes: Option<BTreeMap<String, Value>>,
}

/// Microseconds since 1970, or an ISO 8601 text with a time zone.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Time {
    Micros(i64),
    Text(String),
}

impl Time {
    pub fn micros(&self) -> Result<i64, String> {
        let t = match self {
            Time::Micros(t) => *t,
            Time::Text(s) => s
                .parse::<jiff::Timestamp>()
                .map_err(|_| format!("time '{s}' must look like 2026-12-29T08:30:00.125Z, with a time zone"))?
                .as_microsecond(),
        };
        if !(MIN_TIME..MAX_TIME).contains(&t) {
            return Err(format!("time {t} is outside 1980 to 2200; a number means microseconds since 1970"));
        }
        Ok(t)
    }
}

pub fn time_text(micros: i64) -> String {
    jiff::Timestamp::from_microsecond(micros).map(|t| format!("{t:.6}")).unwrap_or_default()
}

pub fn now_micros() -> i64 {
    jiff::Timestamp::now().as_microsecond()
}

/// 1 to 100 letters, digits, `_`, `-` and `.`.
pub fn check_stream(s: &str) -> Result<(), String> {
    let ok = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.');
    if s.is_empty() || s.len() > 100 || !s.chars().all(ok) {
        return Err(format!("stream '{s}' must be 1 to 100 letters, digits, '_', '-' or '.'"));
    }
    Ok(())
}

pub(crate) fn field(name: &str, v: Option<String>) -> Result<String, String> {
    let v = v.unwrap_or_default();
    if v.len() > MAX_FIELD || v.chars().any(char::is_control) {
        return Err(format!("{name} must be at most {MAX_FIELD} bytes without control characters"));
    }
    Ok(v)
}

impl NewEvent {
    /// Check the event. `stream`: the request's, used when it names none.
    pub fn check(self, stream: Option<&str>, received: i64) -> Result<Event, String> {
        let stream = self.stream.or_else(|| stream.map(str::to_string)).ok_or("stream is missing")?;
        check_stream(&stream)?;
        let time = self.time.micros()?;
        if let Some(s) = self.severity
            && !(1..=1000).contains(&s)
        {
            return Err(format!("severity {s} must be 1 to 1000"));
        }
        if matches!(self.value, Some(Value::Array(_) | Value::Object(_))) {
            return Err("value must be a number, a text or true/false".into());
        }
        let message = self.message.unwrap_or_default();
        if message.len() > MAX_MESSAGE {
            return Err(format!("message must be at most {MAX_MESSAGE} bytes"));
        }
        let attributes = self.attributes.unwrap_or_default();
        if attributes.len() > MAX_ATTRIBUTES {
            return Err(format!("at most {MAX_ATTRIBUTES} attributes"));
        }
        if let Some(k) = attributes.keys().find(|k| k.is_empty() || k.len() > MAX_FIELD) {
            return Err(format!("attribute name '{k}' must be 1 to {MAX_FIELD} bytes"));
        }
        let mut body = Body {
            category: field("category", self.category)?,
            kind: field("type", self.kind)?,
            source: field("source", self.source)?,
            severity: self.severity,
            message,
            value: self.value,
            user: field("user", self.user)?,
            station: field("station", self.station)?,
            attributes,
            alarm: None,
            received: 0,
        };
        let id = match field("id", self.id)? {
            // Named by its content, so sending it again still stores it once.
            id if id.is_empty() => format!("auto:{}", hash(&body)),
            id => id,
        };
        body.received = received;
        let e = Event { stream, time, id, body };
        e.check_size()?;
        Ok(e)
    }
}

/// Names a content that was not received yet (`received` is 0).
pub(crate) fn hash(body: &Body) -> String {
    let hash = Sha256::digest(serde_json::to_vec(body).unwrap_or_default());
    hash.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

impl Event {
    pub(crate) fn check_size(&self) -> Result<(), String> {
        if self.data().len() > MAX_EVENT {
            return Err(format!("an event must be at most {MAX_EVENT} bytes"));
        }
        Ok(())
    }

    /// The stored text.
    pub fn data(&self) -> String {
        serde_json::to_string(&self.body).unwrap_or_default()
    }

    /// The event as the API returns it.
    pub fn json(&self) -> Value {
        let mut v = serde_json::to_value(&self.body).unwrap_or_default();
        if let Some(o) = v.as_object_mut() {
            o.insert("stream".into(), self.stream.clone().into());
            o.insert("time".into(), time_text(self.time).into());
            o.insert("time_us".into(), self.time.into());
            o.insert("id".into(), self.id.clone().into());
            o.insert("received".into(), time_text(self.body.received).into());
        }
        v
    }
}

/// A row of an export file. Reading one back gives the same event, so
/// importing a file twice, or where it came from, changes nothing.
pub fn to_row(e: &Event) -> Value {
    let mut v = serde_json::to_value(&e.body).unwrap_or_default();
    if let Some(o) = v.as_object_mut() {
        o.insert("stream".into(), e.stream.clone().into());
        o.insert("time".into(), time_text(e.time).into());
        o.insert("id".into(), e.id.clone().into());
        o.insert("received".into(), time_text(e.body.received).into());
    }
    v
}

/// A row written by [`to_row`], or an event or alarm step as senders push
/// it. `now`: when it was received, unless the row says.
pub fn from_row(v: Value, now: i64) -> Result<Event, String> {
    let Value::Object(mut o) = v else { return Err("not an event".into()) };
    let text = |e: serde_json::Error| e.to_string();
    if o.get("alarm").is_some_and(Value::is_string) {
        return serde_json::from_value::<crate::alarm::NewAlarm>(Value::Object(o)).map_err(text)?.check(None, now);
    }
    let received = match o.remove("received") {
        Some(t) => serde_json::from_value::<Time>(t).map_err(|_| "received must be a time")?.micros()?.min(now),
        None => now,
    };
    let step = o.remove("alarm").map(serde_json::from_value::<crate::alarm::Step>).transpose().map_err(text)?;
    if step.is_some() && !o.contains_key("id") {
        return Err("id is missing".into());
    }
    let mut e = serde_json::from_value::<NewEvent>(Value::Object(o)).map_err(text)?.check(None, received)?;
    if let Some(s) = &step {
        s.check()?;
    }
    e.body.alarm = step;
    e.check_size()?;
    Ok(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn check(v: Value) -> Result<Event, String> {
        serde_json::from_value::<NewEvent>(v).map_err(|e| e.to_string())?.check(Some("s"), 1)
    }

    #[test]
    fn times() {
        let t = |v: Value| check(json!({"time": v})).map(|e| e.time);
        assert_eq!(t(json!("2026-12-29T08:30:00.125001Z")), Ok(1_798_533_000_125_001));
        assert_eq!(t(json!("2026-12-29T14:00:00.125001+05:30")), Ok(1_798_533_000_125_001));
        assert_eq!(t(json!(1_798_533_000_125_001i64)), Ok(1_798_533_000_125_001));
        assert!(t(json!("2026-12-29T08:30:00")).is_err(), "no time zone");
        assert!(t(json!(1_798_533_000_125i64)).unwrap_err().contains("microseconds"));
        assert_eq!(time_text(1_798_533_000_125_001), "2026-12-29T08:30:00.125001Z");
        assert_eq!(time_text(1_798_533_000_000_000), "2026-12-29T08:30:00.000000Z");
    }

    #[test]
    fn refuses_what_it_would_lose() {
        let t = "2026-12-29T08:30:00Z";
        assert!(check(json!({"time": t, "severty": 3})).is_err());
        assert!(check(json!({"time": t, "severity": 0})).is_err());
        assert!(check(json!({"time": t, "severity": 1001})).is_err());
        assert!(check(json!({"time": t, "value": [1]})).is_err());
        assert!(check(json!({"time": t, "stream": "a b"})).is_err());
        assert!(check(json!({"time": t, "message": "x".repeat(MAX_MESSAGE + 1)})).is_err());
        assert!(check(json!({"time": t, "attributes": {"a": "x".repeat(MAX_EVENT)}})).is_err());
    }

    #[test]
    fn missing_id_comes_from_the_content() {
        let e = |m: &str| check(json!({"time": "2026-12-29T08:30:00Z", "source": "P1", "message": m})).unwrap();
        assert_eq!(e("on").id, e("on").id);
        assert_ne!(e("on").id, e("off").id);
    }

    #[test]
    fn a_row_reads_back() {
        let t = "2026-12-29T08:30:00.125001Z";
        let now = 1_798_533_000_125_009;
        let alarm = json!({"stream": "s", "alarm": "A", "time": t, "action": "raised", "severity": 9, "limit": 4.5,
            "source": "P1", "comment": "c", "attributes": {"a": [1]}});
        let step = from_row(alarm, now).unwrap();
        for e in [step, check(json!({"time": t, "message": "é", "value": 1.5})).unwrap()] {
            let e = Event { body: Body { received: now, ..e.body }, ..e };
            assert_eq!(from_row(to_row(&e), now + 5).unwrap(), e);
        }
        let row = |alarm: Value| from_row(json!({"stream": "s", "time": t, "id": "x", "alarm": alarm}), now);
        assert!(row(json!({"alarm": "A", "state": {"active": true}})).is_ok());
        assert!(row(json!({"alarm": "A", "state": {"active": "yes"}})).is_err());
        assert!(row(json!({"alarm": "", "state": {}})).is_err());
        assert!(from_row(json!({"name": "m", "datapoints": []}), now).is_err());
    }

    #[test]
    fn stored_text_reads_back() {
        let e = check(json!({"time": "2026-12-29T08:30:00Z", "type": "T", "value": 1.5, "attributes": {"limit": 400}}))
            .unwrap();
        assert_eq!(serde_json::from_str::<Body>(&e.data()).unwrap(), e.body);
        assert_eq!(e.json()["attributes"]["limit"], 400);
    }
}
