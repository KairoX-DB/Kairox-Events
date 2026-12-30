//! Events in KairoX's Cassandra keyspace.
//!
//! The tables sit beside KairoX's own, so its number of copies and its
//! database snapshots cover them too.
//!
//! An event is stored under a write time that falls as the clock rises, so
//! the first version of an event wins and a later one with the same stream,
//! time and id changes nothing. These write times are far below normal
//! ones, so ordinary deletes and restored snapshots still win over them.

use crate::alarm::{Cell, Current, FIELDS, cells};
use crate::event::{Body, Event};
use crate::store::{Error, Events, Partition, Result, Store, Stream, day_of, slot_of, sources};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::policies::load_balancing::DefaultPolicy;
use scylla::statement::Consistency;
use scylla::statement::prepared::PreparedStatement;
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::sync::OnceCell;

/// 2100-01-01 in microseconds.
const FAR: i64 = 4_102_444_800_000_000;
/// Slots per index partition (30 days).
const INDEX: i64 = 4320;
/// Partitions the alarms of a stream are spread over.
const PARTS: i32 = 16;
const PARALLEL: usize = 128;
/// An index entry is written again after this long, so it returns soon
/// after a snapshot restore replaced the tables.
const INDEX_TTL: Duration = Duration::from_secs(60);
const PAGE: i32 = 2000;

#[derive(Clone)]
pub struct Config {
    pub nodes: Vec<String>,
    /// KairoX's data keyspace. KairoX creates it.
    pub keyspace: String,
    pub datacenter: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub timeout: Duration,
}

struct Conn {
    session: Session,
    ins_slot: PreparedStatement,
    ins_source: PreparedStatement,
    ins_index: PreparedStatement,
    ins_stream: PreparedStatement,
    set_retention: PreparedStatement,
    slot_asc: PreparedStatement,
    slot_desc: PreparedStatement,
    source_asc: PreparedStatement,
    source_desc: PreparedStatement,
    index: PreparedStatement,
    index_months: PreparedStatement,
    streams: PreparedStatement,
    del_slot: PreparedStatement,
    del_source: PreparedStatement,
    del_index: PreparedStatement,
    ping: PreparedStatement,
    ins_alarm: PreparedStatement,
    alarms: PreparedStatement,
    alarm: PreparedStatement,
    del_alarm: PreparedStatement,
}

pub struct Cassandra {
    cfg: Config,
    conn: OnceCell<Conn>,
    indexed: Mutex<HashMap<(String, i64), Instant>>,
}

fn down(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("cassandra: {e}"))
}

fn bad(e: impl std::fmt::Display) -> Error {
    Error::Other(format!("cassandra: {e}"))
}

fn write_time(received: i64) -> i64 {
    (FAR - received) / 1000
}

/// The part of a stream's alarms this one is in. Never change it: rows
/// would not be found again.
fn part_of(alarm: &str) -> i32 {
    let h = alarm.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
    (h % PARTS as u64) as i32
}

type AlarmRow = (String, String, Option<HashMap<String, String>>);

fn current((alarm, branch, fields): AlarmRow) -> Current {
    let fields = fields.unwrap_or_default();
    let cell = |f: &&'static str| Some((*f, Cell::parse(fields.get(*f)?)?));
    Current { alarm, branch, cells: FIELDS.iter().filter_map(cell).collect() }
}

impl Cassandra {
    /// Connects on first use, and again until it works.
    pub fn new(cfg: Config) -> std::result::Result<Cassandra, String> {
        let k = &cfg.keyspace;
        if k.is_empty() || !k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!("invalid keyspace name '{k}'"));
        }
        Ok(Cassandra { cfg, conn: OnceCell::new(), indexed: Default::default() })
    }

    async fn conn(&self) -> Result<&Conn> {
        self.conn.get_or_try_init(|| self.connect()).await
    }

    async fn connect(&self) -> Result<Conn> {
        let c = &self.cfg;
        let mut policy = DefaultPolicy::builder();
        if let Some(dc) = &c.datacenter {
            // The others are used too: a name Cassandra does not have must not stop everything.
            policy = policy.prefer_datacenter(dc.clone()).permit_dc_failover(true);
        }
        let profile = ExecutionProfile::builder()
            .load_balancing_policy(policy.build())
            .consistency(Consistency::LocalQuorum)
            .request_timeout(Some(c.timeout))
            .build();
        let mut b = SessionBuilder::new()
            .known_nodes(&c.nodes)
            .connection_timeout(Duration::from_secs(5))
            .default_execution_profile_handle(profile.into_handle());
        if let (Some(u), Some(p)) = (&c.username, &c.password) {
            b = b.user(u, p);
        }
        let session = b.build().await.map_err(down)?;
        let ks = &c.keyspace;
        for q in [
            format!(
                "CREATE TABLE IF NOT EXISTS {ks}.event_records (stream text, slot bigint, time bigint, id text, \
                 data text, PRIMARY KEY ((stream, slot), time, id))"
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {ks}.event_sources (stream text, source text, day bigint, time bigint, \
                 id text, data text, PRIMARY KEY ((stream, source, day), time, id))"
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {ks}.event_slots (stream text, month bigint, slot bigint, \
                 PRIMARY KEY ((stream, month), slot))"
            ),
            format!(
                "CREATE TABLE IF NOT EXISTS {ks}.event_streams (part int, stream text, retention_days int, \
                 PRIMARY KEY ((part), stream))"
            ),
            // Every entry of the map has its own write time: the time of the
            // step that set it. So Cassandra itself keeps the newest.
            format!(
                "CREATE TABLE IF NOT EXISTS {ks}.event_alarms (stream text, part int, alarm text, branch text, \
                 fields map<text, text>, PRIMARY KEY ((stream, part), alarm, branch))"
            ),
        ] {
            session.query_unpaged(q, &[]).await.map_err(down)?;
        }
        session.await_schema_agreement().await.map_err(down)?;
        let prep = |q: String| async {
            let mut p = session.prepare(q).await.map_err(down)?;
            // Every statement here may safely run twice.
            p.set_is_idempotent(true);
            p.set_page_size(PAGE);
            Ok::<_, Error>(p)
        };
        let slot = format!(
            "SELECT time, id, data FROM {ks}.event_records WHERE stream = ? AND slot = ? AND time >= ? AND time <= ?"
        );
        let source = format!(
            "SELECT time, id, data FROM {ks}.event_sources WHERE stream = ? AND source = ? AND day = ? \
             AND time >= ? AND time <= ?"
        );
        Ok(Conn {
            ins_slot: prep(format!(
                "INSERT INTO {ks}.event_records (stream, slot, time, id, data) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?"
            ))
            .await?,
            ins_source: prep(format!(
                "INSERT INTO {ks}.event_sources (stream, source, day, time, id, data) VALUES (?, ?, ?, ?, ?, ?) \
                 USING TIMESTAMP ?"
            ))
            .await?,
            ins_index: prep(format!("INSERT INTO {ks}.event_slots (stream, month, slot) VALUES (?, ?, ?)")).await?,
            ins_stream: prep(format!("INSERT INTO {ks}.event_streams (part, stream) VALUES (0, ?)")).await?,
            set_retention: prep(format!(
                "INSERT INTO {ks}.event_streams (part, stream, retention_days) VALUES (0, ?, ?)"
            ))
            .await?,
            slot_asc: prep(format!("{slot} ORDER BY time ASC, id ASC")).await?,
            slot_desc: prep(format!("{slot} ORDER BY time DESC, id DESC")).await?,
            source_asc: prep(format!("{source} ORDER BY time ASC, id ASC")).await?,
            source_desc: prep(format!("{source} ORDER BY time DESC, id DESC")).await?,
            index: prep(format!(
                "SELECT slot FROM {ks}.event_slots WHERE stream = ? AND month = ? AND slot >= ? AND slot <= ?"
            ))
            .await?,
            index_months: prep(format!("SELECT DISTINCT stream, month FROM {ks}.event_slots")).await?,
            streams: prep(format!("SELECT stream, retention_days FROM {ks}.event_streams WHERE part = 0")).await?,
            del_slot: prep(format!("DELETE FROM {ks}.event_records WHERE stream = ? AND slot = ?")).await?,
            del_source: prep(format!("DELETE FROM {ks}.event_sources WHERE stream = ? AND source = ? AND day = ?"))
                .await?,
            del_index: prep(format!("DELETE FROM {ks}.event_slots WHERE stream = ? AND month = ? AND slot = ?"))
                .await?,
            ping: prep(format!("SELECT stream FROM {ks}.event_streams WHERE part = 0 LIMIT 1")).await?,
            ins_alarm: prep(format!(
                "UPDATE {ks}.event_alarms USING TIMESTAMP ? SET fields = fields + ? \
                 WHERE stream = ? AND part = ? AND alarm = ? AND branch = ?"
            ))
            .await?,
            alarms: prep(format!("SELECT alarm, branch, fields FROM {ks}.event_alarms WHERE stream = ? AND part = ?"))
                .await?,
            alarm: prep(format!(
                "SELECT alarm, branch, fields FROM {ks}.event_alarms \
                 WHERE stream = ? AND part = ? AND alarm = ? AND branch = ?"
            ))
            .await?,
            del_alarm: prep(format!(
                "DELETE FROM {ks}.event_alarms USING TIMESTAMP ? \
                 WHERE stream = ? AND part = ? AND alarm = ? AND branch = ?"
            ))
            .await?,
            session,
        })
    }

    /// Slots of these events whose index entry was not written lately.
    fn not_indexed(&self, events: &[Event]) -> BTreeSet<(String, i64)> {
        let mut seen = self.indexed.lock().unwrap_or_else(|e| e.into_inner());
        seen.retain(|_, t| t.elapsed() < INDEX_TTL);
        events.iter().map(|e| (e.stream.clone(), slot_of(e.time))).filter(|k| !seen.contains_key(k)).collect()
    }
}

/// Run every request, [`PARALLEL`] at a time, until one fails.
async fn all(requests: Vec<impl Future<Output = Result<()>> + Send>) -> Result<()> {
    futures::stream::iter(requests).buffer_unordered(PARALLEL).try_for_each(|()| async { Ok(()) }).await
}

#[async_trait]
impl Store for Cassandra {
    async fn write(&self, events: Vec<Event>) -> Result<()> {
        let c = self.conn().await?;
        // The index first: an event it does not know would never be found.
        let new = self.not_indexed(&events);
        let streams: BTreeSet<&String> = new.iter().map(|(s, _)| s).collect();
        for s in streams {
            c.session.execute_unpaged(&c.ins_stream, (s,)).await.map_err(down)?;
        }
        let index = |(s, slot): &(String, i64)| {
            let row = (s.clone(), slot.div_euclid(INDEX), *slot);
            async move { c.session.execute_unpaged(&c.ins_index, row).await.map(drop).map_err(down) }
        };
        all(new.iter().map(index).collect()).await?;
        let now = Instant::now();
        self.indexed.lock().unwrap_or_else(|e| e.into_inner()).extend(new.into_iter().map(|k| (k, now)));

        let writes = events.iter().map(|e| async move {
            let (data, at) = (e.data(), write_time(e.body.received));
            let slot = (&e.stream, slot_of(e.time), e.time, &e.id, &data, at);
            let slot = c.session.execute_unpaged(&c.ins_slot, slot);
            let names = sources(e);
            let named = names.iter().map(|name| {
                let row = (&e.stream, name, day_of(e.time), e.time, &e.id, &data, at);
                c.session.execute_unpaged(&c.ins_source, row)
            });
            futures::try_join!(slot, futures::future::try_join_all(named)).map_err(down)?;
            Ok(())
        });
        all(writes.collect()).await?;
        self.write_alarms(&events).await
    }

    async fn write_alarms(&self, steps: &[Event]) -> Result<()> {
        let c = self.conn().await?;
        let write = |e: &Event| {
            let a = e.body.alarm.clone()?;
            let fields: HashMap<&str, String> = cells(e).into_iter().map(|(f, cell)| (f, cell.text())).collect();
            let row = (e.time, fields, e.stream.clone(), part_of(&a.alarm), a.alarm, a.branch);
            Some(async move { c.session.execute_unpaged(&c.ins_alarm, row).await.map(drop).map_err(down) })
        };
        all(steps.iter().filter_map(write).collect()).await
    }

    async fn alarms(&self, stream: &str) -> Result<Vec<Current>> {
        let c = self.conn().await?;
        let parts: Vec<Vec<Current>> = futures::stream::iter(0..PARTS)
            .map(|part| async move {
                let rows = c.session.execute_iter(c.alarms.clone(), (stream, part)).await.map_err(down)?;
                rows.rows_stream::<AlarmRow>().map_err(bad)?.map_ok(current).try_collect().await.map_err(down)
            })
            .buffered(PARTS as usize)
            .try_collect()
            .await?;
        Ok(parts.concat())
    }

    async fn alarm(&self, stream: &str, alarm: &str, branch: &str) -> Result<Current> {
        let c = self.conn().await?;
        let key = (stream, part_of(alarm), alarm, branch);
        let rows = c.session.execute_unpaged(&c.alarm, key).await.map_err(down)?.into_rows_result().map_err(bad)?;
        Ok(rows.maybe_first_row::<AlarmRow>().map_err(bad)?.map(current).unwrap_or_default())
    }

    async fn delete_alarms(&self, stream: &str, alarms: &[Current]) -> Result<()> {
        let c = self.conn().await?;
        for a in alarms {
            // As of its last change, so that a later one brings it back.
            let row = (a.changed(), stream, part_of(&a.alarm), &a.alarm, &a.branch);
            c.session.execute_unpaged(&c.del_alarm, row).await.map_err(down)?;
        }
        Ok(())
    }

    async fn slots(&self, stream: &str, from: i64, to: i64) -> Result<Vec<i64>> {
        let c = self.conn().await?;
        let (first, last) = (from.div_euclid(INDEX), to.div_euclid(INDEX));
        let months: Vec<i64> = if last.saturating_sub(first) < 64 {
            (first..=last).collect()
        } else {
            // A long range: only the months that exist.
            let rows = c.session.execute_iter(c.index_months.clone(), &[]).await.map_err(down)?;
            let mut rows = rows.rows_stream::<(String, i64)>().map_err(bad)?;
            let mut v = Vec::new();
            while let Some((s, m)) = rows.try_next().await.map_err(down)? {
                if s == stream && (first..=last).contains(&m) {
                    v.push(m);
                }
            }
            v.sort_unstable();
            v
        };
        let parts: Vec<Vec<i64>> = futures::stream::iter(months)
            .map(|m| async move {
                let rows = c.session.execute_iter(c.index.clone(), (stream, m, from, to)).await.map_err(down)?;
                let rows = rows.rows_stream::<(i64,)>().map_err(bad)?;
                rows.map_ok(|r| r.0).try_collect().await.map_err(down)
            })
            .buffered(16)
            .try_collect()
            .await?;
        Ok(parts.concat())
    }

    async fn read(&self, p: &Partition, from: i64, to: i64, newest_first: bool) -> Result<Events> {
        let c = self.conn().await?;
        let (stream, rows) = match p {
            Partition::Slot { stream, slot } => {
                let q = if newest_first { &c.slot_desc } else { &c.slot_asc };
                (stream, c.session.execute_iter(q.clone(), (stream, slot, from, to)).await)
            }
            Partition::Source { stream, source, day } => {
                let q = if newest_first { &c.source_desc } else { &c.source_asc };
                (stream, c.session.execute_iter(q.clone(), (stream, source, day, from, to)).await)
            }
        };
        let rows = rows.map_err(down)?.rows_stream::<(i64, String, String)>().map_err(bad)?;
        let stream = stream.clone();
        Ok(Box::pin(rows.map(move |r| {
            let (time, id, data) = r.map_err(down)?;
            let body: Body = serde_json::from_str(&data).map_err(|e| bad(format!("event {id}: {e}")))?;
            Ok(Event { stream: stream.clone(), time, id, body })
        })))
    }

    async fn streams(&self) -> Result<Vec<Stream>> {
        let c = self.conn().await?;
        let rows = c.session.execute_iter(c.streams.clone(), &[]).await.map_err(down)?;
        let rows = rows.rows_stream::<(String, Option<i32>)>().map_err(bad)?;
        rows.map_ok(|(name, d)| Stream { name, retention_days: d.and_then(|d| u32::try_from(d).ok()) })
            .try_collect()
            .await
            .map_err(down)
    }

    async fn set_retention(&self, stream: &str, days: Option<u32>) -> Result<()> {
        let c = self.conn().await?;
        let days = days.map(|d| i32::try_from(d).unwrap_or(i32::MAX));
        c.session.execute_unpaged(&c.set_retention, (stream, days)).await.map_err(down)?;
        Ok(())
    }

    async fn delete(&self, stream: &str, day: i64, slots: &[i64], sources: &BTreeSet<String>) -> Result<()> {
        let c = self.conn().await?;
        for s in sources {
            c.session.execute_unpaged(&c.del_source, (stream, s, day)).await.map_err(down)?;
        }
        for s in slots {
            c.session.execute_unpaged(&c.del_slot, (stream, s)).await.map_err(down)?;
        }
        for s in slots {
            c.session.execute_unpaged(&c.del_index, (stream, s.div_euclid(INDEX), s)).await.map_err(down)?;
        }
        Ok(())
    }

    fn forget(&self) {
        self.indexed.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    async fn check(&self) -> Result<()> {
        let c = self.conn().await?;
        c.session.execute_unpaged(&c.ping, &[]).await.map_err(down)?;
        Ok(())
    }
}
