//! Deleting events that are older than their stream keeps them.

use crate::alarm;
use crate::store::{DAY, Partition, Result, SLOT, Store, day_of, sources as names};
use futures::TryStreamExt;
use std::collections::{BTreeMap, BTreeSet};

/// Delete whole days that ended more than `retention_days` ago. Every
/// server may run this at any time: a second run finds nothing left, and
/// one that was cut short is finished by the next. Returns the days deleted.
///
/// The deletes also hide events pushed for those days afterwards, for as
/// long as Cassandra remembers a delete (10 days unless changed).
pub async fn run(store: &dyn Store, now: i64) -> Result<usize> {
    let mut deleted = 0;
    for s in store.streams().await? {
        let Some(keep) = s.retention_days else { continue };
        let first_kept = day_of(now) - i64::from(keep);
        let slots = store.slots(&s.name, i64::MIN / SLOT, first_kept * (DAY / SLOT) - 1).await?;
        let mut days: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        for slot in slots {
            days.entry(day_of(slot * SLOT)).or_default().push(slot);
        }
        for (day, slots) in days {
            let mut sources = BTreeSet::new();
            for slot in &slots {
                let p = Partition::Slot { stream: s.name.clone(), slot: *slot };
                let mut events = store.read(&p, i64::MIN, i64::MAX, false).await?;
                while let Some(e) = events.try_next().await? {
                    sources.extend(names(&e));
                }
            }
            store.delete(&s.name, day, &slots, &sources).await?;
            deleted += 1;
        }
        alarm::forget_closed(store, &s.name, first_kept).await?;
    }
    Ok(deleted)
}
