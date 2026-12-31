//! KairoX Events: an optional add-on for KairoX Historian that saves and
//! searches events in KairoX's own Cassandra.
//!
//! It only keeps what is pushed to it. It never checks limits, raises or
//! acknowledges alarms. Callers reach it through KairoX, which checks who
//! they are and which streams they may use (docs/design.md).

pub mod alarm;
pub mod alarms;
pub mod api;
pub mod buffer;
pub mod cassandra;
pub mod event;
pub mod query;
pub mod retention;
pub mod store;
pub mod tail;
