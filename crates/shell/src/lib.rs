//! `shell` — the IO layer of fzkcode.
//!
//! Owns SQLite(WAL) persistence, the single writer thread (1 cmd = 1 txn),
//! flock single-instance lock, in-memory dispatch, the outbox runner, crash
//! recovery, and one stub executor. All durable state changes enter the log
//! only via `core::DecidedBatch`.
//!
//! `#![forbid(unsafe_code)]` is redundant with the workspace lint by design
//! (review item R3-5): the W boundary rests on safe-Rust privacy.
#![forbid(unsafe_code)]

pub mod db;
pub mod dispatch;
pub mod executor_stub;
pub mod inbox;
pub mod outbox;
pub mod recovery;
pub mod runner;
pub mod schema;
pub mod store;
pub mod writer;
