//! `core` — the pure, IO-free heart of fzkcode.
//!
//! This crate contains `decide`/`fold` and the exhaustive event/state vocabulary.
//! It has NO normal dependencies: no IO, no clock, no randomness, no async.
//!
//! Invariant W (writes only via `decide`) rests on safe-Rust privacy: the opaque
//! `Event`/`DecidedBatch` types are non-constructible outside this crate. Forbidding
//! unsafe code (redundant with the workspace lint, by design — review item R3-5)
//! guarantees `unsafe`/`transmute` cannot forge those opaque types.
#![forbid(unsafe_code)]

pub mod await_predicate;
pub mod decide;
pub mod decision;
pub mod derive_effects;
pub mod event;
pub mod evolve;
pub mod ids;
pub mod message;
pub mod port;
pub mod projection;
pub mod reducer;
pub mod state;

// The property-test foundation lives in `crates/core/tests/support/`, NOT as a
// library module here: a `tests/` support module never ships in any build of
// `core`. There is deliberately no production `core::testkit` module.
