//! W-boundary proof: `store::append` must NOT accept a bare `&Event`.
//!
//! A single committed `Event` (cloned out of a real `DecidedBatch`) is readable,
//! but it carries no append capability. `store::append` takes `&DecidedBatch`
//! only, so passing `&Event` is a type error (invariant W).

use core::decide::decide;
use core::decision::Decision;
use core::event::Event;
use core::ids::{CellId, CmdId, Seq};
use core::message::{Command, CommandPayload};
use core::state::State;
use rusqlite::Connection;
use shell::store;

fn main() {
    let cmd = Command {
        cmd_id: CmdId::from_static("cmd"),
        cell_id: CellId::from_static("cell"),
        correlation_id: None,
        payload: CommandPayload::StartTurn,
        observed_revision: None,
        target_epoch: None,
        parent_turn: None,
        allowed_responder_claim: None,
    };
    let batch = match decide(&State::Idle, &cmd) {
        Decision::Commit(batch) => batch,
        _ => unreachable!(),
    };

    // One committed event, read-only — not an appendable unit.
    let event: Event = batch.events()[0].clone();

    let conn = Connection::open_in_memory().unwrap();
    let cell = CellId::from_static("cell");

    // ERROR: expected `&DecidedBatch`, found `&Event`.
    store::append(&conn, &cell, Seq::new(1), &event);
}
