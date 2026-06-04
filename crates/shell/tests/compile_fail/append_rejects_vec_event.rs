//! W-boundary proof: `store::append` must NOT accept a `Vec<Event>`.
//!
//! `Event` values can be obtained for reading (here, cloned out of a real
//! `DecidedBatch` produced by `decide`), but the append signature takes only
//! `&DecidedBatch`. Handing it a `Vec<Event>` is a type error — the shell cannot
//! append a raw, re-bundled event list (invariant W).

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

    // A raw, re-bundled event list — exactly what W forbids appending.
    let events: Vec<Event> = batch.events().to_vec();

    let conn = Connection::open_in_memory().unwrap();
    let cell = CellId::from_static("cell");

    // ERROR: expected `&DecidedBatch`, found `Vec<Event>`.
    store::append(&conn, &cell, Seq::new(1), events);
}
