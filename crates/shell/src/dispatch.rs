//! In-memory mailbox, ack-after-commit, durable-log correlation routing (T21).
//!
//! [`Dispatch`] is the thin, **routing-only** layer between command producers (the
//! T23 runner, drivers, tests) and the single [`Writer`] (T20). It owns NO
//! authoritative state: the durable `event_log` plus the writer's per-Command
//! transaction are the truth. Dispatch only (a) hands a command to the writer's
//! in-memory queue and waits for the *post-commit* acknowledgement, and (b) decides
//! whether a correlated result Command should be delivered at all, by consulting a
//! [`PortProjection`](core::projection) rebuilt on demand from the owning Cell's
//! committed log.
//!
//! ## Ack-after-commit (durability is observable)
//!
//! [`Dispatch::submit`] sends `(Command, reply)` into [`Writer::job_sender`] and
//! blocks on the reply. The writer only sends its [`CommandAck`] *after* the
//! `COMMIT` (T20), so when `submit` returns, the appended rows are already durable
//! in `event_log`. The returned [`RouteOutcome::Committed`] carries `revision` —
//! the Cell's post-commit log head — which equals the durable `MAX(seq)`.
//!
//! ## Three-case correlated routing (review item 1)
//!
//! A result Command (one carrying a `correlation_id`) is not blindly forwarded.
//! Dispatch folds the owning Cell's committed events through
//! [`port_projection_for_cell`] (the cell-specific entry point — NOT the
//! cell-agnostic placeholder form) and looks the correlation up:
//!
//! - **known & open** → deliver to the owner Cell; `decide` (T9) commits the
//!   terminal (normal close).
//! - **known & terminal** (already closed) → STILL deliver; `decide` rejects it as
//!   [`RejectReason::TerminalAlreadyClosed`]. This is the crash-redelivery
//!   *absorption* path the runner (T23) relies on — the result reached `decide`, so
//!   the outbox row can be marked delivered instead of looping forever.
//! - **never opened** (truly unknown) → return [`RouteOutcome::Unknown`] and do NOT
//!   deliver. No silent drop, no panic — the runner quarantines it.
//!
//! Because an [`Event`] carries no Cell id, folding one Cell's log requires naming
//! that Cell explicitly; dispatch passes `cmd.cell_id` (the routing target) to
//! [`port_projection_for_cell`] so [`PortProjection::owner_cell`] yields the real
//! owner rather than the `"<self>"` placeholder.

use std::sync::mpsc::{self, Sender};

use rusqlite::{params, Connection};

use core::decision::RejectReason;
use core::event::{decode_event, DecodeError, Event};
use core::ids::{CellId, CorrelationId, SchemaVersion, Seq};
use core::message::Command;
use core::projection::port_projection_for_cell;

use crate::inbox::InboxOutcome;
use crate::writer::{CommandAck, Writer, WriterError, WriterJob};

/// The classified result of routing one command through [`Dispatch::submit`].
///
/// This is the surface the T23 runner classifies delivery against. Four variants
/// mirror the writer's post-commit [`CommandAck`] (so durable outcomes pass through
/// unchanged), and the fifth — [`RouteOutcome::Unknown`] — is dispatch-only: a
/// correlated result for a never-opened correlation that was deliberately NOT
/// delivered to the writer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum RouteOutcome {
    /// The command committed. `revision` is the Cell's post-commit log head (the
    /// durable `MAX(seq)`); the inclusive `result_seq_start..=result_seq_end` range
    /// is the seqs this command appended.
    Committed {
        /// The Cell's durable log head after the commit (ack-after-commit).
        revision: Seq,
        /// The first seq this command appended.
        result_seq_start: Seq,
        /// The last seq this command appended (equals `revision`).
        result_seq_end: Seq,
    },
    /// A same-`cmd_id` redelivery replayed its recorded outcome; nothing new was
    /// appended.
    Duplicate {
        /// The immutable outcome recorded for the original delivery.
        replayed: InboxOutcome,
    },
    /// The command was accepted and rejected (no events appended). A known-but-
    /// terminal correlated result lands here as
    /// [`RejectReason::TerminalAlreadyClosed`] — delivered, then absorbed.
    Rejected {
        /// Why the writer/`decide` rejected the command.
        reason: RejectReason,
    },
    /// The command was accepted and had no durable effect.
    NoOp,
    /// A correlated result for a never-opened correlation: NOT delivered to the
    /// writer (no `decide`, no append). The runner (T23) quarantines it.
    Unknown,
}

impl RouteOutcome {
    /// Lift a post-commit [`CommandAck`] into a [`RouteOutcome`]. Only the four
    /// delivered outcomes map here; [`RouteOutcome::Unknown`] never comes from an
    /// ack (an undelivered command produces no ack).
    fn from_ack(ack: CommandAck) -> Self {
        match ack {
            CommandAck::Committed {
                head,
                result_seq_start,
                result_seq_end,
            } => RouteOutcome::Committed {
                revision: head,
                result_seq_start,
                result_seq_end,
            },
            CommandAck::Duplicate { replayed } => RouteOutcome::Duplicate { replayed },
            CommandAck::Rejected { reason } => RouteOutcome::Rejected { reason },
            CommandAck::NoOp => RouteOutcome::NoOp,
        }
    }
}

/// A failure routing or acknowledging a command.
#[derive(Debug)]
pub enum DispatchError {
    /// The writer is no longer accepting jobs or its transaction failed. Carries the
    /// underlying [`WriterError`] (including [`WriterError::Stopped`] when the queue
    /// is closed) — dispatch propagates it rather than unwrapping (T20 contract).
    Writer(WriterError),
    /// Reading the owning Cell's durable log to rebuild the routing projection
    /// failed at the SQL layer.
    Read(rusqlite::Error),
    /// A persisted event row could not be decoded while rebuilding the routing
    /// projection.
    Decode {
        /// The seq of the row that failed to decode.
        seq: Seq,
        /// The underlying codec error.
        source: DecodeError,
    },
}

impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DispatchError::Writer(e) => write!(f, "dispatch writer error: {e}"),
            DispatchError::Read(e) => write!(f, "dispatch routing read error: {e}"),
            DispatchError::Decode { seq, source } => {
                write!(
                    f,
                    "failed to decode event at seq {} for routing: {source}",
                    seq.get()
                )
            }
        }
    }
}

impl std::error::Error for DispatchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DispatchError::Writer(e) => Some(e),
            DispatchError::Read(e) => Some(e),
            DispatchError::Decode { source, .. } => Some(source),
        }
    }
}

/// The in-memory mailbox into the single [`Writer`], plus a read-only connection
/// used solely to rebuild correlation-routing projections from the durable log.
///
/// In the MVP one writer serves every Cell, so the conceptual `CellId → mailbox`
/// map collapses to a single shared [`Sender`] into the writer queue. Dispatch
/// keeps no per-Cell state of its own: every routing decision is recomputed from
/// the committed log, and every ack comes straight from the writer's commit.
pub struct Dispatch {
    /// A clone of the writer's job-queue sender (the in-memory mailbox). Each
    /// submitted command carries its own reply channel.
    mailbox: Sender<WriterJob>,
    /// A read-only connection for folding a Cell's committed events into a routing
    /// projection. NEVER used to mutate — the writer owns the only write path.
    reader: Connection,
}

impl Dispatch {
    /// Build a dispatch over a running [`Writer`] and a read-only [`Connection`] to
    /// the same database. The connection is used only to read `event_log` for
    /// correlation routing.
    ///
    /// # Errors
    /// Returns [`WriterError::Stopped`] if the writer has already shut down (its
    /// job queue is gone).
    pub fn new(writer: &Writer, reader: Connection) -> Result<Self, WriterError> {
        Ok(Self {
            mailbox: writer.job_sender()?,
            reader,
        })
    }

    /// Route `cmd` to its target Cell's writer and return the post-commit outcome.
    ///
    /// A non-correlated command (no `correlation_id`) is delivered straight to the
    /// writer; the returned outcome is the writer's ack (ack-after-commit). A
    /// correlated result Command is routed through the owning Cell's durable
    /// projection (three-case logic): known correlations are delivered and
    /// classified from the ack, a never-opened correlation returns
    /// [`RouteOutcome::Unknown`] without delivery.
    ///
    /// # Errors
    /// Returns [`DispatchError::Writer`] if the writer queue is closed or its
    /// transaction failed, and [`DispatchError::Read`] / [`DispatchError::Decode`]
    /// if the owning Cell's log could not be read or decoded for routing.
    pub fn submit(&self, cmd: Command) -> Result<RouteOutcome, DispatchError> {
        match cmd.correlation_id.clone() {
            Some(correlation_id) => self.route_result(&correlation_id, cmd),
            None => Ok(RouteOutcome::from_ack(self.deliver(cmd)?)),
        }
    }

    /// Route a correlated result Command. Folds the owning Cell's committed log into
    /// a [`PortProjection`](core::projection) and applies the three-case policy:
    /// any KNOWN correlation (open or already terminal) is delivered to the writer
    /// so `decide` can either close it or absorb it as `TerminalAlreadyClosed`; a
    /// never-opened correlation is returned as [`RouteOutcome::Unknown`] and never
    /// delivered.
    fn route_result(
        &self,
        correlation_id: &CorrelationId,
        cmd: Command,
    ) -> Result<RouteOutcome, DispatchError> {
        let events = self.load_cell_events(&cmd.cell_id)?;
        let projection = port_projection_for_cell(&cmd.cell_id, &events);
        if projection.owner_cell(correlation_id).is_some() {
            // Known (open OR terminal): deliver to the owner. `decide` closes an
            // open port or absorbs a terminal redelivery as TerminalAlreadyClosed.
            Ok(RouteOutcome::from_ack(self.deliver(cmd)?))
        } else {
            // Never opened: quarantine. Do not deliver, do not panic, do not drop.
            Ok(RouteOutcome::Unknown)
        }
    }

    /// Send one command into the writer mailbox and block for its post-commit
    /// [`CommandAck`]. A closed queue or dropped reply channel surfaces as
    /// [`WriterError::Stopped`]; a transaction failure surfaces the writer's own
    /// error.
    fn deliver(&self, cmd: Command) -> Result<CommandAck, DispatchError> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.mailbox
            .send((cmd, reply_tx))
            .map_err(|_| DispatchError::Writer(WriterError::Stopped))?;
        reply_rx
            .recv()
            .map_err(|_| DispatchError::Writer(WriterError::Stopped))?
            .map_err(DispatchError::Writer)
    }

    /// Read and decode a Cell's committed `event_log` rows in seq order, for folding
    /// into a routing projection. This is a READ path: the reconstructed events
    /// carry no append capability (they cannot be wrapped into a `DecidedBatch`), so
    /// folding them for routing never touches the write boundary (invariant W).
    fn load_cell_events(&self, cell_id: &CellId) -> Result<Vec<Event>, DispatchError> {
        let mut stmt = self
            .reader
            .prepare(
                "SELECT seq, schema_version, payload FROM event_log \
                 WHERE cell_id = ?1 ORDER BY seq ASC",
            )
            .map_err(DispatchError::Read)?;
        let mut rows = stmt
            .query(params![cell_id.as_str()])
            .map_err(DispatchError::Read)?;

        let mut events: Vec<Event> = Vec::new();
        while let Some(row) = rows.next().map_err(DispatchError::Read)? {
            // Persisted seqs/versions are non-negative by construction; a negative or
            // out-of-range value means a corrupt row, so convert checked (never a
            // silently-wrapping `as` cast) and surface the corruption as `Read`.
            let raw_seq = row.get::<_, i64>(0).map_err(DispatchError::Read)?;
            let seq = u64::try_from(raw_seq).map(Seq::new).map_err(|_| {
                DispatchError::Read(rusqlite::Error::IntegralValueOutOfRange(0, raw_seq))
            })?;
            let raw_schema_version = row.get::<_, i64>(1).map_err(DispatchError::Read)?;
            let schema_version = u32::try_from(raw_schema_version)
                .map(SchemaVersion::new)
                .map_err(|_| {
                    DispatchError::Read(rusqlite::Error::IntegralValueOutOfRange(
                        1,
                        raw_schema_version,
                    ))
                })?;
            let payload: Vec<u8> = row.get(2).map_err(DispatchError::Read)?;
            let event = decode_event(schema_version, &payload)
                .map_err(|source| DispatchError::Decode { seq, source })?;
            events.push(event);
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use core::ids::{CmdId, Epoch, ExecutorId, Turn};
    use core::message::CommandPayload;
    use core::port::{AllowedResponder, TerminalKind};
    use tempfile::tempdir;

    // ---- canonical event byte builders ------------------------------------
    //
    // The MVP command vocabulary opens no ports (T20 caveat), so a routing test
    // cannot reach an open/terminal correlation by submitting commands. We use the
    // allowed replay seam: hand-build canonical event bytes (the format `decode_event`
    // reads) and INSERT them as `event_log` rows. Dispatch then decodes them through
    // the public codec — no fresh `Event` is ever forged.

    const SCHEMA: u32 = 1;
    const TAG_TURN_STARTED: u8 = 1;
    const TAG_PORT_OPENED: u8 = 4;
    const TAG_PORT_FAILED: u8 = 6;
    const RESPONDER_EXECUTOR: u8 = 2;
    const SCHEMA_ECHO: u8 = 1;
    const TIMEOUT_NONE: u8 = 0;

    fn put_u32(buf: &mut Vec<u8>, v: u32) {
        buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_u64(buf: &mut Vec<u8>, v: u64) {
        buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_str(buf: &mut Vec<u8>, s: &str) {
        put_u64(buf, s.len() as u64);
        buf.extend_from_slice(s.as_bytes());
    }

    fn turn_started_bytes(turn: u64) -> Vec<u8> {
        let mut b = Vec::new();
        put_u32(&mut b, SCHEMA);
        b.push(TAG_TURN_STARTED);
        put_u64(&mut b, turn);
        b
    }

    fn port_opened_bytes(corr: &str, parent_turn: u64, epoch: u64) -> Vec<u8> {
        let mut b = Vec::new();
        put_u32(&mut b, SCHEMA);
        b.push(TAG_PORT_OPENED);
        put_str(&mut b, corr);
        put_str(&mut b, "lp");
        b.push(RESPONDER_EXECUTOR);
        put_str(&mut b, "exec");
        b.push(SCHEMA_ECHO);
        b.push(TIMEOUT_NONE);
        put_u64(&mut b, parent_turn);
        put_u64(&mut b, epoch);
        put_str(&mut b, "idem");
        b
    }

    fn port_failed_bytes(corr: &str) -> Vec<u8> {
        let mut b = Vec::new();
        put_u32(&mut b, SCHEMA);
        b.push(TAG_PORT_FAILED);
        put_str(&mut b, corr);
        b
    }

    fn seed_event(conn: &Connection, cell: &str, seq: i64, payload: &[u8]) {
        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params![cell, seq, i64::from(SCHEMA), payload],
        )
        .unwrap();
    }

    // ---- command fixtures -------------------------------------------------

    fn start_turn(cmd_id: &str, cell: &str) -> Command {
        Command {
            cmd_id: CmdId::new(cmd_id.to_owned()),
            cell_id: CellId::new(cell.to_owned()),
            correlation_id: None,
            payload: CommandPayload::StartTurn,
            observed_revision: None,
            target_epoch: None,
            parent_turn: None,
            allowed_responder_claim: None,
        }
    }

    /// A correlated result Command claiming the fixture port's responder/epoch/turn
    /// (epoch 0, turn 1, executor "exec") so a still-open port closes legally.
    fn port_result(cmd_id: &str, cell: &str, corr: &str) -> Command {
        Command {
            cmd_id: CmdId::new(cmd_id.to_owned()),
            cell_id: CellId::new(cell.to_owned()),
            correlation_id: Some(CorrelationId::new(corr.to_owned())),
            payload: CommandPayload::PortResult {
                outcome: TerminalKind::Succeeded,
            },
            observed_revision: None,
            target_epoch: Some(Epoch::new(0)),
            parent_turn: Some(Turn::new(1)),
            allowed_responder_claim: Some(AllowedResponder::Executor(ExecutorId::new(
                "exec".to_owned(),
            ))),
        }
    }

    fn inbox_count(conn: &Connection, cmd_id: &str) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM inbox WHERE cmd_id = ?1",
            params![cmd_id],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn head_seq(conn: &Connection, cell: &str) -> i64 {
        conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM event_log WHERE cell_id = ?1",
            params![cell],
            |r| r.get(0),
        )
        .unwrap()
    }

    // ---- dispatch::ack_after_commit ---------------------------------------
    // The ack is returned only after the durable commit, and its revision equals
    // the Cell's durable log head.

    #[test]
    fn ack_after_commit() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");
        let writer = Writer::start(&db_path, &lock).unwrap();
        let reader = db::open(&db_path).unwrap();
        let dispatch = Dispatch::new(&writer, reader).unwrap();

        let outcome = dispatch.submit(start_turn("s1", "cell-1")).unwrap();
        let revision = match outcome {
            RouteOutcome::Committed {
                revision,
                result_seq_start,
                result_seq_end,
            } => {
                assert_eq!(result_seq_start, Seq::new(1));
                assert_eq!(result_seq_end, Seq::new(1));
                revision
            }
            other => panic!("expected Committed, got {other:?}"),
        };

        // At ack time the durable log already holds the committed row, and the ack
        // revision equals the durable head seq (a fresh connection sees the commit).
        let verify = db::open(&db_path).unwrap();
        let head = head_seq(&verify, "cell-1");
        assert_eq!(head, 1, "the committed row is durable at ack time");
        assert_eq!(
            revision,
            Seq::new(head as u64),
            "ack revision == durable head"
        );
    }

    // ---- dispatch::route_known_closed -------------------------------------
    // A redelivered result for a KNOWN-but-terminal correlation routes to its owner
    // Cell and is absorbed by `decide` as TerminalAlreadyClosed (delivered, not
    // dropped).

    #[test]
    fn route_known_closed() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");
        let writer = Writer::start(&db_path, &lock).unwrap();

        // Seed cell-1's durable log: a turn opens c1 then closes it (terminal). The
        // Cell folds back to Generating (no open ports), and c1 is known+terminal.
        let seed = db::open(&db_path).unwrap();
        seed_event(&seed, "cell-1", 1, &turn_started_bytes(1));
        seed_event(&seed, "cell-1", 2, &port_opened_bytes("c1", 1, 0));
        seed_event(&seed, "cell-1", 3, &port_failed_bytes("c1"));
        drop(seed);

        let reader = db::open(&db_path).unwrap();
        let dispatch = Dispatch::new(&writer, reader).unwrap();

        let outcome = dispatch
            .submit(port_result("res-c1", "cell-1", "c1"))
            .unwrap();
        assert_eq!(
            outcome,
            RouteOutcome::Rejected {
                reason: RejectReason::TerminalAlreadyClosed
            },
            "known-but-terminal result is delivered and absorbed"
        );

        // It actually reached the writer/decide (an inbox row was recorded), proving
        // it was DELIVERED rather than silently dropped.
        let verify = db::open(&db_path).unwrap();
        assert_eq!(
            inbox_count(&verify, "res-c1"),
            1,
            "known-terminal result must reach the writer/decide"
        );
    }

    // ---- dispatch::route_unknown ------------------------------------------
    // A result for a NEVER-OPENED correlation is RouteOutcome::Unknown: not
    // delivered, no panic, no silent drop.

    #[test]
    fn route_unknown() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");
        let writer = Writer::start(&db_path, &lock).unwrap();

        // cell-1 opened c1 but never "ghost".
        let seed = db::open(&db_path).unwrap();
        seed_event(&seed, "cell-1", 1, &turn_started_bytes(1));
        seed_event(&seed, "cell-1", 2, &port_opened_bytes("c1", 1, 0));
        drop(seed);

        let reader = db::open(&db_path).unwrap();
        let dispatch = Dispatch::new(&writer, reader).unwrap();

        let outcome = dispatch
            .submit(port_result("res-ghost", "cell-1", "ghost"))
            .unwrap();
        assert_eq!(outcome, RouteOutcome::Unknown, "never-opened → Unknown");

        // The never-opened correlation is NOT delivered: no inbox row exists, so the
        // writer/decide never saw it (no drop-with-ack, no panic).
        let verify = db::open(&db_path).unwrap();
        assert_eq!(
            inbox_count(&verify, "res-ghost"),
            0,
            "never-opened correlation must not reach the writer"
        );
    }

    // ---- dispatch::route_known_open ---------------------------------------
    // A result for a KNOWN-and-OPEN correlation is delivered and `decide` commits
    // the terminal (normal close), advancing the durable head.

    #[test]
    fn route_known_open_commits_terminal() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");
        let writer = Writer::start(&db_path, &lock).unwrap();

        // cell-1 has c1 still open (turn 1, epoch 0, responder exec).
        let seed = db::open(&db_path).unwrap();
        seed_event(&seed, "cell-1", 1, &turn_started_bytes(1));
        seed_event(&seed, "cell-1", 2, &port_opened_bytes("c1", 1, 0));
        drop(seed);

        let reader = db::open(&db_path).unwrap();
        let dispatch = Dispatch::new(&writer, reader).unwrap();

        let outcome = dispatch
            .submit(port_result("res-c1", "cell-1", "c1"))
            .unwrap();
        match outcome {
            RouteOutcome::Committed { revision, .. } => {
                // the terminal appended at seq 3 → new durable head.
                assert_eq!(revision, Seq::new(3));
            }
            other => panic!("expected Committed, got {other:?}"),
        }

        let verify = db::open(&db_path).unwrap();
        assert_eq!(head_seq(&verify, "cell-1"), 3);
    }
}
