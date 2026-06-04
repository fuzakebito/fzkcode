//! Outbox runner: at-least-once delivery + redelivery via stub.
//!
//! The runner is the synchronous delivery layer for durable outbox intents. It
//! reads only rows that are still `pending`, reconstructs the owning Cell and the
//! original `OpenPortMeta` from committed `event_log` bytes, executes the intent
//! through the deterministic [`StubExecutor`], routes the resulting correlated
//! `Command` through [`Dispatch::submit`], and only then terminally updates the
//! outbox row.
//!
//! This is intentionally at-least-once rather than exactly-once: if the process
//! stops after the result command commits but before the outbox row is marked, a
//! later pass sees the still-pending intent and re-drives it. The inbound idempotency
//! key or terminal-once routing absorbs that redelivery; the delivery classification
//! below then moves the outbox row out of `pending` so it cannot loop forever.

use core::decision::RejectReason;
use core::event::{decode_event, DecodeError};
use core::ids::{CellId, CorrelationId, SchemaVersion, Seq};
use core::port::OpenPortMeta;

use rusqlite::Connection;

use crate::dispatch::{Dispatch, DispatchError, RouteOutcome};
use crate::executor_stub::StubExecutor;
use crate::outbox;

/// Counts from one drain pass.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct RunSummary {
    /// Number of pending intents read at the start of the pass.
    pub scanned: usize,
    /// Number of rows moved to `delivered` in this pass.
    pub delivered: usize,
    /// Number of rows moved to `quarantined` in this pass.
    pub quarantined: usize,
}

/// Drains durable outbox intents through the deterministic stub executor.
pub struct OutboxRunner {
    conn: Connection,
    dispatch: Dispatch,
    executor: StubExecutor,
}

impl OutboxRunner {
    /// Build a runner from its durable outbox/log connection, dispatch handle, and
    /// deterministic executor.
    #[must_use]
    pub fn new(conn: Connection, dispatch: Dispatch, executor: StubExecutor) -> Self {
        Self {
            conn,
            dispatch,
            executor,
        }
    }

    /// Drain the currently-pending outbox rows once.
    ///
    /// Rows that route to durable success, duplicate replay, or known-terminal
    /// redelivery absorption become `delivered`. Rows that cannot produce an
    /// absorbable result become `quarantined`. A dispatch or SQLite failure is
    /// returned without pre-marking the row, preserving at-least-once retry.
    ///
    /// # Errors
    /// Returns [`RunnerError`] if reading pending rows, reconstructing committed log
    /// metadata, dispatching a result command, or terminally updating the outbox
    /// status fails.
    pub fn run_once(&self) -> Result<RunSummary, RunnerError> {
        let intents = outbox::pending(&self.conn).map_err(RunnerError::Sql)?;
        let mut summary = RunSummary {
            scanned: intents.len(),
            ..RunSummary::default()
        };

        for intent in intents {
            match self.resolve_open_port(&intent.correlation_id)? {
                Some(port) => {
                    let cmd = self.executor.execute(&port.cell_id, &intent, &port.meta);
                    let outcome = self.dispatch.submit(cmd).map_err(RunnerError::Dispatch)?;
                    match classify_outcome(&outcome) {
                        DeliveryDisposition::Delivered => {
                            outbox::mark_delivered(&self.conn, &intent.intent_id)
                                .map_err(RunnerError::Sql)?;
                            summary.delivered += 1;
                        }
                        DeliveryDisposition::Quarantined { reason } => {
                            outbox::mark_quarantined(&self.conn, &intent.intent_id, reason)
                                .map_err(RunnerError::Sql)?;
                            summary.quarantined += 1;
                        }
                    }
                }
                None => {
                    outbox::mark_quarantined(
                        &self.conn,
                        &intent.intent_id,
                        "missing PortOpened metadata for correlation",
                    )
                    .map_err(RunnerError::Sql)?;
                    summary.quarantined += 1;
                }
            }
        }

        Ok(summary)
    }

    /// Find the Cell and original open-port metadata for an intent's correlation.
    ///
    /// `PortProjection::open_meta` intentionally reports metadata only while a port
    /// is still open. Redelivery can happen after the port is already terminal, so
    /// the runner scans the durable log for the original `PortOpened` event and
    /// projects [`OpenPortMeta`] directly from that payload. Event bytes are decoded
    /// through the public core codec; no Event constructor is widened.
    fn resolve_open_port(
        &self,
        correlation_id: &CorrelationId,
    ) -> Result<Option<ResolvedPort>, RunnerError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT cell_id, seq, schema_version, payload FROM event_log \
                 ORDER BY cell_id ASC, seq ASC",
            )
            .map_err(RunnerError::Sql)?;
        let mut rows = stmt.query([]).map_err(RunnerError::Sql)?;

        while let Some(row) = rows.next().map_err(RunnerError::Sql)? {
            let cell_id = CellId::new(row.get::<_, String>(0).map_err(RunnerError::Sql)?);
            let raw_seq = row.get::<_, i64>(1).map_err(RunnerError::Sql)?;
            let seq = seq_from_i64(raw_seq, 1)?;
            let raw_schema_version = row.get::<_, i64>(2).map_err(RunnerError::Sql)?;
            let schema_version = schema_version_from_i64(raw_schema_version, 2)?;
            let payload: Vec<u8> = row.get(3).map_err(RunnerError::Sql)?;
            let event =
                decode_event(schema_version, &payload).map_err(|source| RunnerError::Decode {
                    cell_id: cell_id.clone(),
                    seq,
                    source,
                })?;

            if let Some(opened) = event.port_opened() {
                if &opened.correlation_id == correlation_id {
                    return Ok(Some(ResolvedPort {
                        cell_id,
                        meta: OpenPortMeta::from(opened),
                    }));
                }
            }
        }

        Ok(None)
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
struct ResolvedPort {
    cell_id: CellId,
    meta: OpenPortMeta,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DeliveryDisposition {
    Delivered,
    Quarantined { reason: &'static str },
}

fn classify_outcome(outcome: &RouteOutcome) -> DeliveryDisposition {
    match outcome {
        RouteOutcome::Committed { .. } | RouteOutcome::Duplicate { .. } => {
            DeliveryDisposition::Delivered
        }
        RouteOutcome::Rejected {
            reason: RejectReason::TerminalAlreadyClosed,
        } => DeliveryDisposition::Delivered,
        RouteOutcome::Rejected { reason } => DeliveryDisposition::Quarantined {
            reason: reject_reason_text(*reason),
        },
        RouteOutcome::Unknown => DeliveryDisposition::Quarantined {
            reason: "unknown correlation",
        },
        RouteOutcome::NoOp => DeliveryDisposition::Quarantined {
            reason: "result command had no effect",
        },
    }
}

fn reject_reason_text(reason: RejectReason) -> &'static str {
    match reason {
        RejectReason::IllegalTransition => "rejected: illegal transition",
        RejectReason::DuplicateConflict => "rejected: duplicate conflict",
        RejectReason::UnauthorizedResponder => "rejected: unauthorized responder",
        RejectReason::StaleEpoch => "rejected: stale epoch",
        RejectReason::StaleTurn => "rejected: stale turn",
        RejectReason::TerminalAlreadyClosed => "rejected: terminal already closed",
        RejectReason::DuplicateTurnOutput => "rejected: duplicate turn output",
        RejectReason::MalformedPayload => "rejected: malformed payload",
    }
}

fn seq_from_i64(raw: i64, column: usize) -> Result<Seq, RunnerError> {
    u64::try_from(raw)
        .map(Seq::new)
        .map_err(|_| RunnerError::Sql(rusqlite::Error::IntegralValueOutOfRange(column, raw)))
}

fn schema_version_from_i64(raw: i64, column: usize) -> Result<SchemaVersion, RunnerError> {
    u32::try_from(raw)
        .map(SchemaVersion::new)
        .map_err(|_| RunnerError::Sql(rusqlite::Error::IntegralValueOutOfRange(column, raw)))
}

/// A failure during one runner pass.
#[derive(Debug)]
pub enum RunnerError {
    /// SQLite failure while reading durable state or updating outbox status.
    Sql(rusqlite::Error),
    /// A persisted event row could not be decoded while reconstructing port metadata.
    Decode {
        /// Cell whose log contained the unreadable row.
        cell_id: CellId,
        /// Sequence number of the unreadable row.
        seq: Seq,
        /// Core event codec error.
        source: DecodeError,
    },
    /// Dispatch failed before returning a durable or classified routing outcome.
    Dispatch(DispatchError),
}

impl std::fmt::Display for RunnerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunnerError::Sql(e) => write!(f, "runner sql error: {e}"),
            RunnerError::Decode {
                cell_id,
                seq,
                source,
            } => write!(
                f,
                "failed to decode event at {}:{} while resolving outbox intent: {source}",
                cell_id.as_str(),
                seq.get()
            ),
            RunnerError::Dispatch(e) => write!(f, "runner dispatch error: {e}"),
        }
    }
}

impl std::error::Error for RunnerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RunnerError::Sql(e) => Some(e),
            RunnerError::Decode { source, .. } => Some(source),
            RunnerError::Dispatch(e) => Some(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use crate::writer::Writer;
    use core::event::Event;
    use core::ids::{Epoch, ExecutorId, IdempotencyKey, IntentId, LogicalPortId, Turn};
    use core::message::{Destination, Intent, IntentPayload};
    use rusqlite::params;
    use tempfile::tempdir;

    const SCHEMA: u32 = 1;
    const TAG_TURN_STARTED: u8 = 1;
    const TAG_PORT_OPENED: u8 = 4;
    const TAG_PORT_SUCCEEDED: u8 = 5;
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
        put_str(&mut b, "port-idem");
        b
    }

    fn terminal_bytes(tag: u8, corr: &str) -> Vec<u8> {
        let mut b = Vec::new();
        put_u32(&mut b, SCHEMA);
        b.push(tag);
        put_str(&mut b, corr);
        b
    }

    fn port_succeeded_bytes(corr: &str) -> Vec<u8> {
        terminal_bytes(TAG_PORT_SUCCEEDED, corr)
    }

    fn port_failed_bytes(corr: &str) -> Vec<u8> {
        terminal_bytes(TAG_PORT_FAILED, corr)
    }

    struct Harness {
        _dir: tempfile::TempDir,
        db_path: std::path::PathBuf,
        writer: Writer,
    }

    impl Harness {
        fn new() -> Self {
            let dir = tempdir().unwrap();
            let db_path = dir.path().join("fzk.db");
            let lock_path = dir.path().join("fzk.lock");
            let writer = Writer::start(&db_path, &lock_path).unwrap();
            Self {
                _dir: dir,
                db_path,
                writer,
            }
        }

        fn conn(&self) -> Connection {
            db::open(&self.db_path).unwrap()
        }

        fn runner(&self) -> OutboxRunner {
            let conn = self.conn();
            let reader = self.conn();
            let dispatch = Dispatch::new(&self.writer, reader).unwrap();
            let executor = StubExecutor::new(ExecutorId::from_static("exec"));
            OutboxRunner::new(conn, dispatch, executor)
        }
    }

    fn intent(intent_id: &str, idem: &str, corr: &str) -> Intent {
        Intent {
            intent_id: IntentId::new(intent_id.to_owned()),
            destination: Destination::Executor(ExecutorId::from_static("exec")),
            correlation_id: CorrelationId::new(corr.to_owned()),
            idempotency_key: IdempotencyKey::new(idem.to_owned()),
            payload: IntentPayload::Echo {
                message: format!("echo:{corr}"),
            },
        }
    }

    fn seed_event(conn: &Connection, cell: &str, seq: i64, payload: &[u8]) {
        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params![cell, seq, i64::from(SCHEMA), payload],
        )
        .unwrap();
    }

    fn seed_open(conn: &Connection, cell: &str, corr: &str) {
        seed_event(conn, cell, 1, &turn_started_bytes(1));
        seed_event(conn, cell, 2, &port_opened_bytes(corr, 1, 0));
    }

    fn enqueue(conn: &Connection, intent: &Intent) {
        outbox::enqueue(conn, std::slice::from_ref(intent)).unwrap();
    }

    fn status(conn: &Connection, intent_id: &IntentId) -> String {
        conn.query_row(
            "SELECT status FROM outbox WHERE intent_id = ?1",
            params![intent_id.as_str()],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn pending_count(conn: &Connection) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM outbox WHERE status = 'pending'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn inbox_count(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM inbox", [], |row| row.get(0))
            .unwrap()
    }

    fn all_events(conn: &Connection, cell: &str) -> Vec<Event> {
        let mut stmt = conn
            .prepare(
                "SELECT schema_version, payload FROM event_log \
                 WHERE cell_id = ?1 ORDER BY seq ASC",
            )
            .unwrap();
        let rows = stmt
            .query_map(params![cell], |row| {
                let schema = SchemaVersion::new(row.get::<_, i64>(0)? as u32);
                let payload: Vec<u8> = row.get(1)?;
                Ok(decode_event(schema, &payload).unwrap())
            })
            .unwrap();

        rows.collect::<Result<Vec<_>, _>>().unwrap()
    }

    fn terminal_count(conn: &Connection, cell: &str, corr: &str) -> usize {
        let correlation = CorrelationId::new(corr.to_owned());
        all_events(conn, cell)
            .into_iter()
            .filter(|event| event.correlation_id() == Some(&correlation) && event.is_terminal())
            .count()
    }

    fn open_meta() -> OpenPortMeta {
        OpenPortMeta {
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: core::port::AllowedResponder::Executor(ExecutorId::from_static(
                "exec",
            )),
            epoch: Epoch::ZERO,
            parent_turn: Turn::new(1),
        }
    }

    #[test]
    fn classification_table_matches_delivery_contract() {
        assert_eq!(
            classify_outcome(&RouteOutcome::Committed {
                revision: Seq::new(1),
                result_seq_start: Seq::new(1),
                result_seq_end: Seq::new(1),
            }),
            DeliveryDisposition::Delivered
        );
        assert_eq!(
            classify_outcome(&RouteOutcome::Rejected {
                reason: RejectReason::TerminalAlreadyClosed,
            }),
            DeliveryDisposition::Delivered
        );
        assert_eq!(
            classify_outcome(&RouteOutcome::Rejected {
                reason: RejectReason::UnauthorizedResponder,
            }),
            DeliveryDisposition::Quarantined {
                reason: "rejected: unauthorized responder",
            }
        );
        assert_eq!(
            classify_outcome(&RouteOutcome::Unknown),
            DeliveryDisposition::Quarantined {
                reason: "unknown correlation",
            }
        );
    }

    #[test]
    fn redeliver_absorbed() {
        let h = Harness::new();
        let seed = h.conn();
        seed_open(&seed, "cell-1", "c1");
        seed_event(&seed, "cell-1", 3, &port_failed_bytes("c1"));

        let pending = intent("intent-1", "idem-redeliver", "c1");
        enqueue(&seed, &pending);
        drop(seed);

        let summary = h.runner().run_once().unwrap();
        assert_eq!(
            summary,
            RunSummary {
                scanned: 1,
                delivered: 1,
                quarantined: 0,
            }
        );

        let verify = h.conn();
        assert_eq!(status(&verify, &pending.intent_id), "delivered");
        assert_eq!(pending_count(&verify), 0);
        assert_eq!(terminal_count(&verify, "cell-1", "c1"), 1);
        assert_eq!(
            inbox_count(&verify),
            1,
            "known-terminal result reached decide"
        );
    }

    #[test]
    fn quarantine_unknown() {
        let h = Harness::new();
        let seed = h.conn();
        seed_open(&seed, "cell-1", "known");
        let pending = intent("intent-unknown", "idem-unknown", "ghost");
        enqueue(&seed, &pending);
        drop(seed);

        let first = h.runner().run_once().unwrap();
        assert_eq!(
            first,
            RunSummary {
                scanned: 1,
                delivered: 0,
                quarantined: 1,
            }
        );

        let second = h.runner().run_once().unwrap();
        assert_eq!(second.scanned, 0, "quarantined rows are not re-driven");

        let verify = h.conn();
        assert_eq!(status(&verify, &pending.intent_id), "quarantined");
        assert_eq!(pending_count(&verify), 0);
        assert_eq!(
            inbox_count(&verify),
            0,
            "unknown correlation is not dispatched"
        );
    }

    #[test]
    fn no_redeliver_delivered() {
        let h = Harness::new();
        let seed = h.conn();
        seed_open(&seed, "cell-1", "c1");
        let pending = intent("intent-1", "idem-delivered", "c1");
        enqueue(&seed, &pending);
        drop(seed);

        let first = h.runner().run_once().unwrap();
        assert_eq!(
            first,
            RunSummary {
                scanned: 1,
                delivered: 1,
                quarantined: 0,
            }
        );

        let second = h.runner().run_once().unwrap();
        assert_eq!(second.scanned, 0, "delivered rows are not re-driven");

        let verify = h.conn();
        assert_eq!(status(&verify, &pending.intent_id), "delivered");
        assert_eq!(pending_count(&verify), 0);
        assert_eq!(terminal_count(&verify, "cell-1", "c1"), 1);
    }

    #[test]
    fn resolves_original_meta_after_port_is_terminal() {
        let h = Harness::new();
        let seed = h.conn();
        seed_open(&seed, "cell-1", "c1");
        seed_event(&seed, "cell-1", 3, &port_succeeded_bytes("c1"));
        drop(seed);

        let resolved = h
            .runner()
            .resolve_open_port(&CorrelationId::from_static("c1"))
            .unwrap();
        assert_eq!(
            resolved,
            Some(ResolvedPort {
                cell_id: CellId::from_static("cell-1"),
                meta: open_meta(),
            })
        );
    }
}
