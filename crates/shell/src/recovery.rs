//! Crash recovery: WAL replay -> per-Cell fold -> re-drive outbox (T24).
//!
//! [`recover`] is the startup path that brings a fresh process back to a
//! consistent view of a database that a previous process may have crashed
//! against. It does NOT re-decide anything: every durable mutation already
//! happened (or atomically did not), so recovery only *reads* the committed log
//! and *reconciles* the operational outbox ledger.
//!
//! ## Three phases
//!
//! 1. **WAL auto-recovery (implicit).** SQLite rolls the write-ahead log forward
//!    on the first connection open, so a transaction that reached `COMMIT` is
//!    durable and one that was killed mid-`BEGIN IMMEDIATE` (T20) left ZERO
//!    partial rows. Recovery therefore always observes a consistent prefix of
//!    each Cell's log; it never has to undo a half-written command.
//!
//! 2. **Per-Cell checked fold.** For every `cell_id` present in `event_log`,
//!    [`store::load_cell`] decodes each row via [`core::event::decode_event`] and
//!    folds it with [`core::evolve::fold_checked`] — the CHECKED replay. A
//!    gapped, corrupt, or structurally-impossible on-disk log surfaces as a
//!    [`RecoveryError::Load`] (carrying the [`store::LoadError`], including a
//!    `fold_checked` [`ReplayError`](core::evolve::ReplayError)) instead of a
//!    silently-wrong `State`. The rebuilt states are returned as a deterministic
//!    `BTreeMap<CellId, State>`. The decoded events are *also* folded into a
//!    [`PortProjection`](core::projection) routing read-model used by phase 3.
//!
//! 3. **Outbox reconciliation, then re-drive.** Each still-`pending` outbox row
//!    is inspected against the rebuilt projections (review item 1):
//!    - if its correlation is already **terminal** (the executor result was
//!      durably committed before the crash, the port closed), the row is marked
//!      [`delivered`](outbox::mark_delivered) DIRECTLY — the effect is already in
//!      the log, so re-driving would only produce an absorbable
//!      `TerminalAlreadyClosed`; we skip the executor round-trip entirely (CP3);
//!    - otherwise (correlation still open, or the result was never committed) the
//!      row is left pending and re-driven through the T23 [`OutboxRunner`] (CP2).
//!
//!    Because the terminal rows are reconciled out of `pending` *before*
//!    [`OutboxRunner::run_once`] runs, the runner never re-executes them. Every
//!    pending row thus reaches a terminal `delivered`/`quarantined` status and the
//!    outbox can never loop.

use std::collections::BTreeMap;

use core::event::{decode_event, DecodeError, Event};
use core::ids::{CellId, CorrelationId, SchemaVersion, Seq};
use core::projection::{port_projection_for_cell, PortProjection};
use core::state::State;

use rusqlite::{params, Connection};

use crate::outbox;
use crate::runner::{OutboxRunner, RunSummary, RunnerError};
use crate::store::{self, LoadError};

/// The consistent world rebuilt by [`recover`].
///
/// `cells` is each Cell's folded [`State`] as of the committed log at recovery
/// start (the consistent prefix; CP1's "pre-command state"). `reconciled_terminal`
/// counts pending outbox rows whose correlation was already terminal and were
/// marked `delivered` directly WITHOUT re-invoking the executor (CP3). `redriven`
/// is the [`RunSummary`] of re-driving the remaining still-pending rows through the
/// runner (CP2 / quarantine).
///
/// Note: `cells` reflects the log *before* any phase-3 re-drive. Re-driving an open
/// correlation appends a fresh terminal through the writer, advancing that Cell's
/// durable log past the snapshot here; a consumer wanting the post-re-drive state
/// reloads it via [`store::load_cell`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RecoveredWorld {
    /// Each Cell's checked-folded state from the committed log at recovery start.
    pub cells: BTreeMap<CellId, State>,
    /// How many pending outbox rows were reconciled straight to `delivered`
    /// because their correlation was already terminal (no executor round-trip).
    pub reconciled_terminal: usize,
    /// The outcome of re-driving the remaining still-pending rows through the
    /// runner.
    pub redriven: RunSummary,
}

/// A failure during crash recovery.
#[derive(Debug)]
pub enum RecoveryError {
    /// A Cell's persisted log could not be checked-folded: it is gapped, corrupt,
    /// or structurally impossible. Carries the [`store::LoadError`] (which includes
    /// a `fold_checked` [`ReplayError`](core::evolve::ReplayError) for an
    /// impossible log) — recovery surfaces it rather than silently no-op-ing.
    Load(LoadError),
    /// A persisted event row could not be decoded while rebuilding the routing
    /// projection for outbox reconciliation.
    Decode {
        /// The Cell whose log held the unreadable row.
        cell_id: CellId,
        /// The seq of the unreadable row.
        seq: Seq,
        /// The underlying core codec error.
        source: DecodeError,
    },
    /// An SQLite failure enumerating Cells, reading the outbox, or marking a row
    /// delivered.
    Sql(rusqlite::Error),
    /// Re-driving the remaining pending outbox rows through the runner failed.
    Runner(RunnerError),
}

impl std::fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecoveryError::Load(e) => write!(f, "recovery state-load error: {e}"),
            RecoveryError::Decode {
                cell_id,
                seq,
                source,
            } => write!(
                f,
                "failed to decode event at {}:{} while rebuilding routing projection: {source}",
                cell_id.as_str(),
                seq.get()
            ),
            RecoveryError::Sql(e) => write!(f, "recovery sql error: {e}"),
            RecoveryError::Runner(e) => write!(f, "recovery re-drive error: {e}"),
        }
    }
}

impl std::error::Error for RecoveryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RecoveryError::Load(e) => Some(e),
            RecoveryError::Decode { source, .. } => Some(source),
            RecoveryError::Sql(e) => Some(e),
            RecoveryError::Runner(e) => Some(e),
        }
    }
}

/// Recover a consistent world from the durable log and reconcile the outbox.
///
/// `conn` is recovery's own read/reconcile connection (used to enumerate Cells,
/// read the outbox, and mark reconciled rows delivered). `runner` is the T23
/// [`OutboxRunner`] used to re-drive the still-pending rows; it owns its own
/// connection, dispatch, and executor. With WAL these connections share the same
/// committed view, and recovery marks reconciled rows delivered (autocommit)
/// before calling the runner, so the runner never re-executes a reconciled row.
///
/// Recovery never re-decides committed events: phases 2 and 3 are pure reads plus
/// outbox-status updates.
///
/// # Errors
/// Returns [`RecoveryError::Load`] if a Cell's log is gapped/corrupt/impossible
/// (via `store::load_cell` / `fold_checked`), [`RecoveryError::Decode`] if a row
/// cannot be decoded for the routing projection, [`RecoveryError::Sql`] for an
/// SQLite failure, and [`RecoveryError::Runner`] if the re-drive pass fails.
pub fn recover(conn: &Connection, runner: &OutboxRunner) -> Result<RecoveredWorld, RecoveryError> {
    // Phase 2: rebuild each Cell's checked state + routing projection from the
    // committed log. `store::load_cell` is the checked path that surfaces a
    // gapped/corrupt/impossible log as an error instead of a wrong state.
    let mut cells: BTreeMap<CellId, State> = BTreeMap::new();
    let mut projections: BTreeMap<CellId, PortProjection> = BTreeMap::new();
    for cell_id in distinct_cells(conn)? {
        let state = store::load_cell(conn, &cell_id).map_err(RecoveryError::Load)?;
        let events = load_cell_events(conn, &cell_id)?;
        let projection = port_projection_for_cell(&cell_id, &events);
        cells.insert(cell_id.clone(), state);
        projections.insert(cell_id, projection);
    }

    // Phase 3a: reconcile already-terminal pending rows directly to delivered,
    // WITHOUT re-invoking the executor (the effect is already in the log).
    let pending = outbox::pending(conn).map_err(RecoveryError::Sql)?;
    let mut reconciled_terminal = 0usize;
    for intent in &pending {
        if correlation_is_terminal(&projections, &intent.correlation_id) {
            outbox::mark_delivered(conn, &intent.intent_id).map_err(RecoveryError::Sql)?;
            reconciled_terminal += 1;
        }
    }

    // Phase 3b: re-drive the remaining still-pending rows through the T23 runner.
    // The reconciled rows are no longer `pending`, so the runner never re-executes
    // them; the rest are absorbed/quarantined by the runner's classification.
    let redriven = runner.run_once().map_err(RecoveryError::Runner)?;

    Ok(RecoveredWorld {
        cells,
        reconciled_terminal,
        redriven,
    })
}

/// Return whether `correlation_id` is already terminal in any rebuilt projection.
///
/// Correlation ids are globally unique in a correct pipeline, so at most one Cell's
/// projection knows a given correlation; a terminal there means the result was
/// applied (port closed) before the crash.
fn correlation_is_terminal(
    projections: &BTreeMap<CellId, PortProjection>,
    correlation_id: &CorrelationId,
) -> bool {
    projections
        .values()
        .any(|projection| projection.is_terminal(correlation_id))
}

/// Enumerate the distinct `cell_id`s present in `event_log`, in deterministic
/// order.
fn distinct_cells(conn: &Connection) -> Result<Vec<CellId>, RecoveryError> {
    let mut stmt = conn
        .prepare("SELECT DISTINCT cell_id FROM event_log ORDER BY cell_id ASC")
        .map_err(RecoveryError::Sql)?;
    let mut rows = stmt.query([]).map_err(RecoveryError::Sql)?;

    let mut cells = Vec::new();
    while let Some(row) = rows.next().map_err(RecoveryError::Sql)? {
        let cell_id = CellId::new(row.get::<_, String>(0).map_err(RecoveryError::Sql)?);
        cells.push(cell_id);
    }
    Ok(cells)
}

/// Read and decode a Cell's committed `event_log` rows in seq order, for folding
/// into the routing projection. This is a READ path: the reconstructed events
/// carry no append capability (they cannot be wrapped into a `DecidedBatch`), so
/// folding them never touches the write boundary (invariant W). Numeric DB columns
/// are converted with checked `try_from` (never a silently-wrapping `as` cast); an
/// out-of-range value is surfaced as a corrupt-row SQL error.
fn load_cell_events(conn: &Connection, cell_id: &CellId) -> Result<Vec<Event>, RecoveryError> {
    let mut stmt = conn
        .prepare(
            "SELECT seq, schema_version, payload FROM event_log \
             WHERE cell_id = ?1 ORDER BY seq ASC",
        )
        .map_err(RecoveryError::Sql)?;
    let mut rows = stmt
        .query(params![cell_id.as_str()])
        .map_err(RecoveryError::Sql)?;

    let mut events: Vec<Event> = Vec::new();
    while let Some(row) = rows.next().map_err(RecoveryError::Sql)? {
        let raw_seq = row.get::<_, i64>(0).map_err(RecoveryError::Sql)?;
        let seq = u64::try_from(raw_seq).map(Seq::new).map_err(|_| {
            RecoveryError::Sql(rusqlite::Error::IntegralValueOutOfRange(0, raw_seq))
        })?;
        let raw_schema_version = row.get::<_, i64>(1).map_err(RecoveryError::Sql)?;
        let schema_version = u32::try_from(raw_schema_version)
            .map(SchemaVersion::new)
            .map_err(|_| {
                RecoveryError::Sql(rusqlite::Error::IntegralValueOutOfRange(
                    1,
                    raw_schema_version,
                ))
            })?;
        let payload: Vec<u8> = row.get(2).map_err(RecoveryError::Sql)?;
        let event =
            decode_event(schema_version, &payload).map_err(|source| RecoveryError::Decode {
                cell_id: cell_id.clone(),
                seq,
                source,
            })?;
        events.push(event);
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use crate::dispatch::Dispatch;
    use crate::executor_stub::StubExecutor;
    use crate::writer::{CommandAck, Writer};
    use core::ids::{CmdId, ExecutorId, IdempotencyKey, IntentId, Turn};
    use core::message::{Command, CommandPayload, Destination, Intent, IntentPayload};
    use tempfile::tempdir;

    // ---- canonical event byte builders ------------------------------------
    //
    // The MVP command vocabulary opens no ports (T20 caveat), so a recovery test
    // cannot reach an open/terminal correlation by submitting commands. We use the
    // allowed replay seam (as the dispatch/runner tests do): hand-build canonical
    // event bytes (the format `decode_event` reads) and INSERT them as `event_log`
    // rows. Recovery then decodes them through the public codec — no fresh `Event`
    // is ever forged.

    const SCHEMA: u32 = 1;
    const TAG_TURN_STARTED: u8 = 1;
    const TAG_PORT_OPENED: u8 = 4;
    const TAG_PORT_SUCCEEDED: u8 = 5;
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

    fn port_succeeded_bytes(corr: &str) -> Vec<u8> {
        let mut b = Vec::new();
        put_u32(&mut b, SCHEMA);
        b.push(TAG_PORT_SUCCEEDED);
        put_str(&mut b, corr);
        b
    }

    // ---- harness ----------------------------------------------------------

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

    fn cell(id: &str) -> CellId {
        CellId::new(id.to_owned())
    }

    fn seed_event(conn: &Connection, cell: &str, seq: i64, payload: &[u8]) {
        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params![cell, seq, i64::from(SCHEMA), payload],
        )
        .unwrap();
    }

    /// Seed an OPEN port `corr` on `cell`: TurnStarted(1) at seq 1, PortOpened at
    /// seq 2 (executor responder, turn 1, epoch 0).
    fn seed_open(conn: &Connection, cell: &str, corr: &str) {
        seed_event(conn, cell, 1, &turn_started_bytes(1));
        seed_event(conn, cell, 2, &port_opened_bytes(corr, 1, 0));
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

    fn enqueue(conn: &Connection, intent: &Intent) {
        outbox::enqueue(conn, std::slice::from_ref(intent)).unwrap();
    }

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

    fn outbox_count(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM outbox", [], |row| row.get(0))
            .unwrap()
    }

    fn inbox_count(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM inbox", [], |row| row.get(0))
            .unwrap()
    }

    fn cell_event_count(conn: &Connection, cell: &str) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM event_log WHERE cell_id = ?1",
            params![cell],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn terminal_count(conn: &Connection, cell: &str, corr: &str) -> usize {
        let correlation = CorrelationId::new(corr.to_owned());
        let mut stmt = conn
            .prepare(
                "SELECT schema_version, payload FROM event_log \
                 WHERE cell_id = ?1 ORDER BY seq ASC",
            )
            .unwrap();
        let events = stmt
            .query_map(params![cell], |row| {
                let schema = SchemaVersion::new(row.get::<_, i64>(0)? as u32);
                let payload: Vec<u8> = row.get(1)?;
                Ok(decode_event(schema, &payload).unwrap())
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        events
            .into_iter()
            .filter(|event| event.correlation_id() == Some(&correlation) && event.is_terminal())
            .count()
    }

    // ---- CP1: mid-transaction crash rolls back to a consistent prefix ------

    #[test]
    fn cp1_mid_txn_crash_rolls_back_to_consistent_prefix() {
        let h = Harness::new();

        // Consistent prefix: a committed StartTurn (seq 1) via the real writer.
        let ack = h.writer.submit(start_turn("cmd-1", "cell-1")).unwrap();
        assert!(matches!(ack, CommandAck::Committed { .. }));

        // Simulate a crash mid-transaction for a SECOND command: stage partial rows
        // in an explicit transaction on a separate connection, then ROLLBACK before
        // COMMIT (the "crash"). Nothing from this txn must survive.
        let crashed = h.conn();
        crashed.execute_batch("BEGIN IMMEDIATE").unwrap();
        crashed
            .execute(
                "INSERT INTO event_log (cell_id, seq, schema_version, payload) \
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    "cell-1",
                    2_i64,
                    i64::from(SCHEMA),
                    port_opened_bytes("c1", 1, 0)
                ],
            )
            .unwrap();
        crashed
            .execute(
                "INSERT INTO outbox (intent_id, idempotency_key, status, payload) \
                 VALUES (?1, ?2, 'pending', ?3)",
                params!["partial-intent", "partial-idem", Option::<Vec<u8>>::None],
            )
            .unwrap();
        crashed.execute_batch("ROLLBACK").unwrap();
        drop(crashed);

        // Recover: the rolled-back partial rows are gone; the prefix is consistent.
        let recovery_conn = h.conn();
        let runner = h.runner();
        let world = recover(&recovery_conn, &runner).unwrap();

        // Folded state == the pre-(crashed-command) consistent prefix.
        assert_eq!(
            world.cells.get(&cell("cell-1")),
            Some(&State::Generating {
                turn: Turn::new(1),
                output_emitted: false,
            })
        );
        assert_eq!(world.reconciled_terminal, 0);
        assert_eq!(world.redriven, RunSummary::default());

        // Zero partial rows anywhere: only the committed prefix survives.
        let verify = h.conn();
        assert_eq!(
            cell_event_count(&verify, "cell-1"),
            1,
            "partial event_log row rolled back"
        );
        assert_eq!(outbox_count(&verify), 0, "partial outbox row rolled back");
        assert_eq!(
            inbox_count(&verify),
            1,
            "only the committed command's inbox row"
        );
    }

    // ---- CP2: open pending is re-driven into exactly one terminal ----------

    #[test]
    fn cp2_open_pending_is_redriven_to_one_terminal() {
        let h = Harness::new();

        // Crash after COMMIT but before runner pickup: the port is still OPEN (the
        // executor result was never produced/committed), and a pending outbox row
        // names its correlation.
        let seed = h.conn();
        seed_open(&seed, "cell-1", "c1");
        let pending = intent("intent-c1", "idem-c1", "c1");
        enqueue(&seed, &pending);
        drop(seed);

        let recovery_conn = h.conn();
        let runner = h.runner();
        let world = recover(&recovery_conn, &runner).unwrap();

        // Not reconciled (still open); re-driven by the runner into one terminal.
        assert_eq!(world.reconciled_terminal, 0);
        assert_eq!(
            world.redriven,
            RunSummary {
                scanned: 1,
                delivered: 1,
                quarantined: 0,
            }
        );
        // The rebuilt snapshot is the pre-re-drive open-port state.
        assert!(matches!(
            world.cells.get(&cell("cell-1")),
            Some(State::AwaitingPorts { .. })
        ));

        let verify = h.conn();
        assert_eq!(status(&verify, &pending.intent_id), "delivered");
        assert_eq!(pending_count(&verify), 0);
        assert_eq!(
            terminal_count(&verify, "cell-1", "c1"),
            1,
            "exactly one terminal after re-drive"
        );
    }

    // ---- CP3: terminal pending is reconciled directly, no executor ---------

    #[test]
    fn cp3_reconcile_terminal_pending_marks_delivered_without_executor() {
        let h = Harness::new();

        // Crash after the executor result was durably committed (port now terminal)
        // but before `mark_delivered`: the log holds the terminal, yet the outbox
        // row is still pending.
        let seed = h.conn();
        seed_open(&seed, "cell-1", "c1");
        seed_event(&seed, "cell-1", 3, &port_succeeded_bytes("c1"));
        let pending = intent("intent-c1", "idem-c1", "c1");
        enqueue(&seed, &pending);
        drop(seed);

        let inbox_before = {
            let v = h.conn();
            inbox_count(&v)
        };

        let recovery_conn = h.conn();
        let runner = h.runner();
        let world = recover(&recovery_conn, &runner).unwrap();

        // Reconciled directly: the terminal pending row -> delivered, and the runner
        // scanned ZERO pending rows (the row was already reconciled out of pending),
        // proving the executor was NOT re-invoked.
        assert_eq!(world.reconciled_terminal, 1);
        assert_eq!(world.redriven, RunSummary::default());

        let verify = h.conn();
        assert_eq!(status(&verify, &pending.intent_id), "delivered");
        assert_eq!(pending_count(&verify), 0);
        assert_eq!(
            terminal_count(&verify, "cell-1", "c1"),
            1,
            "no second terminal: the executor was not re-invoked"
        );
        assert_eq!(
            inbox_count(&verify),
            inbox_before,
            "no new result command was dispatched (executor not re-invoked)"
        );
    }

    // ---- corrupt log: structurally impossible -> ReplayError ---------------

    #[test]
    fn corrupt_log_rejected_with_replay_error() {
        let h = Harness::new();

        // Decodable but structurally impossible: a terminal for a never-opened
        // correlation (with an active turn) -> fold_checked UnknownTerminalCorrelation.
        let seed = h.conn();
        seed_event(&seed, "cell-1", 1, &turn_started_bytes(1));
        seed_event(&seed, "cell-1", 2, &port_succeeded_bytes("ghost"));
        drop(seed);

        let recovery_conn = h.conn();
        let runner = h.runner();
        let err = recover(&recovery_conn, &runner).unwrap_err();
        assert!(
            matches!(err, RecoveryError::Load(LoadError::Replay(_))),
            "corrupt log must surface a fold_checked ReplayError, got {err:?}"
        );
    }

    // ---- gapped log: non-contiguous seqs -> Gap ----------------------------

    #[test]
    fn gapped_log_rejected() {
        let h = Harness::new();

        // seq 1 then seq 3 (gap at seq 2).
        let seed = h.conn();
        seed_event(&seed, "cell-1", 1, &turn_started_bytes(1));
        seed_event(&seed, "cell-1", 3, &turn_started_bytes(1));
        drop(seed);

        let recovery_conn = h.conn();
        let runner = h.runner();
        let err = recover(&recovery_conn, &runner).unwrap_err();
        assert!(
            matches!(
                err,
                RecoveryError::Load(LoadError::Gap { expected, found })
                    if expected == Seq::new(2) && found == Seq::new(3)
            ),
            "gapped log must surface LoadError::Gap, got {err:?}"
        );
    }

    // ---- empty database recovers to an empty world -------------------------

    #[test]
    fn empty_database_recovers_empty_world() {
        let h = Harness::new();
        let recovery_conn = h.conn();
        let runner = h.runner();
        let world = recover(&recovery_conn, &runner).unwrap();
        assert!(world.cells.is_empty());
        assert_eq!(world.reconciled_terminal, 0);
        assert_eq!(world.redriven, RunSummary::default());
    }

    // ---- never-opened pending correlation is quarantined by the runner -----

    #[test]
    fn unknown_pending_correlation_is_quarantined() {
        let h = Harness::new();

        // cell-1 opened c1 but never "ghost"; a pending outbox row names "ghost".
        let seed = h.conn();
        seed_open(&seed, "cell-1", "c1");
        let pending = intent("intent-ghost", "idem-ghost", "ghost");
        enqueue(&seed, &pending);
        drop(seed);

        let recovery_conn = h.conn();
        let runner = h.runner();
        let world = recover(&recovery_conn, &runner).unwrap();

        // Not terminal (never opened) -> not reconciled; the runner quarantines it.
        assert_eq!(world.reconciled_terminal, 0);
        assert_eq!(
            world.redriven,
            RunSummary {
                scanned: 1,
                delivered: 0,
                quarantined: 1,
            }
        );

        let verify = h.conn();
        assert_eq!(status(&verify, &pending.intent_id), "quarantined");
        assert_eq!(pending_count(&verify), 0);
    }
}
