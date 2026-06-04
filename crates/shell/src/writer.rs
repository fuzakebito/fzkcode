//! Single writer thread: one Command = one SQLite transaction, flock-guarded.
//!
//! [`Writer`] owns the ONLY mutating `rusqlite::Connection` and runs it on ONE
//! dedicated thread. Jobs `(Command, Sender<CommandReply>)` arrive over a
//! `std::sync::mpsc` channel and are processed strictly serially, so there is no
//! shared mutable write path — no lock-wrapped shared state and no concurrent
//! runtime, just one synchronous writer. The current [`State`] cache lives entirely
//! on the writer thread.
//!
//! ## One Command = one transaction (precise ordering)
//!
//! Each command is processed inside a single `BEGIN IMMEDIATE … COMMIT`. The steps
//! stage rows that become durable atomically at `COMMIT`; any error rolls the whole
//! transaction back, so the `event_log`, `inbox`, and `outbox` writes commit
//! together or not at all:
//!
//! 1. [`inbox::classify`] — a `Duplicate` short-circuits and replays the recorded
//!    [`InboxOutcome`] (no new events); a `Conflict` calls [`inbox::record_conflict`]
//!    (appending the rejected attempt to the audit ledger, leaving the accepted
//!    `cmd_id` row UNTOUCHED) and surfaces `Reject(DuplicateConflict)` — this is the
//!    sole site that produces that reject code, `decide` is never consulted; `Fresh`
//!    continues.
//! 2. load the current [`State`] (from the writer-thread cache, falling back to
//!    [`store::load_cell`] / [`current_head`]);
//! 3. [`core::reducer::step`] → `{ decision, next_state }` (NO effects here);
//! 4. on `Commit(batch)`: [`store::append`] assigns each event its per-Cell `seq`;
//!    [`derive_effects`] runs on those **seq-assigned committed rows**
//!    (`AppendResult::rows`, never the pre-append batch) so intent ids carry the real
//!    `event_seq`; [`outbox::enqueue`] materializes the intents;
//! 5. [`inbox::record_outcome`] persists the `Commit`/`Reject`/`NoOp` decision (a
//!    `Conflict` was already audited in step 1 and never reaches here). Then `COMMIT`,
//!    the in-memory state cache advances, and the [`CommandReply`] is sent.
//!
//! ## Single instance (flock)
//!
//! [`Writer::start`] takes an exclusive `flock` (via `fs2`) on a lock file before it
//! opens the database. A second [`Writer::start`] on the same lock file refuses with
//! [`WriterError::AlreadyRunning`]; the lock is released when the [`Writer`] drops.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;

use fs2::FileExt;
use rusqlite::{params, Connection};

use core::decision::{Decision, RejectReason};
use core::derive_effects::derive_effects;
use core::ids::{CellId, Seq};
use core::message::Command;
use core::reducer::{step, StepOutcome};
use core::state::State;

use crate::db;
use crate::inbox::{self, ConsumeClass, InboxOutcome};
use crate::outbox;
use crate::store;

/// The post-commit acknowledgement for one processed command.
///
/// This is the outcome surface T21 (dispatch) and T23 (runner) classify against:
/// it names whether the command committed, was a duplicate replay, was rejected, or
/// was a no-op, and for a commit it carries the Cell's new log head plus the
/// inclusive seq range the command appended. Rejection reasons are never hidden —
/// they ride in `Rejected { reason }` (including the conflict's `DuplicateConflict`)
/// and inside a replayed `Duplicate { replayed }`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CommandAck {
    /// The command appended `result_seq_start..=result_seq_end`; `head` is the
    /// Cell's new log head after the commit (equal to `result_seq_end`).
    Committed {
        /// The Cell's log head after this command committed.
        head: Seq,
        /// The first seq this command appended.
        result_seq_start: Seq,
        /// The last seq this command appended (the new head).
        result_seq_end: Seq,
    },
    /// A same-`cmd_id`/same-payload redelivery: the recorded prior outcome was
    /// replayed and NO new events were appended.
    Duplicate {
        /// The immutable outcome recorded for the original delivery.
        replayed: InboxOutcome,
    },
    /// The command was accepted and rejected; no events were appended. A
    /// same-`cmd_id`/different-payload conflict surfaces here as
    /// [`RejectReason::DuplicateConflict`].
    Rejected {
        /// Why the command was rejected.
        reason: RejectReason,
    },
    /// The command was accepted and had no durable effect.
    NoOp,
}

/// The reply the writer sends for each submitted command: a [`CommandAck`] on
/// success, or a [`WriterError`] if the transaction failed (and was rolled back).
pub type CommandReply = Result<CommandAck, WriterError>;

/// A unit of work for the writer: a command plus the channel its reply is sent on.
/// T21's dispatch sends these into [`Writer::job_sender`].
pub type WriterJob = (Command, Sender<CommandReply>);

/// A failure starting the writer or processing one command's transaction.
#[derive(Debug)]
pub enum WriterError {
    /// Another writer already holds the exclusive lock on the lock file
    /// (single-instance guard).
    AlreadyRunning,
    /// Opening or locking the lock file failed for a reason other than contention.
    Lock(std::io::Error),
    /// Spawning the dedicated writer thread failed.
    Spawn(std::io::Error),
    /// A SQLite error opening the database or running a command transaction. The
    /// transaction was rolled back; nothing became committed.
    Db(rusqlite::Error),
    /// An [`store::append`] failure (seq conflict or SQL). Rolled back.
    Store(store::StoreError),
    /// A [`store::load_cell`] failure: the on-disk log is gapped, corrupt, or
    /// structurally impossible (never silently no-op'd). Rolled back.
    Load(store::LoadError),
    /// The writer thread is no longer accepting jobs (the channel is closed).
    Stopped,
    /// A `Conflict` was classified but the accepted `cmd_id` row was missing — an
    /// impossible state that is surfaced rather than ignored.
    MissingAcceptedRow,
}

impl std::fmt::Display for WriterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WriterError::AlreadyRunning => {
                f.write_str("another writer already holds the single-instance lock")
            }
            WriterError::Lock(e) => write!(f, "writer lock file error: {e}"),
            WriterError::Spawn(e) => write!(f, "writer thread spawn error: {e}"),
            WriterError::Db(e) => write!(f, "writer sql error: {e}"),
            WriterError::Store(e) => write!(f, "writer append error: {e}"),
            WriterError::Load(e) => write!(f, "writer state-load error: {e}"),
            WriterError::Stopped => f.write_str("writer is no longer running"),
            WriterError::MissingAcceptedRow => {
                f.write_str("conflict classified but the accepted inbox row was missing")
            }
        }
    }
}

impl std::error::Error for WriterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            WriterError::Lock(e) | WriterError::Spawn(e) => Some(e),
            WriterError::Db(e) => Some(e),
            WriterError::Store(e) => Some(e),
            WriterError::Load(e) => Some(e),
            WriterError::AlreadyRunning
            | WriterError::Stopped
            | WriterError::MissingAcceptedRow => None,
        }
    }
}

/// The single writer: a handle to the dedicated writer thread and its job queue.
///
/// Dropping the `Writer` closes the job queue, joins the thread (finishing any
/// in-flight command), and releases the single-instance lock.
pub struct Writer {
    /// The job queue into the writer thread. `Option` so [`Drop`] can close it
    /// (ending the loop) before joining the thread.
    jobs: Option<Sender<WriterJob>>,
    /// The writer thread handle, joined on drop.
    handle: Option<JoinHandle<()>>,
    /// The held exclusive lock. Kept open for the `Writer`'s whole lifetime so the
    /// `flock` stays acquired; released when this `File` drops. Never read directly
    /// — it is a lifetime guard, so the leading underscore suppresses the dead-code
    /// lint without a lint-suppression attribute.
    _lock_file: File,
}

impl Writer {
    /// Start the writer: acquire the exclusive single-instance lock on `lock_path`,
    /// open + migrate the database at `db_path`, and spawn the dedicated writer
    /// thread.
    ///
    /// # Errors
    /// Returns [`WriterError::AlreadyRunning`] if another writer already holds the
    /// lock, [`WriterError::Lock`] for a lock-file IO error, [`WriterError::Db`] for
    /// a database open/migrate error, and [`WriterError::Spawn`] if the thread could
    /// not be spawned.
    pub fn start(
        db_path: impl AsRef<Path>,
        lock_path: impl AsRef<Path>,
    ) -> Result<Self, WriterError> {
        // 1. Single instance: take the exclusive flock BEFORE touching the database.
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(WriterError::Lock)?;
        match lock_file.try_lock_exclusive() {
            Ok(()) => {}
            Err(e) if e.kind() == fs2::lock_contended_error().kind() => {
                return Err(WriterError::AlreadyRunning);
            }
            Err(e) => return Err(WriterError::Lock(e)),
        }

        // 2. Open + migrate the database. The connection is created here so an open
        //    failure surfaces from `start`, then moved onto the writer thread (it is
        //    `Send`) where it stays for the writer's whole life.
        let conn = db::open_migrated(db_path).map_err(WriterError::Db)?;

        // 3. Spawn the single writer thread.
        let (jobs_tx, jobs_rx) = mpsc::channel::<WriterJob>();
        let handle = std::thread::Builder::new()
            .name("fzk-writer".to_owned())
            .spawn(move || writer_loop(conn, jobs_rx))
            .map_err(WriterError::Spawn)?;

        Ok(Self {
            jobs: Some(jobs_tx),
            handle: Some(handle),
            _lock_file: lock_file,
        })
    }

    /// Submit a command and block until the writer replies. Convenience for callers
    /// that want a synchronous round-trip (tests, simple drivers); T21 uses
    /// [`Writer::job_sender`] for its in-memory mailbox instead.
    ///
    /// # Errors
    /// Returns [`WriterError::Stopped`] if the writer thread has shut down, otherwise
    /// the per-command [`CommandReply`].
    pub fn submit(&self, cmd: Command) -> CommandReply {
        let (reply_tx, reply_rx) = mpsc::channel();
        let jobs = self.jobs.as_ref().ok_or(WriterError::Stopped)?;
        jobs.send((cmd, reply_tx))
            .map_err(|_| WriterError::Stopped)?;
        reply_rx.recv().map_err(|_| WriterError::Stopped)?
    }

    /// A clone of the job-queue sender, for T21's dispatch to route commands into
    /// the writer. Each job carries its own reply channel.
    ///
    /// # Errors
    /// Returns [`WriterError::Stopped`] if the writer thread has shut down (the queue
    /// is only taken during [`Drop`], so a live `Writer` handle always yields a
    /// sender). T21 should propagate `Stopped` rather than unwrap.
    pub fn job_sender(&self) -> Result<Sender<WriterJob>, WriterError> {
        self.jobs.clone().ok_or(WriterError::Stopped)
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Close the job queue so the loop's `recv` returns `Err` and the thread
        // exits after finishing any in-flight command, then wait for it.
        drop(self.jobs.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        // `_lock_file` drops here, releasing the flock.
    }
}

/// The writer thread's serial loop: process one job at a time against the owned
/// connection and per-Cell [`State`] cache, replying to each submitter. The cache
/// lives only here, so the write path is single-threaded with no shared mutable
/// state.
fn writer_loop(conn: Connection, jobs: Receiver<WriterJob>) {
    let mut cache: BTreeMap<CellId, CachedCell> = BTreeMap::new();
    while let Ok((cmd, reply)) = jobs.recv() {
        let result = run_command_txn(&conn, &mut cache, &cmd);
        // A dropped receiver (caller gave up) is not the writer's problem.
        let _ = reply.send(result);
    }
}

/// The writer's per-Cell cache entry: the Cell's current log head and folded state.
/// Avoids re-folding the whole log on every command while keeping `store::load_cell`
/// as the source of truth on a cache miss.
#[derive(Clone)]
struct CachedCell {
    head: Seq,
    state: State,
}

/// The staged result of one command, ready to be committed: the reply to send and,
/// for a commit, the cache advance to apply only AFTER the COMMIT succeeds.
struct Staged {
    ack: CommandAck,
    /// `Some` only for a committed command: the new `(head, state)` to cache.
    cache_update: Option<(CellId, CachedCell)>,
}

/// Process one command as a single transaction: `BEGIN IMMEDIATE`, stage all writes,
/// then `COMMIT` (advancing the cache) or `ROLLBACK` on any error. The three writes
/// (`event_log`/`inbox`/`outbox`) are therefore atomic — all commit together or none
/// do.
fn run_command_txn(
    conn: &Connection,
    cache: &mut BTreeMap<CellId, CachedCell>,
    cmd: &Command,
) -> Result<CommandAck, WriterError> {
    conn.execute_batch("BEGIN IMMEDIATE")
        .map_err(WriterError::Db)?;

    match stage_in_txn(conn, cache, cmd) {
        Ok(staged) => {
            if let Err(e) = conn.execute_batch("COMMIT") {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(WriterError::Db(e));
            }
            // Durable now: advance the in-memory cache. Never done before COMMIT.
            if let Some((cell_id, cached)) = staged.cache_update {
                cache.insert(cell_id, cached);
            }
            Ok(staged.ack)
        }
        Err(e) => {
            // Roll the whole command back: no partial event_log/inbox/outbox rows.
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Stage one command's writes inside an already-open transaction WITHOUT committing.
/// Returns the [`Staged`] reply + cache advance, or an error that the caller turns
/// into a `ROLLBACK`. Split out from [`run_command_txn`] so atomicity can be tested
/// by staging then rolling back.
fn stage_in_txn(
    conn: &Connection,
    cache: &mut BTreeMap<CellId, CachedCell>,
    cmd: &Command,
) -> Result<Staged, WriterError> {
    // 1. Inbox classification (before `decide`).
    match inbox::classify(conn, cmd).map_err(WriterError::Db)? {
        ConsumeClass::Duplicate { prior_outcome } => {
            // Replay the recorded outcome; append nothing.
            return Ok(Staged {
                ack: CommandAck::Duplicate {
                    replayed: prior_outcome,
                },
                cache_update: None,
            });
        }
        ConsumeClass::Conflict => {
            // Audit the rejected attempt; the accepted row is left untouched. This is
            // the ONLY producer of the `DuplicateConflict` reject code — `decide` is
            // not consulted.
            let accepted = inbox::accepted_digest(conn, cmd)
                .map_err(WriterError::Db)?
                .ok_or(WriterError::MissingAcceptedRow)?;
            inbox::record_conflict(conn, cmd, &accepted).map_err(WriterError::Db)?;
            return Ok(Staged {
                ack: CommandAck::Rejected {
                    reason: RejectReason::DuplicateConflict,
                },
                cache_update: None,
            });
        }
        ConsumeClass::Fresh => {}
    }

    // 2. Load the current state (cache, falling back to the durable log).
    let CachedCell { head, state } = load_cell_cached(conn, cache, &cmd.cell_id)?;

    // 3. Pure transition (no effects).
    let StepOutcome {
        decision,
        next_state,
    } = step(&state, cmd);

    match decision {
        Decision::Commit(batch) => {
            // 4a. Append assigns each event its per-Cell seq.
            let expected_seq = head.next();
            let append = store::append(conn, &cmd.cell_id, expected_seq, &batch)
                .map_err(WriterError::Store)?;

            // 4b. Effects are derived from the SEQ-ASSIGNED committed rows (never the
            //     pre-append batch), so intent ids carry the real event_seq.
            let effects = derive_effects(&cmd.cell_id, &append.rows);

            // 4c. Materialize the intents into the outbox.
            outbox::enqueue(conn, &effects).map_err(WriterError::Db)?;

            // 5. Record the committed outcome in the same transaction.
            let result_seq_start = expected_seq;
            let result_seq_end = append.new_head;
            let outcome = InboxOutcome::Committed {
                result_seq_start,
                result_seq_end,
                ack: encode_head_ack(append.new_head),
            };
            inbox::record_outcome(conn, cmd, &outcome).map_err(WriterError::Db)?;

            Ok(Staged {
                ack: CommandAck::Committed {
                    head: append.new_head,
                    result_seq_start,
                    result_seq_end,
                },
                cache_update: Some((
                    cmd.cell_id.clone(),
                    CachedCell {
                        head: append.new_head,
                        state: next_state,
                    },
                )),
            })
        }
        Decision::Reject(reason) => {
            // 5. Persist the rejection (Reject outcomes are recorded too).
            inbox::record_outcome(conn, cmd, &InboxOutcome::Rejected { reason })
                .map_err(WriterError::Db)?;
            Ok(Staged {
                ack: CommandAck::Rejected { reason },
                cache_update: None,
            })
        }
        Decision::NoOp => {
            // 5. Persist the no-op (NoOp outcomes are recorded too).
            inbox::record_outcome(conn, cmd, &InboxOutcome::NoOp).map_err(WriterError::Db)?;
            Ok(Staged {
                ack: CommandAck::NoOp,
                cache_update: None,
            })
        }
    }
}

/// Read the Cell's current `(head, state)` from the writer-thread cache, loading and
/// caching it from the durable log on a miss. The loaded pre-command state is always
/// valid to cache (it reflects only committed rows); the post-command advance is
/// applied separately, only after COMMIT.
fn load_cell_cached(
    conn: &Connection,
    cache: &mut BTreeMap<CellId, CachedCell>,
    cell_id: &CellId,
) -> Result<CachedCell, WriterError> {
    if let Some(cached) = cache.get(cell_id) {
        return Ok(cached.clone());
    }
    let head = current_head(conn, cell_id).map_err(WriterError::Db)?;
    let state = store::load_cell(conn, cell_id).map_err(WriterError::Load)?;
    let cached = CachedCell { head, state };
    cache.insert(cell_id.clone(), cached.clone());
    Ok(cached)
}

/// The Cell's current log head: the maximum committed `seq`, or [`Seq::ZERO`] when
/// the Cell has no events yet. The next append targets `head.next()`.
fn current_head(conn: &Connection, cell_id: &CellId) -> rusqlite::Result<Seq> {
    let head: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq), 0) FROM event_log WHERE cell_id = ?1",
        params![cell_id.as_str()],
        |row| row.get(0),
    )?;
    let head =
        u64::try_from(head).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, head))?;
    Ok(Seq::new(head))
}

/// Encode the post-commit log head as the inbox `ack` payload (8 big-endian bytes).
/// A duplicate redelivery of a committed command replays this so the original head is
/// recoverable from the recorded outcome.
fn encode_head_ack(head: Seq) -> Vec<u8> {
    head.get().to_be_bytes().to_vec()
}

/// Decode an `ack` payload produced by [`encode_head_ack`] back into the head seq.
/// Returns `None` if the payload is not exactly 8 bytes.
#[cfg(test)]
fn decode_head_ack(bytes: &[u8]) -> Option<Seq> {
    let arr: [u8; 8] = bytes.try_into().ok()?;
    Some(Seq::new(u64::from_be_bytes(arr)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema;
    use core::ids::{CmdId, Turn};
    use core::message::CommandPayload;
    use rusqlite::Connection;
    use tempfile::tempdir;

    // ---- fixtures ---------------------------------------------------------

    fn migrated_conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    /// A lifecycle command (`StartTurn`/`SubmitOutput`) with the given `cmd_id` and
    /// owning `cell`; all port-validation fields inert.
    fn lifecycle_cmd(cmd_id: &str, cell: &str, payload: CommandPayload) -> Command {
        Command {
            cmd_id: CmdId::new(cmd_id.to_owned()),
            cell_id: CellId::new(cell.to_owned()),
            correlation_id: None,
            payload,
            observed_revision: None,
            target_epoch: None,
            parent_turn: None,
            allowed_responder_claim: None,
        }
    }

    fn start_turn(cmd_id: &str, cell: &str) -> Command {
        lifecycle_cmd(cmd_id, cell, CommandPayload::StartTurn)
    }

    fn submit_output(cmd_id: &str, cell: &str) -> Command {
        lifecycle_cmd(cmd_id, cell, CommandPayload::SubmitOutput)
    }

    fn count(conn: &Connection, table: &str) -> i64 {
        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    fn count_cell_events(conn: &Connection, cell: &str) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM event_log WHERE cell_id = ?1",
            params![cell],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn inbox_row(conn: &Connection, cmd_id: &str) -> (Vec<u8>, String, Option<String>) {
        conn.query_row(
            "SELECT payload_digest, outcome_kind, reject_reason FROM inbox WHERE cmd_id = ?1",
            params![cmd_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    }

    fn submit_via(sender: &Sender<WriterJob>, cmd: Command) -> CommandReply {
        let (tx, rx) = mpsc::channel();
        sender.send((cmd, tx)).map_err(|_| WriterError::Stopped)?;
        rx.recv().map_err(|_| WriterError::Stopped)?
    }

    // ---- atomicity: all three writes commit together or not at all --------

    #[test]
    fn atomic_rollback() {
        // A failure injected before COMMIT must leave ZERO event_log AND ZERO outbox
        // rows (and zero inbox rows) — the three writes share one transaction.
        let conn = migrated_conn();
        let mut cache: BTreeMap<CellId, CachedCell> = BTreeMap::new();
        let cmd = start_turn("cmd-1", "cell-1");

        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        let staged = stage_in_txn(&conn, &mut cache, &cmd).unwrap();
        assert!(matches!(staged.ack, CommandAck::Committed { .. }));

        // Inside the txn the writes are staged and visible.
        assert_eq!(count(&conn, "event_log"), 1);
        assert_eq!(count(&conn, "inbox"), 1);
        // The MVP command vocabulary opens no ports, so derive_effects yields no
        // intents; the outbox stays empty but participates in the same transaction.
        assert_eq!(count(&conn, "outbox"), 0);

        // Inject the failure: roll back instead of committing.
        conn.execute_batch("ROLLBACK").unwrap();

        // Everything vanished atomically — nothing became committed.
        assert_eq!(count(&conn, "event_log"), 0);
        assert_eq!(count(&conn, "inbox"), 0);
        assert_eq!(count(&conn, "outbox"), 0);

        // The log is empty, so it still folds to the initial state.
        assert_eq!(
            store::load_cell(&conn, &CellId::new("cell-1".to_owned())).unwrap(),
            State::Idle
        );
    }

    // ---- single instance: second Writer::start on same lock fails ----------

    #[test]
    fn single_instance() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");

        let first = Writer::start(&db, &lock).unwrap();
        // A second writer on the SAME lock file refuses to start.
        match Writer::start(&db, &lock) {
            Err(WriterError::AlreadyRunning) => {}
            Err(other) => panic!("expected AlreadyRunning, got {other:?}"),
            Ok(_) => panic!("expected AlreadyRunning, but a second writer started"),
        }

        // Once the first releases the lock, a new writer can start.
        drop(first);
        let third = Writer::start(&db, &lock).unwrap();
        drop(third);
    }

    // ---- concurrent same cmd_id: exactly one commit ------------------------

    #[test]
    fn concurrent_same_cmd_id_commits_exactly_once() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");
        let writer = Writer::start(&db, &lock).unwrap();

        // Two threads submit the SAME command; the single writer serializes them.
        let s1 = writer.job_sender().unwrap();
        let s2 = writer.job_sender().unwrap();
        let c1 = start_turn("cmd-dup", "cell-1");
        let c2 = c1.clone();
        let h1 = std::thread::spawn(move || submit_via(&s1, c1));
        let h2 = std::thread::spawn(move || submit_via(&s2, c2));
        let acks = [h1.join().unwrap().unwrap(), h2.join().unwrap().unwrap()];

        let committed = acks
            .iter()
            .filter(|a| matches!(a, CommandAck::Committed { .. }))
            .count();
        let duplicate = acks
            .iter()
            .filter(|a| matches!(a, CommandAck::Duplicate { .. }))
            .count();
        assert_eq!(committed, 1, "exactly one commit for the same cmd_id");
        assert_eq!(duplicate, 1, "the other delivery replays as a duplicate");

        // Exactly one event was appended for the Cell.
        let reader = db::open(&db).unwrap();
        assert_eq!(count_cell_events(&reader, "cell-1"), 1);
    }

    // ---- conflict: audited, accepted row untouched, no new events ----------

    #[test]
    fn conflict_audits_without_mutating_accepted_row() {
        let conn = migrated_conn();
        let mut cache: BTreeMap<CellId, CachedCell> = BTreeMap::new();

        // Accept a fresh command.
        let accepted = start_turn("cmd-x", "cell-1");
        assert!(matches!(
            run_command_txn(&conn, &mut cache, &accepted).unwrap(),
            CommandAck::Committed { .. }
        ));
        let before = inbox_row(&conn, "cmd-x");

        // A conflicting command: same cmd_id, different payload (different digest).
        let mut conflict = accepted.clone();
        conflict.payload = CommandPayload::SubmitOutput;
        let ack = run_command_txn(&conn, &mut cache, &conflict).unwrap();
        assert_eq!(
            ack,
            CommandAck::Rejected {
                reason: RejectReason::DuplicateConflict
            }
        );

        // The accepted inbox row is unchanged; the attempt is audited; no new events.
        assert_eq!(inbox_row(&conn, "cmd-x"), before);
        assert_eq!(count(&conn, "inbox_conflict"), 1);
        assert_eq!(count_cell_events(&conn, "cell-1"), 1);
    }

    // ---- duplicate: replays recorded outcome, no new events ----------------

    #[test]
    fn duplicate_replays_recorded_outcome_without_new_events() {
        let conn = migrated_conn();
        let mut cache: BTreeMap<CellId, CachedCell> = BTreeMap::new();
        let cmd = start_turn("dup", "cell-1");

        let head = match run_command_txn(&conn, &mut cache, &cmd).unwrap() {
            CommandAck::Committed { head, .. } => head,
            other => panic!("expected Committed, got {other:?}"),
        };

        match run_command_txn(&conn, &mut cache, &cmd).unwrap() {
            CommandAck::Duplicate {
                replayed:
                    InboxOutcome::Committed {
                        result_seq_start,
                        result_seq_end,
                        ack,
                    },
            } => {
                assert_eq!(result_seq_start, Seq::new(1));
                assert_eq!(result_seq_end, Seq::new(1));
                assert_eq!(decode_head_ack(&ack), Some(head));
            }
            other => panic!("expected Duplicate(Committed), got {other:?}"),
        }

        // No new events from the duplicate.
        assert_eq!(count_cell_events(&conn, "cell-1"), 1);
    }

    // ---- reject: recorded (not only commits) and replayed ------------------

    #[test]
    fn reject_outcome_is_recorded_and_replayed() {
        let conn = migrated_conn();
        let mut cache: BTreeMap<CellId, CachedCell> = BTreeMap::new();

        // Start a turn; a second StartTurn (new cmd_id) is an illegal transition.
        run_command_txn(&conn, &mut cache, &start_turn("a", "cell-1")).unwrap();
        let ack = run_command_txn(&conn, &mut cache, &start_turn("b", "cell-1")).unwrap();
        assert_eq!(
            ack,
            CommandAck::Rejected {
                reason: RejectReason::IllegalTransition
            }
        );

        // The rejection was recorded, so a redelivery replays it (no re-decide).
        let replay = run_command_txn(&conn, &mut cache, &start_turn("b", "cell-1")).unwrap();
        assert_eq!(
            replay,
            CommandAck::Duplicate {
                replayed: InboxOutcome::Rejected {
                    reason: RejectReason::IllegalTransition
                }
            }
        );

        // Only the first StartTurn ever appended an event.
        assert_eq!(count_cell_events(&conn, "cell-1"), 1);
    }

    // ---- seq assignment: ack head/range tracks the real appended seqs ------

    #[test]
    fn committed_ack_reports_seq_assigned_head() {
        let conn = migrated_conn();
        let mut cache: BTreeMap<CellId, CachedCell> = BTreeMap::new();

        match run_command_txn(&conn, &mut cache, &start_turn("c1", "cell-1")).unwrap() {
            CommandAck::Committed {
                head,
                result_seq_start,
                result_seq_end,
            } => {
                assert_eq!(result_seq_start, Seq::new(1));
                assert_eq!(result_seq_end, Seq::new(1));
                assert_eq!(head, Seq::new(1));
            }
            other => panic!("expected Committed, got {other:?}"),
        }

        match run_command_txn(&conn, &mut cache, &submit_output("c2", "cell-1")).unwrap() {
            CommandAck::Committed {
                head,
                result_seq_start,
                result_seq_end,
            } => {
                assert_eq!(result_seq_start, Seq::new(2));
                assert_eq!(result_seq_end, Seq::new(2));
                assert_eq!(head, Seq::new(2));
            }
            other => panic!("expected Committed, got {other:?}"),
        }

        // The two committed rows fold to the expected state from the durable log.
        assert_eq!(
            store::load_cell(&conn, &CellId::new("cell-1".to_owned())).unwrap(),
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true,
            }
        );
        // The MVP vocabulary opened no ports, so no intents were materialized.
        assert_eq!(count(&conn, "outbox"), 0);
    }

    // ---- end-to-end through the live writer thread -------------------------

    #[test]
    fn writer_thread_processes_commands_serially() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("fzk.db");
        let lock = dir.path().join("fzk.lock");
        let writer = Writer::start(&db, &lock).unwrap();

        let first = writer.submit(start_turn("s1", "cell-1")).unwrap();
        assert!(matches!(first, CommandAck::Committed { .. }));
        let second = writer.submit(submit_output("s2", "cell-1")).unwrap();
        assert!(matches!(
            second,
            CommandAck::Committed {
                head,
                ..
            } if head == Seq::new(2)
        ));

        let reader = db::open(&db).unwrap();
        assert_eq!(count_cell_events(&reader, "cell-1"), 2);
    }
}
