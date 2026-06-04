//! Per-Cell `event_log` append + checked fold-load.
//!
//! This module is the ONLY shell-side write path into the durable ledger, and it
//! is deliberately narrow so invariant **W** (writes only via `core::decide`)
//! survives the IO boundary:
//!
//! - [`append`] takes a `&DecidedBatch` — the unforgeable append-unit minted only
//!   by `core::decide` (T9). There is intentionally NO overload accepting a
//!   `Vec<Event>`, `[Event]`, or a bare `Event`: the shell cannot forge a fresh
//!   appendable event, and the compile-fail harness (`tests/compile_fail/`) pins
//!   that. The shell never *constructs* an `Event` either — [`AppendResult::rows`]
//!   carries clones of the events the caller already handed in via the batch.
//! - The payload bytes come straight from the core-owned canonical codec
//!   ([`core::event::encode_event`]); the shell never hand-serializes an `Event`.
//!   The `schema_version` column is `event.schema_version().get()` (T3 contract).
//! - [`load_cell`] reads the log ordered by `seq`, verifies it is contiguous from
//!   [`FIRST_SEQ`], decodes each row through [`core::event::decode_event`], and
//!   folds the result with [`core::evolve::fold_checked`] — the CHECKED replay, so
//!   a corrupt / gapped / structurally-impossible on-disk log surfaces as a
//!   [`LoadError`] instead of a silently-wrong `State`. It NEVER uses `fold_total`.
//!
//! Append-only discipline: rows are only ever `INSERT`ed. A collision on the
//! `PRIMARY KEY(cell_id, seq)` (a re-used `expected_seq`) is reported as
//! [`StoreError::SeqConflict`]; there is no `UPDATE`/`DELETE` of `event_log`.
//!
//! ## Transaction nesting (T20 compatibility)
//!
//! [`append`] wraps its inserts in a SQLite `SAVEPOINT` (not a top-level
//! `BEGIN`-style transaction primitive). A savepoint NESTS inside the writer's outer
//! per-Command transaction (T20: one Command = one txn spanning inbox → store →
//! outbox), so the writer keeps sole ownership of the final `COMMIT`/`ROLLBACK`
//! and atomicity is never split across commits. When `append` is called with no
//! enclosing transaction the savepoint still opens an implicit transaction, so a
//! standalone batch remains all-or-nothing: on error the savepoint is rolled back
//! (`ROLLBACK TO` + `RELEASE`) leaving any enclosing transaction intact; on
//! success it is `RELEASE`d (which commits only when no outer transaction owns it).

use core::event::{decode_event, encode_event, DecidedBatch, DecodeError, Event};
use core::evolve::{fold_checked, ReplayError};
use core::ids::{CellId, SchemaVersion, Seq};
use core::state::State;

use rusqlite::{params, Connection, ErrorCode};

/// The seq of the first event in every Cell's log. `Seq::ZERO` denotes "no events
/// yet" (the head before any append), so the first committed row lands at `1`.
/// [`load_cell`] verifies the persisted log is contiguous from here.
pub const FIRST_SEQ: Seq = Seq::new(1);

const SAVEPOINT_BEGIN: &str = "SAVEPOINT fzk_store_append";
const SAVEPOINT_RELEASE: &str = "RELEASE fzk_store_append";
const SAVEPOINT_ROLLBACK_RELEASE: &str = "ROLLBACK TO fzk_store_append; RELEASE fzk_store_append";

/// The committed outcome of an [`append`]: the seq-assigned rows plus the new log
/// head.
///
/// `rows` pairs each appended event with the [`Seq`] it was assigned, in append
/// order. The events are clones of the ones inside the caller's [`DecidedBatch`]
/// — the shell never mints a fresh [`Event`]. Downstream effect derivation
/// (`derive_effects`, T10/T20) consumes these `(Seq, Event)` pairs.
#[derive(Clone, Debug)]
pub struct AppendResult {
    /// The committed events with their assigned seqs, in append order.
    pub rows: Vec<(Seq, Event)>,
    /// The seq of the last committed row — the Cell's new log head. For an empty
    /// batch this is the prior head (`expected_seq` minus one), i.e. unchanged.
    pub new_head: Seq,
}

/// A failure appending a [`DecidedBatch`] to the log.
#[derive(Debug)]
pub enum StoreError {
    /// A row already exists at the target seq: `expected_seq` (or a later seq in
    /// the same batch) collided with an existing `PRIMARY KEY(cell_id, seq)`. The
    /// append is rolled back atomically; nothing was committed.
    SeqConflict {
        /// The seq whose insert hit the primary-key constraint.
        seq: Seq,
    },
    /// An underlying SQLite error (transaction, prepare, or non-constraint insert
    /// failure).
    Sql(rusqlite::Error),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::SeqConflict { seq } => {
                write!(f, "event_log seq conflict at seq {}", seq.get())
            }
            StoreError::Sql(e) => write!(f, "event_log sql error: {e}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::SeqConflict { .. } => None,
            StoreError::Sql(e) => Some(e),
        }
    }
}

/// A failure loading + checked-folding a Cell's persisted log.
#[derive(Debug)]
pub enum LoadError {
    /// The persisted log is not contiguous from [`FIRST_SEQ`]: a seq was missing
    /// (a gap) or duplicated out of order. Carries what was expected and what was
    /// found at the offending position.
    Gap {
        /// The seq the next row was expected to carry.
        expected: Seq,
        /// The seq actually found.
        found: Seq,
    },
    /// A persisted event row's bytes could not be decoded by the core codec.
    Decode {
        /// The seq of the row that failed to decode.
        seq: Seq,
        /// The underlying codec error.
        source: DecodeError,
    },
    /// The decoded log is structurally impossible under checked replay (a corrupt
    /// or decode-buggy log that a correct `decide`/`evolve` pipeline could never
    /// have produced).
    Replay(ReplayError),
    /// An underlying SQLite error (query or row read failure).
    Sql(rusqlite::Error),
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LoadError::Gap { expected, found } => write!(
                f,
                "non-contiguous event_log: expected seq {}, found {}",
                expected.get(),
                found.get()
            ),
            LoadError::Decode { seq, source } => {
                write!(f, "failed to decode event at seq {}: {source}", seq.get())
            }
            LoadError::Replay(e) => write!(f, "structurally impossible log: {e}"),
            LoadError::Sql(e) => write!(f, "event_log sql error: {e}"),
        }
    }
}

impl std::error::Error for LoadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            LoadError::Gap { .. } => None,
            LoadError::Decode { source, .. } => Some(source),
            LoadError::Replay(e) => Some(e),
            LoadError::Sql(e) => Some(e),
        }
    }
}

/// Append a freshly-decided [`DecidedBatch`] to `cell_id`'s log, assigning the
/// batch's events contiguous seqs starting at `expected_seq`.
///
/// Each event is persisted as one `event_log` row: `schema_version =
/// event.schema_version().get()`, `payload = core::event::encode_event(event)`.
/// The whole batch is wrapped in a SQLite `SAVEPOINT` so it is all-or-nothing
/// both standalone and when nested inside the writer's outer transaction (T20);
/// on any error the savepoint is rolled back and nothing from this batch is
/// written. A seq already present in the log (a re-used `expected_seq`, e.g. a
/// crash redelivery racing the head) hits `PRIMARY KEY(cell_id, seq)` and is
/// reported as [`StoreError::SeqConflict`].
///
/// Only `&DecidedBatch` is accepted: there is no overload taking `Vec<Event>` /
/// `[Event]` / `Event`, so the shell cannot append a forged or replayed event
/// (invariant W). The returned [`AppendResult::rows`] are clones of the batch's
/// events paired with their assigned seqs — the shell never constructs an `Event`.
///
/// # Errors
/// Returns [`StoreError::SeqConflict`] on a primary-key collision and
/// [`StoreError::Sql`] for any other SQLite failure.
pub fn append(
    conn: &Connection,
    cell_id: &CellId,
    expected_seq: Seq,
    batch: &DecidedBatch,
) -> Result<AppendResult, StoreError> {
    let events = batch.events();

    // Assign contiguous seqs and clone the caller's events into the result rows.
    // The clone is the only "construction" the shell does — it copies an already
    // committed-by-decide event; it never mints a fresh one.
    let mut rows: Vec<(Seq, Event)> = Vec::with_capacity(events.len());
    for (offset, event) in events.iter().enumerate() {
        let seq = Seq::new(expected_seq.get().saturating_add(offset as u64));
        rows.push((seq, event.clone()));
    }

    conn.execute_batch(SAVEPOINT_BEGIN)
        .map_err(StoreError::Sql)?;
    if let Err(err) = insert_rows(conn, cell_id, &rows) {
        let _ = conn.execute_batch(SAVEPOINT_ROLLBACK_RELEASE);
        return Err(err);
    }
    conn.execute_batch(SAVEPOINT_RELEASE)
        .map_err(StoreError::Sql)?;

    // new_head = last assigned seq; for an empty batch the head is unchanged
    // (expected_seq's predecessor, i.e. the prior head).
    let new_head = Seq::new(
        expected_seq
            .get()
            .saturating_add(rows.len() as u64)
            .saturating_sub(1),
    );
    Ok(AppendResult { rows, new_head })
}

/// `INSERT` every assigned row through one prepared statement. Borrows `conn` only
/// for the duration of the inserts; the prepared statement is dropped before the
/// caller issues the savepoint `RELEASE`/`ROLLBACK`.
fn insert_rows(
    conn: &Connection,
    cell_id: &CellId,
    rows: &[(Seq, Event)],
) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) \
             VALUES (?1, ?2, ?3, ?4)",
        )
        .map_err(StoreError::Sql)?;
    for (seq, event) in rows {
        let payload = encode_event(event);
        let schema_version = i64::from(event.schema_version().get());
        stmt.execute(params![
            cell_id.as_str(),
            seq.get() as i64,
            schema_version,
            payload
        ])
        .map_err(|err| classify_insert_error(err, *seq))?;
    }
    Ok(())
}

/// Map an `INSERT` error to a [`StoreError`]: a primary-key constraint violation
/// becomes [`StoreError::SeqConflict`]; anything else is a raw SQL error.
fn classify_insert_error(err: rusqlite::Error, seq: Seq) -> StoreError {
    if err.sqlite_error_code() == Some(ErrorCode::ConstraintViolation) {
        StoreError::SeqConflict { seq }
    } else {
        StoreError::Sql(err)
    }
}

/// Load and checked-fold `cell_id`'s persisted log into its current [`State`].
///
/// Reads every `event_log` row for the Cell ordered by `seq`, verifies the log is
/// contiguous from [`FIRST_SEQ`], decodes each row via
/// [`core::event::decode_event`] (using the row's stored `schema_version` as the
/// upcaster selector), and folds the events with [`core::evolve::fold_checked`].
/// An empty log folds to [`State::Idle`].
///
/// This is the CHECKED replay path: it uses `fold_checked` (never `fold_total`),
/// so a gapped, corrupt, or structurally-impossible on-disk log is reported as a
/// [`LoadError`] rather than producing a silently-wrong state.
///
/// # Errors
/// Returns [`LoadError::Gap`] for a non-contiguous log, [`LoadError::Decode`] for
/// an unreadable row, [`LoadError::Replay`] for a structurally impossible log, and
/// [`LoadError::Sql`] for any SQLite failure.
pub fn load_cell(conn: &Connection, cell_id: &CellId) -> Result<State, LoadError> {
    let mut stmt = conn
        .prepare(
            "SELECT seq, schema_version, payload FROM event_log \
             WHERE cell_id = ?1 ORDER BY seq ASC",
        )
        .map_err(LoadError::Sql)?;

    let mut raw_rows = stmt
        .query(params![cell_id.as_str()])
        .map_err(LoadError::Sql)?;

    let mut events: Vec<Event> = Vec::new();
    let mut expected = FIRST_SEQ;
    while let Some(row) = raw_rows.next().map_err(LoadError::Sql)? {
        let seq = Seq::new(row.get::<_, i64>(0).map_err(LoadError::Sql)? as u64);
        let schema_version =
            SchemaVersion::new(row.get::<_, i64>(1).map_err(LoadError::Sql)? as u32);
        let payload: Vec<u8> = row.get(2).map_err(LoadError::Sql)?;

        if seq != expected {
            return Err(LoadError::Gap {
                expected,
                found: seq,
            });
        }

        let event = decode_event(schema_version, &payload)
            .map_err(|source| LoadError::Decode { seq, source })?;
        events.push(event);
        expected = expected.next();
    }

    fold_checked(&events).map_err(LoadError::Replay)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema;
    use core::decide::decide;
    use core::decision::Decision;
    use core::ids::{CmdId, Turn};
    use core::message::{Command, CommandPayload};
    use rusqlite::Connection;

    // ---- fixtures ---------------------------------------------------------

    fn db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    fn cell() -> CellId {
        CellId::from_static("cell-1")
    }

    /// A lifecycle command (StartTurn / SubmitOutput) with no port-validation
    /// fields — the only commands needed to drive a simple log here.
    fn lifecycle_command(payload: CommandPayload) -> Command {
        Command {
            cmd_id: CmdId::from_static("cmd-1"),
            cell_id: cell(),
            correlation_id: None,
            payload,
            observed_revision: None,
            target_epoch: None,
            parent_turn: None,
            allowed_responder_claim: None,
        }
    }

    /// Unwrap a `Commit`, panicking on any other decision. The ONLY way the shell
    /// (tests included) can get a `DecidedBatch` — it cannot forge one.
    fn commit_batch(decision: Decision) -> DecidedBatch {
        match decision {
            Decision::Commit(batch) => batch,
            other => panic!("expected Commit, got {other:?}"),
        }
    }

    // ---- append + load roundtrip ------------------------------------------

    #[test]
    fn append_then_load_roundtrips_state() {
        let conn = db();
        let cell = cell();

        // empty log folds to Idle (checked).
        assert_eq!(load_cell(&conn, &cell).unwrap(), State::Idle);

        // StartTurn -> seq 1
        let batch = commit_batch(decide(
            &State::Idle,
            &lifecycle_command(CommandPayload::StartTurn),
        ));
        let result = append(&conn, &cell, FIRST_SEQ, &batch).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].0, Seq::new(1));
        assert_eq!(result.new_head, Seq::new(1));

        let state = load_cell(&conn, &cell).unwrap();
        assert_eq!(
            state,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: false
            }
        );
    }

    // ---- assigned contiguous seqs across appends --------------------------

    #[test]
    fn append_assigns_contiguous_seqs_and_load_folds_them() {
        let conn = db();
        let cell = cell();
        let mut head = Seq::ZERO;

        // StartTurn -> seq 1
        let state = load_cell(&conn, &cell).unwrap();
        let b1 = commit_batch(decide(
            &state,
            &lifecycle_command(CommandPayload::StartTurn),
        ));
        let r1 = append(&conn, &cell, head.next(), &b1).unwrap();
        assert_eq!(r1.rows[0].0, Seq::new(1));
        assert_eq!(r1.new_head, Seq::new(1));
        head = r1.new_head;

        // SubmitOutput -> seq 2
        let state = load_cell(&conn, &cell).unwrap();
        let b2 = commit_batch(decide(
            &state,
            &lifecycle_command(CommandPayload::SubmitOutput),
        ));
        let r2 = append(&conn, &cell, head.next(), &b2).unwrap();
        assert_eq!(r2.rows[0].0, Seq::new(2));
        assert_eq!(r2.new_head, Seq::new(2));
        head = r2.new_head;

        // the assigned-seq events round-trip exactly through the codec.
        assert_eq!(r1.rows[0].1.turn(), Some(Turn::new(1)));
        assert_eq!(r2.rows[0].1.turn(), Some(Turn::new(1)));

        // fold of the two-row log is the expected state.
        let state = load_cell(&conn, &cell).unwrap();
        assert_eq!(
            state,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true
            }
        );
        assert_eq!(head, Seq::new(2));
    }

    // ---- expected_seq PK / duplicate conflict -----------------------------

    #[test]
    fn append_at_existing_seq_rejects_seq_conflict() {
        let conn = db();
        let cell = cell();

        let b1 = commit_batch(decide(
            &State::Idle,
            &lifecycle_command(CommandPayload::StartTurn),
        ));
        append(&conn, &cell, FIRST_SEQ, &b1).unwrap();

        // Re-appending at the SAME expected_seq collides with PRIMARY KEY(cell,seq).
        let state = load_cell(&conn, &cell).unwrap();
        let b2 = commit_batch(decide(
            &state,
            &lifecycle_command(CommandPayload::SubmitOutput),
        ));
        let err = append(&conn, &cell, FIRST_SEQ, &b2).unwrap_err();
        match err {
            StoreError::SeqConflict { seq } => assert_eq!(seq, Seq::new(1)),
            other => panic!("expected SeqConflict, got {other:?}"),
        }

        // The failed append committed nothing: the log is still just seq 1.
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM event_log WHERE cell_id = ?1",
                params![cell.as_str()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    // ---- gap rejection on load --------------------------------------------

    #[test]
    fn load_rejects_a_gapped_log() {
        let conn = db();
        let cell = cell();

        // seq 1
        let b1 = commit_batch(decide(
            &State::Idle,
            &lifecycle_command(CommandPayload::StartTurn),
        ));
        append(&conn, &cell, FIRST_SEQ, &b1).unwrap();

        // skip seq 2, write at seq 3 -> log has {1, 3}
        let state = load_cell(&conn, &cell).unwrap();
        let b2 = commit_batch(decide(
            &state,
            &lifecycle_command(CommandPayload::SubmitOutput),
        ));
        append(&conn, &cell, Seq::new(3), &b2).unwrap();

        let err = load_cell(&conn, &cell).unwrap_err();
        match err {
            LoadError::Gap { expected, found } => {
                assert_eq!(expected, Seq::new(2));
                assert_eq!(found, Seq::new(3));
            }
            other => panic!("expected Gap, got {other:?}"),
        }
    }

    // ---- load surfaces a corrupt row as a decode error --------------------

    #[test]
    fn load_rejects_a_corrupt_payload() {
        let conn = db();
        let cell = cell();

        // hand-insert a garbage payload at seq 1 (append-only INSERT, not via codec).
        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params![cell.as_str(), 1_i64, 1_i64, vec![0xFFu8, 0xFF, 0xFF]],
        )
        .unwrap();

        let err = load_cell(&conn, &cell).unwrap_err();
        match err {
            LoadError::Decode { seq, .. } => assert_eq!(seq, Seq::new(1)),
            other => panic!("expected Decode, got {other:?}"),
        }
    }

    // ---- T20 nesting: append participates in an outer writer transaction --

    #[test]
    fn append_nested_in_outer_transaction_commits_with_it() {
        let conn = db();
        let cell = cell();

        // given: a writer-owned outer transaction is already open
        conn.execute_batch("BEGIN").unwrap();

        // when: append runs inside it (savepoint nests; no inner BEGIN)
        let b1 = commit_batch(decide(
            &State::Idle,
            &lifecycle_command(CommandPayload::StartTurn),
        ));
        let r1 = append(&conn, &cell, FIRST_SEQ, &b1).unwrap();
        assert_eq!(r1.new_head, Seq::new(1));

        // and: the writer alone owns the final commit
        conn.execute_batch("COMMIT").unwrap();

        // then: the row survives and folds as expected
        assert_eq!(
            load_cell(&conn, &cell).unwrap(),
            State::Generating {
                turn: Turn::new(1),
                output_emitted: false
            }
        );
    }

    #[test]
    fn append_nested_in_outer_transaction_rolls_back_with_it() {
        let conn = db();
        let cell = cell();

        // given: an outer transaction with one already-appended row
        conn.execute_batch("BEGIN").unwrap();
        let b1 = commit_batch(decide(
            &State::Idle,
            &lifecycle_command(CommandPayload::StartTurn),
        ));
        append(&conn, &cell, FIRST_SEQ, &b1).unwrap();

        // when: the writer rolls back the OUTER transaction (savepoint RELEASE did
        // not commit independently)
        conn.execute_batch("ROLLBACK").unwrap();

        // then: nothing persisted; the log is empty and folds to Idle
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM event_log WHERE cell_id = ?1",
                params![cell.as_str()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(load_cell(&conn, &cell).unwrap(), State::Idle);
    }
}
