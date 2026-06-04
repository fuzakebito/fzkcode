//! SQLite DDL (event_log / inbox / inbox_conflict / outbox) + migration.
//!
//! Raw `rusqlite` SQL only — no ORM, no query-builder. The durable ledger
//! semantics are fixed by the plan (review items R3-1 / R3-2):
//!
//! - `event_log` is the append-only per-Cell log. `PRIMARY KEY(cell_id, seq)`
//!   enforces L (ordered, append-only); duplicate `(cell_id, seq)` is rejected.
//!   There are NO `UPDATE`/`DELETE` statements for `event_log` anywhere.
//! - `inbox` is the accepted-command outcome ledger keyed by `cmd_id` (the
//!   inbound idempotency key). `payload_digest` stores `core::command_digest`.
//! - `inbox_conflict` is the append-only conflict-attempt audit ledger; a
//!   same-`cmd_id`/different-digest re-submit is appended here, never
//!   overwriting the accepted `inbox` row.
//! - `outbox` carries both the intent materialization (a deterministic
//!   projection) and the operational delivery `status` ledger
//!   (`pending` / `delivered` / `quarantined`).

use rusqlite::Connection;

/// Full schema DDL applied by [`migrate`]. Each statement is idempotent via
/// `IF NOT EXISTS` so applying it to an already-migrated database is a no-op.
pub const SCHEMA_SQL: &str = "\
CREATE TABLE IF NOT EXISTS event_log (
    cell_id        TEXT    NOT NULL,
    seq            INTEGER NOT NULL,
    schema_version INTEGER NOT NULL,
    payload        BLOB    NOT NULL,
    PRIMARY KEY (cell_id, seq)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS inbox (
    cmd_id           TEXT    PRIMARY KEY,
    cell_id          TEXT    NOT NULL,
    payload          BLOB,
    payload_digest   BLOB    NOT NULL,
    outcome_kind     TEXT    NOT NULL,
    reject_reason    TEXT,
    result_seq_start INTEGER,
    result_seq_end   INTEGER,
    ack_payload      BLOB
);

CREATE TABLE IF NOT EXISTS inbox_conflict (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    cmd_id           TEXT    NOT NULL,
    attempted_digest BLOB    NOT NULL,
    accepted_digest  BLOB    NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    intent_id       TEXT    PRIMARY KEY,
    idempotency_key TEXT,
    status          TEXT    NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'delivered', 'quarantined')),
    payload         BLOB,
    UNIQUE (idempotency_key)
);
";

/// Apply the full schema to `conn`. Safe to call repeatedly (idempotent DDL).
pub fn migrate(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(SCHEMA_SQL)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{params, Connection};

    fn table_names(conn: &Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap();
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows
    }

    #[test]
    fn migrate_creates_all_four_tables() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        let names = table_names(&conn);
        for expected in ["event_log", "inbox", "inbox_conflict", "outbox"] {
            assert!(
                names.iter().any(|n| n == expected),
                "missing table {expected}; got {names:?}"
            );
        }
    }

    #[test]
    fn migrate_is_idempotent() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        // Second application must not error (IF NOT EXISTS).
        migrate(&conn).unwrap();
    }

    #[test]
    fn event_log_pk_conflict_rejected() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params!["cell-a", 1_i64, 1_i64, vec![0xDEu8, 0xAD]],
        )
        .unwrap();

        // Same (cell_id, seq) must be rejected by the primary key.
        let err = conn
            .execute(
                "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
                params!["cell-a", 1_i64, 1_i64, vec![0xBEu8, 0xEF]],
            )
            .unwrap_err();

        let sqlite_err = err.sqlite_error_code();
        assert_eq!(
            sqlite_err,
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "expected PK constraint violation, got {err:?}"
        );

        // Distinct seq for the same cell is fine; distinct cell same seq is fine.
        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params!["cell-a", 2_i64, 1_i64, vec![0x01u8]],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO event_log (cell_id, seq, schema_version, payload) VALUES (?1, ?2, ?3, ?4)",
            params!["cell-b", 1_i64, 1_i64, vec![0x02u8]],
        )
        .unwrap();
    }

    #[test]
    fn outbox_status_check_rejects_unknown_status() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        let err = conn
            .execute(
                "INSERT INTO outbox (intent_id, idempotency_key, status, payload) VALUES (?1, ?2, ?3, ?4)",
                params!["int-1", "idem-1", "bogus", Option::<Vec<u8>>::None],
            )
            .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "expected status CHECK violation, got {err:?}"
        );

        // Valid statuses are accepted.
        for status in ["pending", "delivered", "quarantined"] {
            conn.execute(
                "INSERT INTO outbox (intent_id, idempotency_key, status, payload) VALUES (?1, ?2, ?3, ?4)",
                params![format!("int-{status}"), format!("idem-{status}"), status, Option::<Vec<u8>>::None],
            )
            .unwrap();
        }
    }

    #[test]
    fn outbox_idempotency_key_unique() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        conn.execute(
            "INSERT INTO outbox (intent_id, idempotency_key, status, payload) VALUES (?1, ?2, 'pending', ?3)",
            params!["int-1", "idem-shared", Option::<Vec<u8>>::None],
        )
        .unwrap();
        let err = conn
            .execute(
                "INSERT INTO outbox (intent_id, idempotency_key, status, payload) VALUES (?1, ?2, 'pending', ?3)",
                params!["int-2", "idem-shared", Option::<Vec<u8>>::None],
            )
            .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "expected UNIQUE(idempotency_key) violation, got {err:?}"
        );
    }

    #[test]
    fn inbox_cmd_id_pk_dedup() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        conn.execute(
            "INSERT INTO inbox (cmd_id, cell_id, payload, payload_digest, outcome_kind) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params!["cmd-1", "cell-a", vec![0x01u8], vec![0xAAu8], "committed"],
        )
        .unwrap();
        let err = conn
            .execute(
                "INSERT INTO inbox (cmd_id, cell_id, payload, payload_digest, outcome_kind) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params!["cmd-1", "cell-a", vec![0x02u8], vec![0xBBu8], "rejected"],
            )
            .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "expected inbox cmd_id PK violation, got {err:?}"
        );
    }
}
