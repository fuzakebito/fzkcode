//! WAL connection helpers.
//!
//! Opens a `rusqlite::Connection` with the durability/concurrency pragmas the
//! single-writer design relies on:
//!
//! - `journal_mode=WAL`   — write-ahead logging (one writer + many readers).
//! - `foreign_keys=ON`    — enforce relational integrity.
//! - `synchronous=NORMAL` — safe with WAL; fsyncs at checkpoints, not per-commit.
//!
//! Note: `journal_mode=WAL` requires a *file-backed* database; an in-memory DB
//! silently stays in `memory` journal mode. Tests that assert WAL therefore use
//! a `tempfile`-backed path.

use std::path::Path;

use rusqlite::Connection;

use crate::schema;

/// Open a connection at `path` and apply the standard pragmas. Does NOT run the
/// schema migration — call [`open_migrated`] (or `schema::migrate`) for that.
pub fn open<P: AsRef<Path>>(path: P) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    apply_pragmas(&conn)?;
    Ok(conn)
}

/// Open a connection and run the schema migration. Convenience for callers that
/// want a ready-to-use database in one call.
pub fn open_migrated<P: AsRef<Path>>(path: P) -> rusqlite::Result<Connection> {
    let conn = open(path)?;
    schema::migrate(&conn)?;
    Ok(conn)
}

/// Apply WAL / foreign-keys / synchronous pragmas to an existing connection.
fn apply_pragmas(conn: &Connection) -> rusqlite::Result<()> {
    // `journal_mode` is a query pragma (returns the resulting mode); the others
    // are setter pragmas. `pragma_update` is the right call for setters.
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn journal_mode(conn: &Connection) -> String {
        conn.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap()
    }

    fn foreign_keys_on(conn: &Connection) -> bool {
        conn.query_row("PRAGMA foreign_keys", [], |r| r.get::<_, i64>(0))
            .unwrap()
            == 1
    }

    #[test]
    fn open_file_db_uses_wal() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fzk.db");
        let conn = open(&path).unwrap();
        assert_eq!(journal_mode(&conn).to_lowercase(), "wal");
        assert!(foreign_keys_on(&conn));
    }

    #[test]
    fn open_migrated_creates_tables_in_wal() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fzk.db");
        let conn = open_migrated(&path).unwrap();
        assert_eq!(journal_mode(&conn).to_lowercase(), "wal");

        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' \
                 AND name IN ('event_log', 'inbox', 'inbox_conflict', 'outbox')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 4, "expected all 4 tables present");
    }
}
