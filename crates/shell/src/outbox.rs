//! Outbox materialization + outbound delivery status lifecycle (I-out).
//!
//! The `outbox` table stores two different facts:
//! - the deterministic materialization of a committed [`Intent`] as a payload BLOB;
//! - the operational delivery ledger (`pending` -> `delivered` OR `quarantined`).
//!
//! The T6 schema has no `quarantine_reason` column. [`mark_quarantined`] therefore
//! accepts a reason for the runner-facing API but can only persist the terminal
//! `quarantined` status in this schema; callers that need durable reason text must
//! write it to their own operational log until a future migration adds a column.

use core::ids::{CellId, CorrelationId, ExecutorId, IdempotencyKey, IntentId};
use core::message::{Destination, Intent, IntentPayload};
use rusqlite::types::Type;
use rusqlite::{params, Connection};
use std::fmt;

const INTENT_CODEC_VERSION: u32 = 1;

const DEST_EXECUTOR: u8 = 1;
const DEST_CELL: u8 = 2;

const PAYLOAD_ECHO: u8 = 1;
const PAYLOAD_TIMER: u8 = 2;

/// Materialize outbound intents into the durable outbox.
///
/// Rows are keyed by `intent_id`; duplicate `idempotency_key` conflicts are an
/// at-least-once replay and are intentionally ignored by SQLite's UNIQUE index.
pub fn enqueue(conn: &Connection, intents: &[Intent]) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare(
        "INSERT OR IGNORE INTO outbox (intent_id, idempotency_key, status, payload) \
         VALUES (?1, ?2, 'pending', ?3)",
    )?;
    for intent in intents {
        let payload = encode_intent(intent);
        stmt.execute(params![
            intent.intent_id.as_str(),
            intent.idempotency_key.as_str(),
            payload,
        ])?;
    }
    Ok(())
}

/// Return only intents whose delivery status is still `pending`.
pub fn pending(conn: &Connection) -> rusqlite::Result<Vec<Intent>> {
    let mut stmt =
        conn.prepare("SELECT payload FROM outbox WHERE status = 'pending' ORDER BY intent_id")?;
    let rows = stmt.query_map([], |row| {
        let payload: Vec<u8> = row.get(0)?;
        decode_intent(&payload)
            .map_err(|err| rusqlite::Error::FromSqlConversionFailure(0, Type::Blob, Box::new(err)))
    })?;

    rows.collect()
}

/// Mark a pending intent delivered. Delivered and quarantined rows are terminal:
/// repeated calls are no-ops, and quarantined rows never move back to delivered.
pub fn mark_delivered(conn: &Connection, intent_id: &IntentId) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE outbox SET status = 'delivered' \
         WHERE intent_id = ?1 AND status = 'pending'",
        params![intent_id.as_str()],
    )?;
    Ok(())
}

/// Mark a pending intent quarantined. The T6 schema persists the terminal status
/// but has no reason column; `_reason` is kept in the API for runner/reporting use.
pub fn mark_quarantined(
    conn: &Connection,
    intent_id: &IntentId,
    _reason: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE outbox SET status = 'quarantined' \
         WHERE intent_id = ?1 AND status = 'pending'",
        params![intent_id.as_str()],
    )?;
    Ok(())
}

fn encode_intent(intent: &Intent) -> Vec<u8> {
    let mut buf = Vec::new();
    put_u32(&mut buf, INTENT_CODEC_VERSION);
    put_str(&mut buf, intent.intent_id.as_str());
    put_destination(&mut buf, &intent.destination);
    put_str(&mut buf, intent.correlation_id.as_str());
    put_str(&mut buf, intent.idempotency_key.as_str());
    put_payload(&mut buf, &intent.payload);
    buf
}

fn decode_intent(bytes: &[u8]) -> Result<Intent, DecodeError> {
    let mut r = Reader::new(bytes);
    let version = r.get_u32()?;
    if version != INTENT_CODEC_VERSION {
        return Err(DecodeError::UnsupportedVersion(version));
    }
    let intent = Intent {
        intent_id: IntentId::new(r.get_string()?),
        destination: r.get_destination()?,
        correlation_id: CorrelationId::new(r.get_string()?),
        idempotency_key: IdempotencyKey::new(r.get_string()?),
        payload: r.get_payload()?,
    };
    r.finish()?;
    Ok(intent)
}

fn put_u8(buf: &mut Vec<u8>, value: u8) {
    buf.push(value);
}

fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_str(buf: &mut Vec<u8>, value: &str) {
    put_u64(buf, value.len() as u64);
    buf.extend_from_slice(value.as_bytes());
}

fn put_destination(buf: &mut Vec<u8>, destination: &Destination) {
    match destination {
        Destination::Executor(executor_id) => {
            put_u8(buf, DEST_EXECUTOR);
            put_str(buf, executor_id.as_str());
        }
        Destination::Cell(cell_id) => {
            put_u8(buf, DEST_CELL);
            put_str(buf, cell_id.as_str());
        }
    }
}

fn put_payload(buf: &mut Vec<u8>, payload: &IntentPayload) {
    match payload {
        IntentPayload::Echo { message } => {
            put_u8(buf, PAYLOAD_ECHO);
            put_str(buf, message);
        }
        IntentPayload::Timer => put_u8(buf, PAYLOAD_TIMER),
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
enum DecodeError {
    UnexpectedEof,
    TrailingBytes,
    InvalidUtf8,
    StringTooLong,
    UnsupportedVersion(u32),
    UnknownDestinationTag(u8),
    UnknownPayloadTag(u8),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedEof => f.write_str("unexpected end of intent payload"),
            Self::TrailingBytes => f.write_str("trailing bytes in intent payload"),
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 in intent payload"),
            Self::StringTooLong => f.write_str("intent payload string length does not fit usize"),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported intent payload version {version}")
            }
            Self::UnknownDestinationTag(tag) => write!(f, "unknown destination tag {tag}"),
            Self::UnknownPayloadTag(tag) => write!(f, "unknown intent payload tag {tag}"),
        }
    }
}

impl std::error::Error for DecodeError {}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn finish(&self) -> Result<(), DecodeError> {
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes)
        }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(DecodeError::UnexpectedEof)?;
        if end > self.bytes.len() {
            return Err(DecodeError::UnexpectedEof);
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn get_u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    fn get_u32(&mut self) -> Result<u32, DecodeError> {
        let mut buf = [0u8; 4];
        buf.copy_from_slice(self.take(4)?);
        Ok(u32::from_be_bytes(buf))
    }

    fn get_u64(&mut self) -> Result<u64, DecodeError> {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(self.take(8)?);
        Ok(u64::from_be_bytes(buf))
    }

    fn get_string(&mut self) -> Result<String, DecodeError> {
        let len = usize::try_from(self.get_u64()?).map_err(|_| DecodeError::StringTooLong)?;
        let bytes = self.take(len)?;
        let s = std::str::from_utf8(bytes).map_err(|_| DecodeError::InvalidUtf8)?;
        Ok(s.to_owned())
    }

    fn get_destination(&mut self) -> Result<Destination, DecodeError> {
        let tag = self.get_u8()?;
        match tag {
            DEST_EXECUTOR => Ok(Destination::Executor(ExecutorId::new(self.get_string()?))),
            DEST_CELL => Ok(Destination::Cell(CellId::new(self.get_string()?))),
            _ => Err(DecodeError::UnknownDestinationTag(tag)),
        }
    }

    fn get_payload(&mut self) -> Result<IntentPayload, DecodeError> {
        let tag = self.get_u8()?;
        match tag {
            PAYLOAD_ECHO => Ok(IntentPayload::Echo {
                message: self.get_string()?,
            }),
            PAYLOAD_TIMER => Ok(IntentPayload::Timer),
            _ => Err(DecodeError::UnknownPayloadTag(tag)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema;

    fn conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    fn exec_intent(id: &str, idem: &str, corr: &str, message: &str) -> Intent {
        Intent {
            intent_id: IntentId::new(id.to_owned()),
            destination: Destination::Executor(ExecutorId::from_static("exec-1")),
            correlation_id: CorrelationId::new(corr.to_owned()),
            idempotency_key: IdempotencyKey::new(idem.to_owned()),
            payload: IntentPayload::Echo {
                message: message.to_owned(),
            },
        }
    }

    fn cell_timer_intent(id: &str, idem: &str, corr: &str) -> Intent {
        Intent {
            intent_id: IntentId::new(id.to_owned()),
            destination: Destination::Cell(CellId::from_static("cell-2")),
            correlation_id: CorrelationId::new(corr.to_owned()),
            idempotency_key: IdempotencyKey::new(idem.to_owned()),
            payload: IntentPayload::Timer,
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

    fn row_count(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM outbox", [], |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn outbox_codec_round_trips_all_intent_shapes() {
        let cases = [
            exec_intent("intent-1", "idem-1", "corr-1", "hello"),
            cell_timer_intent("intent-2", "idem-2", "corr-2"),
        ];
        for intent in cases {
            assert_eq!(decode_intent(&encode_intent(&intent)).unwrap(), intent);
        }
    }

    #[test]
    fn duplicate_idempotency_key_enqueues_once() {
        let conn = conn();
        let first = exec_intent("intent-1", "idem-shared", "corr-1", "first");
        let duplicate_idem = exec_intent("intent-2", "idem-shared", "corr-2", "second");

        enqueue(&conn, &[first.clone(), duplicate_idem]).unwrap();

        assert_eq!(row_count(&conn), 1);
        assert_eq!(pending(&conn).unwrap(), vec![first]);
    }

    #[test]
    fn lifecycle_excludes_delivered_and_quarantined_from_pending() {
        let conn = conn();
        let delivered = exec_intent("intent-1", "idem-1", "corr-1", "deliver");
        let quarantined = exec_intent("intent-2", "idem-2", "corr-2", "quarantine");
        let still_pending = cell_timer_intent("intent-3", "idem-3", "corr-3");
        enqueue(
            &conn,
            &[
                delivered.clone(),
                quarantined.clone(),
                still_pending.clone(),
            ],
        )
        .unwrap();

        mark_delivered(&conn, &delivered.intent_id).unwrap();
        mark_quarantined(&conn, &quarantined.intent_id, "executor rejected payload").unwrap();

        assert_eq!(pending(&conn).unwrap(), vec![still_pending]);
        assert_eq!(status(&conn, &delivered.intent_id), "delivered");
        assert_eq!(status(&conn, &quarantined.intent_id), "quarantined");
    }

    #[test]
    fn repeated_marks_are_idempotent_and_terminal() {
        let conn = conn();
        let delivered = exec_intent("intent-1", "idem-1", "corr-1", "deliver");
        let quarantined = exec_intent("intent-2", "idem-2", "corr-2", "quarantine");
        enqueue(&conn, &[delivered.clone(), quarantined.clone()]).unwrap();

        mark_delivered(&conn, &delivered.intent_id).unwrap();
        mark_delivered(&conn, &delivered.intent_id).unwrap();
        mark_quarantined(&conn, &delivered.intent_id, "must stay delivered").unwrap();

        mark_quarantined(&conn, &quarantined.intent_id, "first reason").unwrap();
        mark_quarantined(&conn, &quarantined.intent_id, "repeat reason").unwrap();
        mark_delivered(&conn, &quarantined.intent_id).unwrap();

        assert!(pending(&conn).unwrap().is_empty());
        assert_eq!(status(&conn, &delivered.intent_id), "delivered");
        assert_eq!(status(&conn, &quarantined.intent_id), "quarantined");
    }
}
