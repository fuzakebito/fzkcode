//! Inbound idempotency ledger keyed solely on `Command::cmd_id` (invariant I).
//!
//! The inbox owns same-`cmd_id` replay classification before `decide` runs:
//! no row is fresh, a same canonical digest is a duplicate with the prior
//! persisted outcome, and a different digest is a conflict audit case. Conflicts
//! are appended to `inbox_conflict`; the accepted `inbox` row is never updated.

use std::error::Error;
use std::fmt;

use core::decision::RejectReason;
use core::ids::Seq;
use core::message::{command_digest, encode_command_canonical, Command};
use rusqlite::types::Type;
use rusqlite::{params, Connection, OptionalExtension};

const OUTCOME_COMMITTED: &str = "committed";
const OUTCOME_REJECTED: &str = "rejected";
const OUTCOME_NOOP: &str = "noop";

/// Inbox classification for an inbound command before it reaches `decide`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ConsumeClass {
    /// No accepted row exists for this `cmd_id`; the writer may process it.
    Fresh,
    /// The same `cmd_id` and same canonical payload digest was already accepted.
    Duplicate { prior_outcome: InboxOutcome },
    /// The same `cmd_id` was accepted with a different canonical payload digest.
    Conflict,
}

/// The immutable result persisted for an accepted command.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum InboxOutcome {
    /// The command committed events in the inclusive sequence range and produced
    /// an acknowledgement payload for replay to duplicate deliveries.
    Committed {
        result_seq_start: Seq,
        result_seq_end: Seq,
        ack: Vec<u8>,
    },
    /// The command was accepted and rejected without appending events.
    Rejected { reason: RejectReason },
    /// The command was accepted and had no durable effect.
    NoOp,
}

#[derive(Debug)]
struct InboxDecodeError(String);

impl fmt::Display for InboxDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for InboxDecodeError {}

/// Classify `cmd` against the accepted-command inbox row keyed by `cmd.cmd_id`.
pub fn classify(conn: &Connection, cmd: &Command) -> rusqlite::Result<ConsumeClass> {
    let prior = conn
        .query_row(
            "SELECT payload_digest, outcome_kind, reject_reason, result_seq_start, result_seq_end, ack_payload \
             FROM inbox WHERE cmd_id = ?1",
            params![cmd.cmd_id.as_str()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    decode_outcome(
                        row.get::<_, String>(1)?.as_str(),
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, Option<Vec<u8>>>(5)?,
                    )?,
                ))
            },
        )
        .optional()?;

    let Some((prior_digest, prior_outcome)) = prior else {
        return Ok(ConsumeClass::Fresh);
    };

    if prior_digest == command_digest(cmd).as_bytes() {
        Ok(ConsumeClass::Duplicate { prior_outcome })
    } else {
        Ok(ConsumeClass::Conflict)
    }
}

/// Persist the immutable accepted-command outcome row for `cmd`.
///
/// This is intentionally a plain `INSERT`: callers must classify first, and an
/// attempted second accepted row for the same `cmd_id` is rejected by SQLite's
/// primary key rather than overwriting the prior outcome.
pub fn record_outcome(
    conn: &Connection,
    cmd: &Command,
    outcome: &InboxOutcome,
) -> rusqlite::Result<()> {
    let payload = encode_command_canonical(cmd);
    let digest = command_digest(cmd).into_bytes();
    let encoded = EncodedOutcome::from(outcome);

    conn.execute(
        "INSERT INTO inbox (cmd_id, cell_id, payload, payload_digest, outcome_kind, \
         reject_reason, result_seq_start, result_seq_end, ack_payload) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            cmd.cmd_id.as_str(),
            cmd.cell_id.as_str(),
            payload,
            digest,
            encoded.kind,
            encoded.reject_reason,
            encoded.result_seq_start,
            encoded.result_seq_end,
            encoded.ack_payload,
        ],
    )?;
    Ok(())
}

/// Append a same-`cmd_id`/different-payload conflict attempt to the audit ledger.
///
/// `accepted_digest` is the digest from the already-accepted inbox row. The
/// attempted digest is always recomputed with `core::command_digest(cmd)`; this
/// function never mutates the accepted row.
pub fn record_conflict(
    conn: &Connection,
    cmd: &Command,
    accepted_digest: &[u8],
) -> rusqlite::Result<()> {
    let attempted_digest = command_digest(cmd).into_bytes();
    conn.execute(
        "INSERT INTO inbox_conflict (cmd_id, attempted_digest, accepted_digest) \
         VALUES (?1, ?2, ?3)",
        params![cmd.cmd_id.as_str(), attempted_digest, accepted_digest],
    )?;
    Ok(())
}

/// Fetch the accepted digest for `cmd.cmd_id`, if any. This is a narrow helper for
/// writers that classify a conflict and then append the audit row.
pub fn accepted_digest(conn: &Connection, cmd: &Command) -> rusqlite::Result<Option<Vec<u8>>> {
    conn.query_row(
        "SELECT payload_digest FROM inbox WHERE cmd_id = ?1",
        params![cmd.cmd_id.as_str()],
        |row| row.get(0),
    )
    .optional()
}

struct EncodedOutcome {
    kind: &'static str,
    reject_reason: Option<&'static str>,
    result_seq_start: Option<i64>,
    result_seq_end: Option<i64>,
    ack_payload: Option<Vec<u8>>,
}

impl From<&InboxOutcome> for EncodedOutcome {
    fn from(outcome: &InboxOutcome) -> Self {
        match outcome {
            InboxOutcome::Committed {
                result_seq_start,
                result_seq_end,
                ack,
            } => Self {
                kind: OUTCOME_COMMITTED,
                reject_reason: None,
                result_seq_start: Some(seq_to_i64(*result_seq_start)),
                result_seq_end: Some(seq_to_i64(*result_seq_end)),
                ack_payload: Some(ack.clone()),
            },
            InboxOutcome::Rejected { reason } => Self {
                kind: OUTCOME_REJECTED,
                reject_reason: Some(encode_reject_reason(*reason)),
                result_seq_start: None,
                result_seq_end: None,
                ack_payload: None,
            },
            InboxOutcome::NoOp => Self {
                kind: OUTCOME_NOOP,
                reject_reason: None,
                result_seq_start: None,
                result_seq_end: None,
                ack_payload: None,
            },
        }
    }
}

fn decode_outcome(
    kind: &str,
    reject_reason: Option<String>,
    result_seq_start: Option<i64>,
    result_seq_end: Option<i64>,
    ack_payload: Option<Vec<u8>>,
) -> rusqlite::Result<InboxOutcome> {
    match kind {
        OUTCOME_COMMITTED => {
            let start = required_i64(kind, "result_seq_start", result_seq_start)?;
            let end = required_i64(kind, "result_seq_end", result_seq_end)?;
            Ok(InboxOutcome::Committed {
                result_seq_start: i64_to_seq(start, "result_seq_start")?,
                result_seq_end: i64_to_seq(end, "result_seq_end")?,
                ack: ack_payload.unwrap_or_default(),
            })
        }
        OUTCOME_REJECTED => Ok(InboxOutcome::Rejected {
            reason: decode_reject_reason(
                reject_reason
                    .as_deref()
                    .ok_or_else(|| decode_err("rejected inbox row missing reject_reason"))?,
            )?,
        }),
        OUTCOME_NOOP => Ok(InboxOutcome::NoOp),
        other => Err(decode_err(format!("unknown inbox outcome_kind {other:?}"))),
    }
}

fn required_i64(kind: &str, column: &str, value: Option<i64>) -> rusqlite::Result<i64> {
    value.ok_or_else(|| decode_err(format!("{kind} inbox row missing {column}")))
}

fn seq_to_i64(seq: Seq) -> i64 {
    i64::try_from(seq.get()).expect("Seq value exceeds SQLite INTEGER range")
}

fn i64_to_seq(value: i64, column: &str) -> rusqlite::Result<Seq> {
    let value =
        u64::try_from(value).map_err(|_| decode_err(format!("{column} is negative: {value}")))?;
    Ok(Seq::new(value))
}

fn encode_reject_reason(reason: RejectReason) -> &'static str {
    match reason {
        RejectReason::IllegalTransition => "IllegalTransition",
        RejectReason::DuplicateConflict => "DuplicateConflict",
        RejectReason::UnauthorizedResponder => "UnauthorizedResponder",
        RejectReason::StaleEpoch => "StaleEpoch",
        RejectReason::StaleTurn => "StaleTurn",
        RejectReason::TerminalAlreadyClosed => "TerminalAlreadyClosed",
        RejectReason::DuplicateTurnOutput => "DuplicateTurnOutput",
        RejectReason::MalformedPayload => "MalformedPayload",
    }
}

fn decode_reject_reason(reason: &str) -> rusqlite::Result<RejectReason> {
    match reason {
        "IllegalTransition" => Ok(RejectReason::IllegalTransition),
        "DuplicateConflict" => Ok(RejectReason::DuplicateConflict),
        "UnauthorizedResponder" => Ok(RejectReason::UnauthorizedResponder),
        "StaleEpoch" => Ok(RejectReason::StaleEpoch),
        "StaleTurn" => Ok(RejectReason::StaleTurn),
        "TerminalAlreadyClosed" => Ok(RejectReason::TerminalAlreadyClosed),
        "DuplicateTurnOutput" => Ok(RejectReason::DuplicateTurnOutput),
        "MalformedPayload" => Ok(RejectReason::MalformedPayload),
        other => Err(decode_err(format!("unknown inbox reject_reason {other:?}"))),
    }
}

fn decode_err(message: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        0,
        Type::Text,
        Box::new(InboxDecodeError(message.into())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema;
    use core::ids::{CellId, CmdId, CorrelationId, Epoch, ExecutorId, Turn};
    use core::port::{AllowedResponder, TerminalKind};

    fn migrated_conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        schema::migrate(&conn).unwrap();
        conn
    }

    fn command(cmd_id: &'static str) -> Command {
        Command {
            cmd_id: CmdId::from_static(cmd_id),
            cell_id: CellId::from_static("cell-1"),
            correlation_id: Some(CorrelationId::from_static("corr-1")),
            payload: core::message::CommandPayload::PortResult {
                outcome: TerminalKind::Succeeded,
            },
            observed_revision: Some(Seq::new(5)),
            target_epoch: Some(Epoch::new(0)),
            parent_turn: Some(Turn::new(1)),
            allowed_responder_claim: Some(AllowedResponder::Executor(ExecutorId::from_static(
                "exec-1",
            ))),
        }
    }

    fn conflicting_command() -> Command {
        let mut cmd = command("cmd-1");
        cmd.payload = core::message::CommandPayload::PortResult {
            outcome: TerminalKind::Failed,
        };
        cmd
    }

    fn accepted_row(conn: &Connection, cmd_id: &str) -> (Vec<u8>, String, Option<String>) {
        conn.query_row(
            "SELECT payload_digest, outcome_kind, reject_reason FROM inbox WHERE cmd_id = ?1",
            params![cmd_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    }

    #[test]
    fn duplicate_identical_cmd_replays_prior_committed_outcome() {
        let conn = migrated_conn();
        let cmd = command("cmd-1");
        let outcome = InboxOutcome::Committed {
            result_seq_start: Seq::new(10),
            result_seq_end: Seq::new(12),
            ack: b"ack-1".to_vec(),
        };

        assert_eq!(classify(&conn, &cmd).unwrap(), ConsumeClass::Fresh);
        record_outcome(&conn, &cmd, &outcome).unwrap();

        assert_eq!(
            classify(&conn, &cmd).unwrap(),
            ConsumeClass::Duplicate {
                prior_outcome: outcome
            }
        );
    }

    #[test]
    fn different_payload_conflict_is_audited_and_accepted_row_is_unchanged() {
        let conn = migrated_conn();
        let accepted = command("cmd-1");
        let conflict = conflicting_command();
        let outcome = InboxOutcome::Committed {
            result_seq_start: Seq::new(3),
            result_seq_end: Seq::new(3),
            ack: b"ok".to_vec(),
        };

        record_outcome(&conn, &accepted, &outcome).unwrap();
        let before = accepted_row(&conn, "cmd-1");
        assert_eq!(classify(&conn, &conflict).unwrap(), ConsumeClass::Conflict);

        let accepted_digest = accepted_digest(&conn, &conflict).unwrap().unwrap();
        record_conflict(&conn, &conflict, &accepted_digest).unwrap();

        assert_eq!(accepted_row(&conn, "cmd-1"), before);
        let audit: (String, Vec<u8>, Vec<u8>) = conn
            .query_row(
                "SELECT cmd_id, attempted_digest, accepted_digest FROM inbox_conflict",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(audit.0, "cmd-1");
        assert_eq!(audit.1, command_digest(&conflict).into_bytes());
        assert_eq!(audit.2, before.0);
    }

    #[test]
    fn rejected_outcome_is_persisted_and_replayed() {
        let conn = migrated_conn();
        let cmd = command("cmd-reject");
        let outcome = InboxOutcome::Rejected {
            reason: RejectReason::UnauthorizedResponder,
        };

        record_outcome(&conn, &cmd, &outcome).unwrap();

        assert_eq!(
            classify(&conn, &cmd).unwrap(),
            ConsumeClass::Duplicate {
                prior_outcome: outcome
            }
        );
    }

    #[test]
    fn noop_outcome_is_persisted_and_replayed() {
        let conn = migrated_conn();
        let cmd = command("cmd-noop");

        record_outcome(&conn, &cmd, &InboxOutcome::NoOp).unwrap();

        assert_eq!(
            classify(&conn, &cmd).unwrap(),
            ConsumeClass::Duplicate {
                prior_outcome: InboxOutcome::NoOp
            }
        );
    }

    #[test]
    fn accepted_row_stores_core_canonical_payload_and_digest() {
        let conn = migrated_conn();
        let cmd = command("cmd-canonical");

        record_outcome(&conn, &cmd, &InboxOutcome::NoOp).unwrap();

        let stored: (Vec<u8>, Vec<u8>) = conn
            .query_row(
                "SELECT payload, payload_digest FROM inbox WHERE cmd_id = ?1",
                params![cmd.cmd_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored.0, encode_command_canonical(&cmd));
        assert_eq!(stored.1, command_digest(&cmd).into_bytes());
    }
}
