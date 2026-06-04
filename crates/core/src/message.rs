//! `Message = Command | Intent`, the concrete payload enums, and the canonical
//! command codec used to derive a stable [`CommandDigest`].
//!
//! ## Two directions, two idempotency keys
//!
//! - **Inbound** ([`Command`]) is the only input that can change a Cell's state.
//!   Inbound idempotency is keyed solely on [`Command::cmd_id`] (the inbox primary
//!   key, T18). `Command` deliberately has NO separate `idempotency_key` field —
//!   `cmd_id` *is* the inbound key (review item N).
//! - **Outbound** ([`Intent`]) is a request to the outside world / another Cell.
//!   Outbound idempotency is [`Intent::idempotency_key`] (the outbox UNIQUE key, T19).
//!
//! A result `Command`'s `cmd_id` is derived deterministically from the originating
//! `Intent.idempotency_key` via [`cmd_id_from_idempotency_key`], so an at-least-once
//! executor redelivery collapses to one inbox row (invariant I).
//!
//! ## Canonical command digest (review item 5)
//!
//! [`encode_command_canonical`] emits the same hand-written, length-prefixed,
//! big-endian, fixed-order byte format as the event codec ([`crate::event`]). It
//! encodes every field the inbox hashes — but NOT `cmd_id` — so
//! [`command_digest`] is stable for equal commands and changes when any hashed
//! field changes. The inbox uses this digest to detect a same-`cmd_id`/different-
//! content conflict (T18); `cmd_id` is excluded because the digest's whole job is to
//! distinguish two commands that share a `cmd_id`.

use crate::event::{put_allowed_responder, put_str, put_u32, put_u64, put_u8};
use crate::ids::{
    CellId, CmdId, CorrelationId, Epoch, ExecutorId, IdempotencyKey, IntentId, SchemaVersion, Seq,
    Turn,
};
use crate::port::{AllowedResponder, TerminalKind};

/// The schema version tag prefixed onto every canonical command encoding. Bumping
/// it changes every digest, which is the intended signal that the canonical command
/// format has changed.
pub const MESSAGE_SCHEMA_VERSION: SchemaVersion = SchemaVersion::new(1);

// ===========================================================================
// Payloads
// ===========================================================================

/// What an inbound [`Command`] asks the Cell to do. A closed, typed enum — never a
/// JSON blob or free-form string.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum CommandPayload {
    /// Begin a new assistant turn (e.g. a user prompt arriving as a Command).
    StartTurn,
    /// Emit the turn's single final assistant output (invariant L; a 2nd is
    /// rejected by `decide`, T9).
    SubmitOutput,
    /// A correlated result closing an open port. `decide` (T9) validates the
    /// responder/epoch/turn before accepting `outcome` as the port's one terminal.
    PortResult {
        /// How the responder reports the port terminated.
        outcome: TerminalKind,
    },
}

/// What an outbound [`Intent`] asks an executor / Cell to do. A closed, typed enum.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum IntentPayload {
    /// Ask the echo stub executor to echo `message` back as a correlated result.
    Echo {
        /// The text to echo.
        message: String,
    },
    /// Ask the timer stub executor to fire a `TimerFired` result after its
    /// injected (deterministic, no wall-clock) deadline elapses.
    Timer,
}

/// Where an [`Intent`] is routed. Mirrors [`AllowedResponder`] so a derived intent's
/// destination lines up with the port's permitted responder.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Destination {
    /// An out-of-process executor (the MVP echo/timer stubs).
    Executor(ExecutorId),
    /// Another Cell in this process.
    Cell(CellId),
}

// ===========================================================================
// Command / Intent / Message
// ===========================================================================

/// The sole input that can change a Cell's state. `cmd_id` is the inbound
/// idempotency key; there is no separate `idempotency_key` field (review item N).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Command {
    /// Inbound identity AND inbound idempotency key (inbox PK, T18).
    pub cmd_id: CmdId,
    /// The Cell this command targets.
    pub cell_id: CellId,
    /// The correlation a result command closes; `None` for non-result commands.
    pub correlation_id: Option<CorrelationId>,
    /// What the command asks for.
    pub payload: CommandPayload,
    /// The projection revision the issuer observed (stale-projection reject, future).
    pub observed_revision: Option<Seq>,
    /// The epoch a result command claims; validated against `OpenPortMeta.epoch` (T9).
    pub target_epoch: Option<Epoch>,
    /// The turn a result command claims; validated against `OpenPortMeta.parent_turn` (T9).
    pub parent_turn: Option<Turn>,
    /// Who the issuer claims to be when closing a port; validated against
    /// `OpenPortMeta.allowed_responder` (T9). `None` for non-result commands.
    pub allowed_responder_claim: Option<AllowedResponder>,
}

/// An outbound request. Produced only by `derive_effects` (T10) from committed
/// events — `decide` never returns an `Intent`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Intent {
    /// Outbound identity.
    pub intent_id: IntentId,
    /// Where to route this intent.
    pub destination: Destination,
    /// The correlation whose result will come back as a `Command`.
    pub correlation_id: CorrelationId,
    /// Outbound idempotency key (outbox UNIQUE, T19).
    pub idempotency_key: IdempotencyKey,
    /// What the intent asks for.
    pub payload: IntentPayload,
}

/// An envelope: inbound [`Command`] or outbound [`Intent`] — direction is the only
/// difference.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Message {
    /// An inbound state-changing command.
    Command(Command),
    /// An outbound request to the world / another Cell.
    Intent(Intent),
}

// ===========================================================================
// Command digest
// ===========================================================================

/// A stable, deterministic digest of a [`Command`]'s content (excluding `cmd_id`).
///
/// Backed by FNV-1a/64 over the canonical bytes: deterministic, version-independent
/// (the algorithm is fixed here, unlike `std`'s `DefaultHasher`), and dependency-
/// free. It is non-cryptographic; its only job is detecting that two commands
/// sharing a `cmd_id` differ in content (inbox conflict detection, T18). The opaque
/// newtype lets the digest widen to a crypto hash later without touching callers.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct CommandDigest(Vec<u8>);

impl CommandDigest {
    /// The raw digest bytes, for storage in the inbox `payload_digest` column (T18).
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume into the owned digest bytes.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

// --- canonical sub-tags (fixed, never reordered) ---
const OPT_NONE: u8 = 0;
const OPT_SOME: u8 = 1;

const PAYLOAD_START_TURN: u8 = 1;
const PAYLOAD_SUBMIT_OUTPUT: u8 = 2;
const PAYLOAD_PORT_RESULT: u8 = 3;

const TERMINAL_SUCCEEDED: u8 = 1;
const TERMINAL_FAILED: u8 = 2;
const TERMINAL_TIMED_OUT: u8 = 3;
const TERMINAL_CANCELLED: u8 = 4;

fn put_opt_str(buf: &mut Vec<u8>, value: Option<&str>) {
    match value {
        None => put_u8(buf, OPT_NONE),
        Some(s) => {
            put_u8(buf, OPT_SOME);
            put_str(buf, s);
        }
    }
}

fn put_opt_u64(buf: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => put_u8(buf, OPT_NONE),
        Some(n) => {
            put_u8(buf, OPT_SOME);
            put_u64(buf, n);
        }
    }
}

fn put_opt_responder(buf: &mut Vec<u8>, value: Option<&AllowedResponder>) {
    match value {
        None => put_u8(buf, OPT_NONE),
        Some(r) => {
            put_u8(buf, OPT_SOME);
            put_allowed_responder(buf, r);
        }
    }
}

fn put_terminal_kind(buf: &mut Vec<u8>, kind: TerminalKind) {
    let tag = match kind {
        TerminalKind::Succeeded => TERMINAL_SUCCEEDED,
        TerminalKind::Failed => TERMINAL_FAILED,
        TerminalKind::TimedOut => TERMINAL_TIMED_OUT,
        TerminalKind::Cancelled => TERMINAL_CANCELLED,
    };
    put_u8(buf, tag);
}

fn put_command_payload(buf: &mut Vec<u8>, payload: &CommandPayload) {
    match payload {
        CommandPayload::StartTurn => put_u8(buf, PAYLOAD_START_TURN),
        CommandPayload::SubmitOutput => put_u8(buf, PAYLOAD_SUBMIT_OUTPUT),
        CommandPayload::PortResult { outcome } => {
            put_u8(buf, PAYLOAD_PORT_RESULT);
            put_terminal_kind(buf, *outcome);
        }
    }
}

/// Canonically encode the hashed field-set of a [`Command`] — every field EXCEPT
/// `cmd_id`, in fixed order, prefixed by [`MESSAGE_SCHEMA_VERSION`]. Deterministic:
/// identical content always yields identical bytes.
#[must_use]
pub fn encode_command_canonical(cmd: &Command) -> Vec<u8> {
    let mut buf = Vec::new();
    put_u32(&mut buf, MESSAGE_SCHEMA_VERSION.get());
    put_str(&mut buf, cmd.cell_id.as_str());
    put_opt_str(
        &mut buf,
        cmd.correlation_id.as_ref().map(CorrelationId::as_str),
    );
    put_command_payload(&mut buf, &cmd.payload);
    put_opt_u64(&mut buf, cmd.observed_revision.map(Seq::get));
    put_opt_u64(&mut buf, cmd.target_epoch.map(Epoch::get));
    put_opt_u64(&mut buf, cmd.parent_turn.map(Turn::get));
    put_opt_responder(&mut buf, cmd.allowed_responder_claim.as_ref());
    buf
}

/// The stable content digest of a command (excludes `cmd_id`). See [`CommandDigest`].
#[must_use]
pub fn command_digest(cmd: &Command) -> CommandDigest {
    let canonical = encode_command_canonical(cmd);
    CommandDigest(fnv1a64(&canonical).to_be_bytes().to_vec())
}

/// Derive a result command's `cmd_id` deterministically from the originating
/// intent's idempotency key (the T22 contract). The mapping is injective — distinct
/// keys yield distinct `cmd_id`s — so an at-least-once redelivery of the same intent
/// produces the SAME `cmd_id` and collapses to one inbox row (invariant I).
#[must_use]
pub fn cmd_id_from_idempotency_key(key: &IdempotencyKey) -> CmdId {
    CmdId::new(format!("result:{}", key.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_command() -> Command {
        Command {
            cmd_id: CmdId::from_static("cmd-1"),
            cell_id: CellId::from_static("cell-1"),
            correlation_id: Some(CorrelationId::from_static("corr-1")),
            payload: CommandPayload::PortResult {
                outcome: TerminalKind::Succeeded,
            },
            observed_revision: Some(Seq::new(5)),
            target_epoch: Some(Epoch::new(0)),
            parent_turn: Some(Turn::new(7)),
            allowed_responder_claim: Some(AllowedResponder::Executor(ExecutorId::from_static(
                "exec",
            ))),
        }
    }

    // ---- canonical encoding is deterministic ------------------------------

    #[test]
    fn canonical_encoding_is_deterministic() {
        let cmd = base_command();
        assert_eq!(
            encode_command_canonical(&cmd),
            encode_command_canonical(&cmd)
        );
    }

    #[test]
    fn canonical_encoding_starts_with_schema_version() {
        let bytes = encode_command_canonical(&base_command());
        assert_eq!(&bytes[..4], &MESSAGE_SCHEMA_VERSION.get().to_be_bytes());
    }

    // ---- cmd_id is excluded from the digest -------------------------------

    #[test]
    fn canonical_digest_excludes_cmd_id() {
        let a = base_command();
        let mut b = base_command();
        b.cmd_id = CmdId::from_static("totally-different");
        assert_eq!(
            encode_command_canonical(&a),
            encode_command_canonical(&b),
            "canonical bytes must ignore cmd_id"
        );
        assert_eq!(
            command_digest(&a),
            command_digest(&b),
            "digest must ignore cmd_id"
        );
    }

    // ---- equal commands -> equal digest -----------------------------------

    #[test]
    fn canonical_digest_stable_for_equal_commands() {
        assert_eq!(
            command_digest(&base_command()),
            command_digest(&base_command())
        );
    }

    // ---- any hashed-field change -> different digest -----------------------

    #[test]
    fn canonical_digest_changes_on_cell_id() {
        let mut m = base_command();
        m.cell_id = CellId::from_static("cell-2");
        assert_ne!(command_digest(&base_command()), command_digest(&m));
    }

    #[test]
    fn canonical_digest_changes_on_correlation_id() {
        let mut some_other = base_command();
        some_other.correlation_id = Some(CorrelationId::from_static("corr-2"));
        assert_ne!(command_digest(&base_command()), command_digest(&some_other));

        let mut none = base_command();
        none.correlation_id = None;
        assert_ne!(command_digest(&base_command()), command_digest(&none));
    }

    #[test]
    fn canonical_digest_changes_on_payload() {
        let mut start = base_command();
        start.payload = CommandPayload::StartTurn;
        assert_ne!(command_digest(&base_command()), command_digest(&start));

        let mut failed = base_command();
        failed.payload = CommandPayload::PortResult {
            outcome: TerminalKind::Failed,
        };
        assert_ne!(command_digest(&base_command()), command_digest(&failed));
    }

    #[test]
    fn canonical_digest_changes_on_observed_revision() {
        let mut changed = base_command();
        changed.observed_revision = Some(Seq::new(6));
        assert_ne!(command_digest(&base_command()), command_digest(&changed));

        let mut none = base_command();
        none.observed_revision = None;
        assert_ne!(command_digest(&base_command()), command_digest(&none));
    }

    #[test]
    fn canonical_digest_changes_on_target_epoch() {
        let mut changed = base_command();
        changed.target_epoch = Some(Epoch::new(1));
        assert_ne!(command_digest(&base_command()), command_digest(&changed));
    }

    #[test]
    fn canonical_digest_changes_on_parent_turn() {
        let mut changed = base_command();
        changed.parent_turn = Some(Turn::new(8));
        assert_ne!(command_digest(&base_command()), command_digest(&changed));
    }

    #[test]
    fn canonical_digest_changes_on_responder_claim() {
        let mut changed = base_command();
        changed.allowed_responder_claim = Some(AllowedResponder::Cell(CellId::from_static("c")));
        assert_ne!(command_digest(&base_command()), command_digest(&changed));

        let mut none = base_command();
        none.allowed_responder_claim = None;
        assert_ne!(command_digest(&base_command()), command_digest(&none));
    }

    // ---- avoid the Some(x)/None ambiguity: option tag separates them -------

    #[test]
    fn option_presence_is_distinguished_from_value() {
        // A None correlation must not collide with Some("") — the option tag differs.
        let mut empty_some = base_command();
        empty_some.correlation_id = Some(CorrelationId::from_static(""));
        let mut none = base_command();
        none.correlation_id = None;
        assert_ne!(command_digest(&empty_some), command_digest(&none));
    }

    // ---- cmd_id derivation is deterministic and injective -----------------

    #[test]
    fn cmd_id_derivation_is_deterministic() {
        let key = IdempotencyKey::from_static("idem-abc");
        assert_eq!(
            cmd_id_from_idempotency_key(&key),
            cmd_id_from_idempotency_key(&key)
        );
    }

    #[test]
    fn cmd_id_derivation_is_injective() {
        let a = cmd_id_from_idempotency_key(&IdempotencyKey::from_static("k1"));
        let b = cmd_id_from_idempotency_key(&IdempotencyKey::from_static("k2"));
        assert_ne!(a, b);
    }

    // ---- Message envelope wraps both directions ---------------------------

    #[test]
    fn message_wraps_command_and_intent() {
        let cmd = base_command();
        let intent = Intent {
            intent_id: IntentId::from_static("i-1"),
            destination: Destination::Executor(ExecutorId::from_static("exec")),
            correlation_id: CorrelationId::from_static("corr-1"),
            idempotency_key: IdempotencyKey::from_static("idem-1"),
            payload: IntentPayload::Echo {
                message: "hi".to_owned(),
            },
        };
        match Message::Command(cmd.clone()) {
            Message::Command(c) => assert_eq!(c, cmd),
            Message::Intent(_) => panic!("expected Command"),
        }
        match Message::Intent(intent.clone()) {
            Message::Intent(i) => assert_eq!(i, intent),
            Message::Command(_) => panic!("expected Intent"),
        }
    }
}
