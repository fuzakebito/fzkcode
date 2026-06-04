//! Opaque-public [`Event`], the unforgeable [`DecidedBatch`], and the core-owned
//! canonical event codec ([`encode_event`] / [`decode_event`]). This module is the
//! structural keystone for invariant **W**.
//!
//! ## Invariant W, precisely (review item 3)
//!
//! W is NOT "no `Event` value can ever exist outside `core`". It is *"no FRESH,
//! APPENDABLE `Event`/`DecidedBatch` can be produced outside `core`/`decide`"*.
//! Two encapsulation devices enforce this:
//!
//! - **Opaque `Event`**: [`Event`] is a public newtype wrapping a *crate-private*
//!   [`EventKind`]. External crates can hold, read, and pattern-read an `Event`
//!   through its accessors ([`Event::schema_version`], [`Event::port_transition`],
//!   ...), but they cannot write an `Event::PortOpened { .. }` literal — the only
//!   constructors ([`Event::new`] and the `EventKind` variants) are `pub(crate)`.
//!   `decide` (T9) is the sole producer of fresh events.
//! - **Unforgeable `DecidedBatch`**: [`DecidedBatch`] is a public newtype whose
//!   constructor is `pub(crate)`. It is the single appendable unit; `store::append`
//!   (T17) accepts only `&DecidedBatch`. Because no public constructor exists, the
//!   shell cannot forge one from a raw `Vec<Event>`.
//!
//! ## Replay path carries no append capability
//!
//! [`encode_event`] / [`decode_event`] let the shell persist and reconstruct
//! *already-committed* events for fold/replay. [`decode_event`] yields an `Event`
//! *view* of committed bytes; it is explicitly a READ path. The reconstructed
//! `Event` cannot be wrapped into a [`DecidedBatch`] (no public constructor), so it
//! can never re-enter the log except through `decide`. Thus `decode_event` is NOT a
//! W loophole. The trybuild proof lives in T14.
//!
//! ## Canonical encoding (review item 5)
//!
//! The codec is hand-written and **canonical**: fixed one-byte variant tags, fixed
//! field order, big-endian integers, explicit `u64` length prefixes for strings, no
//! floats, no maps/sets, no `serde`. The same logical value always encodes to the
//! same bytes, and re-encoding after a decode is byte-identical. This determinism is
//! what makes the command digest (`message::command_digest`) stable.

use crate::ids::{CorrelationId, SchemaVersion, Turn};
use crate::port::{
    AllowedResponder, PortOpened, PortTransition, ResponseSchema, TerminalKind, TimeoutPolicy,
};
use std::fmt;

/// The current on-disk schema version for events. Every event the MVP produces
/// carries this version; [`decode_event`] routes its upcaster on the version it is
/// handed, rejecting any version it does not know how to read.
pub const EVENT_SCHEMA_VERSION: SchemaVersion = SchemaVersion::new(1);

// ===========================================================================
// Event taxonomy
// ===========================================================================

/// Why a [`EventKind::RejectedEvent`] was recorded.
///
/// This audit classification is intentionally separate from the (not-yet-built)
/// `decision::RejectReason`: `event` sits *below* `decision` in the dependency
/// graph (`Decision::Commit` wraps a [`DecidedBatch`]), so this module cannot name
/// that type without a cycle. `RejectedEvent` is OFF by default — `decide` does not
/// emit it in the MVP; the variant exists only so the persisted event schema is
/// forward-complete and round-trips through the codec.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum RejectedReason {
    /// The command was illegal for the current state.
    IllegalTransition,
    /// The command came from a responder that is not permitted to close the port.
    Unauthorized,
    /// The command referenced a stale epoch or turn.
    Stale,
    /// The command payload was structurally malformed.
    Malformed,
}

/// The crate-private payload of an [`Event`]. Kept `pub(crate)` so external crates
/// cannot construct a fresh event by writing a variant literal (invariant W). Every
/// variant carries a [`SchemaVersion`] so a persisted event is self-describing.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum EventKind {
    /// A new assistant turn began.
    TurnStarted {
        schema_version: SchemaVersion,
        turn: Turn,
    },
    /// The turn produced its single final assistant output (invariant L).
    TurnOutput {
        schema_version: SchemaVersion,
        turn: Turn,
    },
    /// The turn completed.
    TurnCompleted {
        schema_version: SchemaVersion,
        turn: Turn,
    },
    /// A port was opened — a new correlation now awaits a terminal (invariant C).
    PortOpened {
        schema_version: SchemaVersion,
        opened: PortOpened,
    },
    /// The port's responder reported success.
    PortSucceeded {
        schema_version: SchemaVersion,
        correlation_id: CorrelationId,
    },
    /// The port's responder reported failure.
    PortFailed {
        schema_version: SchemaVersion,
        correlation_id: CorrelationId,
    },
    /// The port timed out.
    PortTimedOut {
        schema_version: SchemaVersion,
        correlation_id: CorrelationId,
    },
    /// The port was logically cancelled.
    PortCancelled {
        schema_version: SchemaVersion,
        correlation_id: CorrelationId,
    },
    /// An injected timer correlation fired (drives `Deadline` await predicates).
    TimerFired {
        schema_version: SchemaVersion,
        correlation_id: CorrelationId,
    },
    /// An audit record of a rejected command (OFF by default — see [`RejectedReason`]).
    RejectedEvent {
        schema_version: SchemaVersion,
        reason: RejectedReason,
    },
}

/// A confirmed, immutable fact in a Cell's log.
///
/// `Event` is **opaque-public**: read/match-able through accessors but not
/// externally constructible (invariant W — see the module docs). The only way a
/// fresh event enters existence is `decide` building one inside `core`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Event(EventKind);

impl Event {
    /// Wrap a crate-private [`EventKind`]. `pub(crate)` so only `core` (ultimately
    /// `decide`, T9) can mint a fresh event.
    pub(crate) fn new(kind: EventKind) -> Self {
        Self(kind)
    }

    /// Borrow the crate-private payload (in-crate reducers/codec only).
    pub(crate) fn kind(&self) -> &EventKind {
        &self.0
    }

    /// The schema version this event was recorded under. Present on every variant.
    #[must_use]
    pub fn schema_version(&self) -> SchemaVersion {
        match &self.0 {
            EventKind::TurnStarted { schema_version, .. }
            | EventKind::TurnOutput { schema_version, .. }
            | EventKind::TurnCompleted { schema_version, .. }
            | EventKind::PortOpened { schema_version, .. }
            | EventKind::PortSucceeded { schema_version, .. }
            | EventKind::PortFailed { schema_version, .. }
            | EventKind::PortTimedOut { schema_version, .. }
            | EventKind::PortCancelled { schema_version, .. }
            | EventKind::TimerFired { schema_version, .. }
            | EventKind::RejectedEvent { schema_version, .. } => *schema_version,
        }
    }

    /// The turn this event refers to, for the three lifecycle variants. `None` for
    /// port/timer/rejected events.
    #[must_use]
    pub fn turn(&self) -> Option<Turn> {
        match &self.0 {
            EventKind::TurnStarted { turn, .. }
            | EventKind::TurnOutput { turn, .. }
            | EventKind::TurnCompleted { turn, .. } => Some(*turn),
            _ => None,
        }
    }

    /// The correlation this event concerns, if any. `Some` for `PortOpened`, the
    /// four terminal variants, and `TimerFired`; `None` for lifecycle/rejected events.
    #[must_use]
    pub fn correlation_id(&self) -> Option<&CorrelationId> {
        match &self.0 {
            EventKind::PortOpened { opened, .. } => Some(&opened.correlation_id),
            EventKind::PortSucceeded { correlation_id, .. }
            | EventKind::PortFailed { correlation_id, .. }
            | EventKind::PortTimedOut { correlation_id, .. }
            | EventKind::PortCancelled { correlation_id, .. }
            | EventKind::TimerFired { correlation_id, .. } => Some(correlation_id),
            _ => None,
        }
    }

    /// The full [`PortOpened`] payload, only for a `PortOpened` event.
    #[must_use]
    pub fn port_opened(&self) -> Option<&PortOpened> {
        match &self.0 {
            EventKind::PortOpened { opened, .. } => Some(opened),
            _ => None,
        }
    }

    /// How this event closes a port, for the four terminal variants. `None`
    /// otherwise — note `TimerFired` is deliberately NOT a terminal (it drives the
    /// `Deadline` predicate; `decide` translates a fired timer into a `PortTimedOut`).
    #[must_use]
    pub fn terminal_kind(&self) -> Option<TerminalKind> {
        match &self.0 {
            EventKind::PortSucceeded { .. } => Some(TerminalKind::Succeeded),
            EventKind::PortFailed { .. } => Some(TerminalKind::Failed),
            EventKind::PortTimedOut { .. } => Some(TerminalKind::TimedOut),
            EventKind::PortCancelled { .. } => Some(TerminalKind::Cancelled),
            _ => None,
        }
    }

    /// Whether this event closes a port (one of the four terminal variants).
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        self.terminal_kind().is_some()
    }

    /// The T5 bridge: distil this event into a [`PortTransition`] for the shared
    /// [`crate::port::PortTracker`] reducer (used by `evolve`/`projection`).
    ///
    /// `PortOpened` → [`PortTransition::Open`]; the four terminal variants →
    /// [`PortTransition::Terminal`]. Every other event (lifecycle, `TimerFired`,
    /// `RejectedEvent`) is not a port-lifecycle transition and yields `None`.
    #[must_use]
    pub fn port_transition(&self) -> Option<PortTransition<'_>> {
        match &self.0 {
            EventKind::PortOpened { opened, .. } => Some(PortTransition::Open(opened)),
            EventKind::PortSucceeded { correlation_id, .. } => Some(PortTransition::Terminal {
                correlation_id,
                kind: TerminalKind::Succeeded,
            }),
            EventKind::PortFailed { correlation_id, .. } => Some(PortTransition::Terminal {
                correlation_id,
                kind: TerminalKind::Failed,
            }),
            EventKind::PortTimedOut { correlation_id, .. } => Some(PortTransition::Terminal {
                correlation_id,
                kind: TerminalKind::TimedOut,
            }),
            EventKind::PortCancelled { correlation_id, .. } => Some(PortTransition::Terminal {
                correlation_id,
                kind: TerminalKind::Cancelled,
            }),
            _ => None,
        }
    }
}

/// The single appendable unit (invariant W). Public so the shell can pass it to
/// `store::append`, but its constructor is `pub(crate)`: only `decide` (T9) inside
/// `core` can produce one. There is intentionally no public `new`/`from`, no
/// `events_mut`, and no way to wrap a decoded/replayed [`Event`] into a batch.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DecidedBatch(Vec<Event>);

impl DecidedBatch {
    /// Build an appendable batch from freshly-decided events. `pub(crate)` so only
    /// `core` (`decide`, T9; and these unit tests) can construct one. `allow(dead_code)`
    /// holds until T9's production caller lands; removing it would break `-D warnings`.
    #[allow(dead_code)]
    pub(crate) fn new(events: Vec<Event>) -> Self {
        Self(events)
    }

    /// Read-only borrow of the batch's events. This is the ONLY public surface of
    /// `DecidedBatch`; it grants no way to append or to mint a new batch.
    #[must_use]
    pub fn events(&self) -> &[Event] {
        &self.0
    }

    /// Number of events in the batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the batch is empty (a `NoOp`-shaped commit).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

// ===========================================================================
// Decode errors
// ===========================================================================

/// A malformed or unreadable persisted event encountered by [`decode_event`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum DecodeError {
    /// The buffer ended before a field could be fully read.
    UnexpectedEof,
    /// Bytes remained after a complete event was decoded.
    TrailingBytes,
    /// A length-prefixed string was not valid UTF-8.
    InvalidUtf8,
    /// An unknown event variant tag.
    UnknownEventTag(u8),
    /// An unknown [`AllowedResponder`] tag inside a `PortOpened` payload.
    UnknownResponderTag(u8),
    /// An unknown [`ResponseSchema`] tag inside a `PortOpened` payload.
    UnknownResponseSchemaTag(u8),
    /// An unknown [`TimeoutPolicy`] tag inside a `PortOpened` payload.
    UnknownTimeoutTag(u8),
    /// An unknown [`RejectedReason`] tag.
    UnknownRejectedReasonTag(u8),
    /// The handed schema version has no known decoder (upcaster miss).
    UnsupportedSchemaVersion(SchemaVersion),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::UnexpectedEof => write!(f, "unexpected end of event bytes"),
            DecodeError::TrailingBytes => write!(f, "trailing bytes after event"),
            DecodeError::InvalidUtf8 => write!(f, "invalid utf-8 in length-prefixed string"),
            DecodeError::UnknownEventTag(t) => write!(f, "unknown event tag {t}"),
            DecodeError::UnknownResponderTag(t) => write!(f, "unknown responder tag {t}"),
            DecodeError::UnknownResponseSchemaTag(t) => {
                write!(f, "unknown response_schema tag {t}")
            }
            DecodeError::UnknownTimeoutTag(t) => write!(f, "unknown timeout_policy tag {t}"),
            DecodeError::UnknownRejectedReasonTag(t) => {
                write!(f, "unknown rejected reason tag {t}")
            }
            DecodeError::UnsupportedSchemaVersion(v) => {
                write!(f, "unsupported schema version {v:?}")
            }
        }
    }
}

impl std::error::Error for DecodeError {}

// ===========================================================================
// Canonical codec primitives (pub(crate) — reused by `message`)
// ===========================================================================

// --- variant / sub-enum tags (fixed, never reordered) ---
const TAG_TURN_STARTED: u8 = 1;
const TAG_TURN_OUTPUT: u8 = 2;
const TAG_TURN_COMPLETED: u8 = 3;
const TAG_PORT_OPENED: u8 = 4;
const TAG_PORT_SUCCEEDED: u8 = 5;
const TAG_PORT_FAILED: u8 = 6;
const TAG_PORT_TIMED_OUT: u8 = 7;
const TAG_PORT_CANCELLED: u8 = 8;
const TAG_TIMER_FIRED: u8 = 9;
const TAG_REJECTED_EVENT: u8 = 10;

const RESPONDER_CELL: u8 = 1;
const RESPONDER_EXECUTOR: u8 = 2;

const SCHEMA_ECHO: u8 = 1;
const SCHEMA_TIMER: u8 = 2;

const TIMEOUT_NONE: u8 = 0;
const TIMEOUT_DEADLINE: u8 = 1;

const REASON_ILLEGAL: u8 = 1;
const REASON_UNAUTHORIZED: u8 = 2;
const REASON_STALE: u8 = 3;
const REASON_MALFORMED: u8 = 4;

/// Append a single byte.
pub(crate) fn put_u8(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

/// Append a big-endian `u32`.
pub(crate) fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_be_bytes());
}

/// Append a big-endian `u64`.
pub(crate) fn put_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_be_bytes());
}

/// Append a length-prefixed string: `u64` big-endian byte length, then the bytes.
pub(crate) fn put_str(buf: &mut Vec<u8>, s: &str) {
    put_u64(buf, s.len() as u64);
    buf.extend_from_slice(s.as_bytes());
}

/// Append a canonical [`AllowedResponder`]: a one-byte tag then the wrapped id.
/// Shared by event `PortOpened` encoding and command `allowed_responder_claim`.
pub(crate) fn put_allowed_responder(buf: &mut Vec<u8>, responder: &AllowedResponder) {
    match responder {
        AllowedResponder::Cell(cell_id) => {
            put_u8(buf, RESPONDER_CELL);
            put_str(buf, cell_id.as_str());
        }
        AllowedResponder::Executor(executor_id) => {
            put_u8(buf, RESPONDER_EXECUTOR);
            put_str(buf, executor_id.as_str());
        }
    }
}

fn put_response_schema(buf: &mut Vec<u8>, schema: ResponseSchema) {
    let tag = match schema {
        ResponseSchema::Echo => SCHEMA_ECHO,
        ResponseSchema::Timer => SCHEMA_TIMER,
    };
    put_u8(buf, tag);
}

fn put_timeout_policy(buf: &mut Vec<u8>, policy: &TimeoutPolicy) {
    match policy {
        TimeoutPolicy::None => put_u8(buf, TIMEOUT_NONE),
        TimeoutPolicy::Deadline { timer } => {
            put_u8(buf, TIMEOUT_DEADLINE);
            put_str(buf, timer.as_str());
        }
    }
}

fn put_port_opened(buf: &mut Vec<u8>, opened: &PortOpened) {
    put_str(buf, opened.correlation_id.as_str());
    put_str(buf, opened.logical_port_id.as_str());
    put_allowed_responder(buf, &opened.allowed_responder);
    put_response_schema(buf, opened.response_schema);
    put_timeout_policy(buf, &opened.timeout_policy);
    put_u64(buf, opened.parent_turn.get());
    put_u64(buf, opened.epoch.get());
    put_str(buf, opened.idempotency_key.as_str());
}

/// A bounds-checked cursor over canonical bytes. Every read either advances the
/// cursor or returns a [`DecodeError`]; it never panics.
pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let end = self.pos.checked_add(n).ok_or(DecodeError::UnexpectedEof)?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or(DecodeError::UnexpectedEof)?;
        self.pos = end;
        Ok(slice)
    }

    pub(crate) fn get_u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn get_u32(&mut self) -> Result<u32, DecodeError> {
        let b: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| DecodeError::UnexpectedEof)?;
        Ok(u32::from_be_bytes(b))
    }

    pub(crate) fn get_u64(&mut self) -> Result<u64, DecodeError> {
        let b: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| DecodeError::UnexpectedEof)?;
        Ok(u64::from_be_bytes(b))
    }

    pub(crate) fn get_str(&mut self) -> Result<String, DecodeError> {
        let len = self.get_u64()? as usize;
        let bytes = self.take(len)?;
        let s = std::str::from_utf8(bytes).map_err(|_| DecodeError::InvalidUtf8)?;
        Ok(s.to_owned())
    }

    /// Assert the cursor is exhausted — catches trailing-byte corruption.
    fn finish(&self) -> Result<(), DecodeError> {
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes)
        }
    }
}

fn get_allowed_responder(r: &mut Reader<'_>) -> Result<AllowedResponder, DecodeError> {
    use crate::ids::{CellId, ExecutorId};
    match r.get_u8()? {
        RESPONDER_CELL => Ok(AllowedResponder::Cell(CellId::new(r.get_str()?))),
        RESPONDER_EXECUTOR => Ok(AllowedResponder::Executor(ExecutorId::new(r.get_str()?))),
        other => Err(DecodeError::UnknownResponderTag(other)),
    }
}

fn get_response_schema(r: &mut Reader<'_>) -> Result<ResponseSchema, DecodeError> {
    match r.get_u8()? {
        SCHEMA_ECHO => Ok(ResponseSchema::Echo),
        SCHEMA_TIMER => Ok(ResponseSchema::Timer),
        other => Err(DecodeError::UnknownResponseSchemaTag(other)),
    }
}

fn get_timeout_policy(r: &mut Reader<'_>) -> Result<TimeoutPolicy, DecodeError> {
    match r.get_u8()? {
        TIMEOUT_NONE => Ok(TimeoutPolicy::None),
        TIMEOUT_DEADLINE => Ok(TimeoutPolicy::Deadline {
            timer: CorrelationId::new(r.get_str()?),
        }),
        other => Err(DecodeError::UnknownTimeoutTag(other)),
    }
}

fn get_port_opened(r: &mut Reader<'_>) -> Result<PortOpened, DecodeError> {
    use crate::ids::{Epoch, IdempotencyKey, LogicalPortId};
    Ok(PortOpened {
        correlation_id: CorrelationId::new(r.get_str()?),
        logical_port_id: LogicalPortId::new(r.get_str()?),
        allowed_responder: get_allowed_responder(r)?,
        response_schema: get_response_schema(r)?,
        timeout_policy: get_timeout_policy(r)?,
        parent_turn: Turn::new(r.get_u64()?),
        epoch: Epoch::new(r.get_u64()?),
        idempotency_key: IdempotencyKey::new(r.get_str()?),
    })
}

// ===========================================================================
// Event codec
// ===========================================================================

/// Canonically encode a committed event for persistence. The bytes are
/// self-describing (`[schema_version u32][variant tag u8][fields…]`) and
/// deterministic — identical events always produce identical bytes.
#[must_use]
pub fn encode_event(event: &Event) -> Vec<u8> {
    let mut buf = Vec::new();
    put_u32(&mut buf, event.schema_version().get());
    match event.kind() {
        EventKind::TurnStarted { turn, .. } => {
            put_u8(&mut buf, TAG_TURN_STARTED);
            put_u64(&mut buf, turn.get());
        }
        EventKind::TurnOutput { turn, .. } => {
            put_u8(&mut buf, TAG_TURN_OUTPUT);
            put_u64(&mut buf, turn.get());
        }
        EventKind::TurnCompleted { turn, .. } => {
            put_u8(&mut buf, TAG_TURN_COMPLETED);
            put_u64(&mut buf, turn.get());
        }
        EventKind::PortOpened { opened, .. } => {
            put_u8(&mut buf, TAG_PORT_OPENED);
            put_port_opened(&mut buf, opened);
        }
        EventKind::PortSucceeded { correlation_id, .. } => {
            put_u8(&mut buf, TAG_PORT_SUCCEEDED);
            put_str(&mut buf, correlation_id.as_str());
        }
        EventKind::PortFailed { correlation_id, .. } => {
            put_u8(&mut buf, TAG_PORT_FAILED);
            put_str(&mut buf, correlation_id.as_str());
        }
        EventKind::PortTimedOut { correlation_id, .. } => {
            put_u8(&mut buf, TAG_PORT_TIMED_OUT);
            put_str(&mut buf, correlation_id.as_str());
        }
        EventKind::PortCancelled { correlation_id, .. } => {
            put_u8(&mut buf, TAG_PORT_CANCELLED);
            put_str(&mut buf, correlation_id.as_str());
        }
        EventKind::TimerFired { correlation_id, .. } => {
            put_u8(&mut buf, TAG_TIMER_FIRED);
            put_str(&mut buf, correlation_id.as_str());
        }
        EventKind::RejectedEvent { reason, .. } => {
            put_u8(&mut buf, TAG_REJECTED_EVENT);
            let reason_tag = match reason {
                RejectedReason::IllegalTransition => REASON_ILLEGAL,
                RejectedReason::Unauthorized => REASON_UNAUTHORIZED,
                RejectedReason::Stale => REASON_STALE,
                RejectedReason::Malformed => REASON_MALFORMED,
            };
            put_u8(&mut buf, reason_tag);
        }
    }
    buf
}

/// Reconstruct a committed event from its persisted bytes for fold/replay.
///
/// `schema_version` is the upcaster selector (the value the shell stored in the
/// `event_log.schema_version` column); a version with no known decoder yields
/// [`DecodeError::UnsupportedSchemaVersion`]. The reconstructed event is a READ-only
/// view — it carries no append capability and cannot be wrapped into a
/// [`DecidedBatch`].
///
/// # Errors
/// Returns a [`DecodeError`] if `schema_version` is unsupported or the bytes are
/// malformed (truncated, unknown tag, invalid UTF-8, or trailing bytes).
pub fn decode_event(schema_version: SchemaVersion, bytes: &[u8]) -> Result<Event, DecodeError> {
    if schema_version != EVENT_SCHEMA_VERSION {
        return Err(DecodeError::UnsupportedSchemaVersion(schema_version));
    }
    let mut r = Reader::new(bytes);
    let sv = SchemaVersion::new(r.get_u32()?);
    if sv != EVENT_SCHEMA_VERSION {
        return Err(DecodeError::UnsupportedSchemaVersion(sv));
    }
    let tag = r.get_u8()?;
    let kind = match tag {
        TAG_TURN_STARTED => EventKind::TurnStarted {
            schema_version: sv,
            turn: Turn::new(r.get_u64()?),
        },
        TAG_TURN_OUTPUT => EventKind::TurnOutput {
            schema_version: sv,
            turn: Turn::new(r.get_u64()?),
        },
        TAG_TURN_COMPLETED => EventKind::TurnCompleted {
            schema_version: sv,
            turn: Turn::new(r.get_u64()?),
        },
        TAG_PORT_OPENED => EventKind::PortOpened {
            schema_version: sv,
            opened: get_port_opened(&mut r)?,
        },
        TAG_PORT_SUCCEEDED => EventKind::PortSucceeded {
            schema_version: sv,
            correlation_id: CorrelationId::new(r.get_str()?),
        },
        TAG_PORT_FAILED => EventKind::PortFailed {
            schema_version: sv,
            correlation_id: CorrelationId::new(r.get_str()?),
        },
        TAG_PORT_TIMED_OUT => EventKind::PortTimedOut {
            schema_version: sv,
            correlation_id: CorrelationId::new(r.get_str()?),
        },
        TAG_PORT_CANCELLED => EventKind::PortCancelled {
            schema_version: sv,
            correlation_id: CorrelationId::new(r.get_str()?),
        },
        TAG_TIMER_FIRED => EventKind::TimerFired {
            schema_version: sv,
            correlation_id: CorrelationId::new(r.get_str()?),
        },
        TAG_REJECTED_EVENT => {
            let reason = match r.get_u8()? {
                REASON_ILLEGAL => RejectedReason::IllegalTransition,
                REASON_UNAUTHORIZED => RejectedReason::Unauthorized,
                REASON_STALE => RejectedReason::Stale,
                REASON_MALFORMED => RejectedReason::Malformed,
                other => return Err(DecodeError::UnknownRejectedReasonTag(other)),
            };
            EventKind::RejectedEvent {
                schema_version: sv,
                reason,
            }
        }
        other => return Err(DecodeError::UnknownEventTag(other)),
    };
    r.finish()?;
    Ok(Event::new(kind))
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Crate-private constructors so in-crate tests (and, later, `decide`) can mint
    //! sample events/batches without exposing a public W loophole.
    use super::{DecidedBatch, Event, EventKind, RejectedReason, EVENT_SCHEMA_VERSION};
    use crate::ids::{CorrelationId, Turn};
    use crate::port::PortOpened;

    pub(crate) fn turn_started(turn: Turn) -> Event {
        Event::new(EventKind::TurnStarted {
            schema_version: EVENT_SCHEMA_VERSION,
            turn,
        })
    }

    pub(crate) fn turn_output(turn: Turn) -> Event {
        Event::new(EventKind::TurnOutput {
            schema_version: EVENT_SCHEMA_VERSION,
            turn,
        })
    }

    pub(crate) fn turn_completed(turn: Turn) -> Event {
        Event::new(EventKind::TurnCompleted {
            schema_version: EVENT_SCHEMA_VERSION,
            turn,
        })
    }

    pub(crate) fn port_opened(opened: PortOpened) -> Event {
        Event::new(EventKind::PortOpened {
            schema_version: EVENT_SCHEMA_VERSION,
            opened,
        })
    }

    pub(crate) fn port_succeeded(correlation_id: CorrelationId) -> Event {
        Event::new(EventKind::PortSucceeded {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id,
        })
    }

    pub(crate) fn port_failed(correlation_id: CorrelationId) -> Event {
        Event::new(EventKind::PortFailed {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id,
        })
    }

    pub(crate) fn port_timed_out(correlation_id: CorrelationId) -> Event {
        Event::new(EventKind::PortTimedOut {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id,
        })
    }

    pub(crate) fn port_cancelled(correlation_id: CorrelationId) -> Event {
        Event::new(EventKind::PortCancelled {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id,
        })
    }

    pub(crate) fn timer_fired(correlation_id: CorrelationId) -> Event {
        Event::new(EventKind::TimerFired {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id,
        })
    }

    pub(crate) fn rejected(reason: RejectedReason) -> Event {
        Event::new(EventKind::RejectedEvent {
            schema_version: EVENT_SCHEMA_VERSION,
            reason,
        })
    }

    pub(crate) fn batch(events: Vec<Event>) -> DecidedBatch {
        DecidedBatch::new(events)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use crate::ids::{CellId, Epoch, ExecutorId, IdempotencyKey, LogicalPortId};
    use crate::port::{AllowedResponder, PortTransition};
    use proptest::prelude::*;

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn sample_port_opened(corr: &str) -> PortOpened {
        PortOpened {
            correlation_id: cid(corr),
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
            response_schema: ResponseSchema::Echo,
            timeout_policy: TimeoutPolicy::Deadline { timer: cid("t1") },
            parent_turn: Turn::new(7),
            epoch: Epoch::new(3),
            idempotency_key: IdempotencyKey::from_static("idem"),
        }
    }

    /// Every MVP event variant, for exhaustive round-trip coverage.
    fn all_variants() -> Vec<Event> {
        vec![
            turn_started(Turn::new(1)),
            turn_output(Turn::new(2)),
            turn_completed(Turn::new(3)),
            port_opened(sample_port_opened("c1")),
            port_succeeded(cid("c2")),
            port_failed(cid("c3")),
            port_timed_out(cid("c4")),
            port_cancelled(cid("c5")),
            timer_fired(cid("t9")),
            rejected(RejectedReason::Unauthorized),
        ]
    }

    // ---- round-trip: encode∘decode == identity for every variant -----------

    #[test]
    fn encode_decode_roundtrips_every_variant() {
        for ev in all_variants() {
            let bytes = encode_event(&ev);
            let back = decode_event(ev.schema_version(), &bytes).expect("decodes");
            assert_eq!(back, ev, "round-trip mismatch for {ev:?}");
        }
    }

    #[test]
    fn port_opened_roundtrips_with_cell_responder_and_no_timeout() {
        let opened = PortOpened {
            allowed_responder: AllowedResponder::Cell(CellId::from_static("owner")),
            response_schema: ResponseSchema::Timer,
            timeout_policy: TimeoutPolicy::None,
            ..sample_port_opened("cX")
        };
        let ev = port_opened(opened);
        let bytes = encode_event(&ev);
        assert_eq!(decode_event(ev.schema_version(), &bytes).unwrap(), ev);
    }

    // ---- canonical: deterministic + re-encode-after-decode is identical ----

    #[test]
    fn encoding_is_deterministic_and_reencode_stable() {
        for ev in all_variants() {
            let a = encode_event(&ev);
            let b = encode_event(&ev);
            assert_eq!(a, b, "encode not deterministic for {ev:?}");
            let decoded = decode_event(ev.schema_version(), &a).unwrap();
            let reencoded = encode_event(&decoded);
            assert_eq!(a, reencoded, "re-encode after decode differs for {ev:?}");
        }
    }

    // ---- decode error surface ---------------------------------------------

    #[test]
    fn decode_rejects_unsupported_schema_version() {
        let ev = turn_started(Turn::new(1));
        let bytes = encode_event(&ev);
        let bad = SchemaVersion::new(999);
        assert_eq!(
            decode_event(bad, &bytes),
            Err(DecodeError::UnsupportedSchemaVersion(bad))
        );
    }

    #[test]
    fn decode_rejects_truncated_bytes() {
        let bytes = encode_event(&turn_started(Turn::new(1)));
        let truncated = &bytes[..bytes.len() - 1];
        assert_eq!(
            decode_event(EVENT_SCHEMA_VERSION, truncated),
            Err(DecodeError::UnexpectedEof)
        );
    }

    #[test]
    fn decode_rejects_empty_bytes() {
        assert_eq!(
            decode_event(EVENT_SCHEMA_VERSION, &[]),
            Err(DecodeError::UnexpectedEof)
        );
    }

    #[test]
    fn decode_rejects_unknown_event_tag() {
        let mut buf = Vec::new();
        put_u32(&mut buf, EVENT_SCHEMA_VERSION.get());
        put_u8(&mut buf, 250); // not a real tag
        assert_eq!(
            decode_event(EVENT_SCHEMA_VERSION, &buf),
            Err(DecodeError::UnknownEventTag(250))
        );
    }

    #[test]
    fn decode_rejects_trailing_bytes() {
        let mut bytes = encode_event(&turn_completed(Turn::new(5)));
        bytes.push(0xFF);
        assert_eq!(
            decode_event(EVENT_SCHEMA_VERSION, &bytes),
            Err(DecodeError::TrailingBytes)
        );
    }

    #[test]
    fn decode_rejects_invalid_utf8_in_correlation() {
        // hand-build a PortSucceeded whose correlation string is invalid UTF-8
        let mut buf = Vec::new();
        put_u32(&mut buf, EVENT_SCHEMA_VERSION.get());
        put_u8(&mut buf, 5); // TAG_PORT_SUCCEEDED
        put_u64(&mut buf, 2); // length 2
        buf.extend_from_slice(&[0xFF, 0xFE]); // invalid utf-8
        assert_eq!(
            decode_event(EVENT_SCHEMA_VERSION, &buf),
            Err(DecodeError::InvalidUtf8)
        );
    }

    #[test]
    fn decode_rejects_unknown_responder_tag() {
        let mut buf = Vec::new();
        put_u32(&mut buf, EVENT_SCHEMA_VERSION.get());
        put_u8(&mut buf, 4); // TAG_PORT_OPENED
        put_str(&mut buf, "corr");
        put_str(&mut buf, "lp");
        put_u8(&mut buf, 99); // bogus responder tag
        assert_eq!(
            decode_event(EVENT_SCHEMA_VERSION, &buf),
            Err(DecodeError::UnknownResponderTag(99))
        );
    }

    // ---- accessors --------------------------------------------------------

    #[test]
    fn accessors_expose_read_fields() {
        let opened = sample_port_opened("c1");
        let ev = port_opened(opened.clone());
        assert_eq!(ev.schema_version(), EVENT_SCHEMA_VERSION);
        assert_eq!(ev.correlation_id(), Some(&cid("c1")));
        assert_eq!(ev.port_opened(), Some(&opened));
        assert_eq!(ev.terminal_kind(), None);
        assert!(!ev.is_terminal());
        assert_eq!(ev.turn(), None);

        let started = turn_started(Turn::new(4));
        assert_eq!(started.turn(), Some(Turn::new(4)));
        assert_eq!(started.correlation_id(), None);
        assert_eq!(started.port_opened(), None);
    }

    #[test]
    fn terminal_kind_maps_each_terminal_variant() {
        assert_eq!(
            port_succeeded(cid("a")).terminal_kind(),
            Some(TerminalKind::Succeeded)
        );
        assert_eq!(
            port_failed(cid("a")).terminal_kind(),
            Some(TerminalKind::Failed)
        );
        assert_eq!(
            port_timed_out(cid("a")).terminal_kind(),
            Some(TerminalKind::TimedOut)
        );
        assert_eq!(
            port_cancelled(cid("a")).terminal_kind(),
            Some(TerminalKind::Cancelled)
        );
        // TimerFired is NOT a terminal.
        assert_eq!(timer_fired(cid("t")).terminal_kind(), None);
        assert!(!timer_fired(cid("t")).is_terminal());
    }

    // ---- port_transition bridge (T5 contract) -----------------------------

    #[test]
    fn port_transition_bridges_open_and_terminals() {
        let opened = sample_port_opened("c1");
        let ev = port_opened(opened.clone());
        match ev.port_transition() {
            Some(PortTransition::Open(p)) => assert_eq!(p, &opened),
            other => panic!("expected Open, got {other:?}"),
        }

        let term = port_failed(cid("c2"));
        match term.port_transition() {
            Some(PortTransition::Terminal {
                correlation_id,
                kind,
            }) => {
                assert_eq!(correlation_id, &cid("c2"));
                assert_eq!(kind, TerminalKind::Failed);
            }
            other => panic!("expected Terminal, got {other:?}"),
        }
    }

    #[test]
    fn port_transition_is_none_for_lifecycle_timer_and_rejected() {
        assert!(turn_started(Turn::new(1)).port_transition().is_none());
        assert!(turn_output(Turn::new(1)).port_transition().is_none());
        assert!(turn_completed(Turn::new(1)).port_transition().is_none());
        assert!(timer_fired(cid("t")).port_transition().is_none());
        assert!(rejected(RejectedReason::Stale).port_transition().is_none());
    }

    // ---- DecidedBatch encapsulation ---------------------------------------

    #[test]
    fn decided_batch_exposes_read_only_events() {
        let events = all_variants();
        let b = batch(events.clone());
        assert_eq!(b.len(), events.len());
        assert!(!b.is_empty());
        assert_eq!(b.events(), events.as_slice());

        let empty = batch(Vec::new());
        assert!(empty.is_empty());
        assert_eq!(empty.len(), 0);
    }

    // ---- property: round-trip over generated events -----------------------

    fn arb_correlation() -> impl Strategy<Value = CorrelationId> {
        "[a-z0-9]{1,12}".prop_map(CorrelationId::new)
    }

    fn arb_event() -> impl Strategy<Value = Event> {
        let lifecycle = (0u8..3, any::<u64>()).prop_map(|(k, t)| match k {
            0 => turn_started(Turn::new(t)),
            1 => turn_output(Turn::new(t)),
            _ => turn_completed(Turn::new(t)),
        });
        let terminals = (0u8..5, arb_correlation()).prop_map(|(k, c)| match k {
            0 => port_succeeded(c),
            1 => port_failed(c),
            2 => port_timed_out(c),
            3 => port_cancelled(c),
            _ => timer_fired(c),
        });
        let opened = (
            arb_correlation(),
            "[a-z]{1,6}",
            any::<bool>(),
            any::<u64>(),
            any::<u64>(),
        )
            .prop_map(|(corr, lp, is_cell, turn, epoch)| {
                let responder = if is_cell {
                    AllowedResponder::Cell(CellId::new(lp.clone()))
                } else {
                    AllowedResponder::Executor(ExecutorId::new(lp.clone()))
                };
                port_opened(PortOpened {
                    correlation_id: corr,
                    logical_port_id: LogicalPortId::new(lp),
                    allowed_responder: responder,
                    response_schema: ResponseSchema::Echo,
                    timeout_policy: TimeoutPolicy::None,
                    parent_turn: Turn::new(turn),
                    epoch: Epoch::new(epoch),
                    idempotency_key: IdempotencyKey::from_static("k"),
                })
            });
        prop_oneof![lifecycle, terminals, opened]
    }

    proptest! {
        #[test]
        fn roundtrip_property(ev in arb_event()) {
            let bytes = encode_event(&ev);
            let back = decode_event(ev.schema_version(), &bytes).unwrap();
            prop_assert_eq!(back, ev);
        }

        #[test]
        fn reencode_is_byte_identical(ev in arb_event()) {
            let a = encode_event(&ev);
            let decoded = decode_event(ev.schema_version(), &a).unwrap();
            let b = encode_event(&decoded);
            prop_assert_eq!(a, b);
        }
    }
}
