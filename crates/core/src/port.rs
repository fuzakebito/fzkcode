//! Port payload, terminal classification, `OpenPortMeta`, and the shared
//! `PortTracker` lifecycle reducer.
//!
//! A *Port* is an open correlation: a `decide` step opens one when it dispatches
//! an Intent that expects a correlated result, and the matching terminal event
//! closes it exactly once. The payload of the opening event ([`PortOpened`])
//! pins invariant **C** ("only the permitted responder may close a port") via
//! [`AllowedResponder`], and pins the await/timeout shape via [`TimeoutPolicy`]
//! and [`ResponseSchema`].
//!
//! ## One reducer, no drift (review item 6)
//!
//! [`PortTracker`] is the *single* port-lifecycle reducer. The same reducer
//! drives both the authoritative `State::AwaitingPorts.open` map (via `evolve`,
//! T8) and the derived routing read-model (`core::projection`, T11). Because
//! both fold through this one type, `State.open` and the projection cannot
//! diverge.
//!
//! ## Bridging to `Event` (T3) without a circular dependency
//!
//! `core::event` (T3) is not implemented yet, so this module does **not** depend
//! on `Event`. Instead it exposes the port lifecycle as small, event-agnostic
//! operations: [`PortTracker::open`] / [`PortTracker::terminal`] (total folds)
//! and their `*_checked` counterparts (replay-strict folds). When T3 lands,
//! `evolve`/`projection` translate each port-relevant `Event` into a
//! [`PortTransition`] (`PortOpened` → `Open`; `PortSucceeded|PortFailed|
//! PortTimedOut|PortCancelled` → `Terminal { kind }`) and feed it to
//! [`PortTracker::apply`] / [`PortTracker::apply_checked`]. No `Event` type is
//! required here, so T5 does not block on T3.

use std::collections::BTreeMap;
use std::fmt;

use crate::ids::{CellId, CorrelationId, Epoch, ExecutorId, IdempotencyKey, LogicalPortId, Turn};

/// Who is permitted to close a port (invariant C).
///
/// A terminal event for a correlation is only legitimate if it originates from
/// the responder recorded here when the port was opened. The `decide` step (T9)
/// validates the claimed responder of an incoming result `Command` against the
/// `allowed_responder` stored in `OpenPortMeta`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum AllowedResponder {
    /// Another Cell in the same process is the permitted responder.
    Cell(CellId),
    /// An out-of-process executor is the permitted responder.
    Executor(ExecutorId),
}

/// How a port may be closed by timeout.
///
/// `Deadline` is driven by an injected `TimerFired` event (no wall clock), so
/// timeout behaviour is deterministic across restart/replay. The `timer`
/// correlation is itself a port whose closure satisfies a `Deadline` await
/// predicate (see [`crate::await_predicate`]).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum TimeoutPolicy {
    /// The port never times out on its own.
    None,
    /// The port is bounded by a timer correlation; its firing closes the port.
    Deadline { timer: CorrelationId },
}

/// A small, closed tag describing the expected response shape of a port.
///
/// This is intentionally a closed enum, NOT a general JSON-schema validator: the
/// MVP only needs to distinguish the two stub-executor response kinds. New
/// shapes are added as variants, never as dynamic schema documents.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum ResponseSchema {
    /// An echoed text payload (the echo stub executor).
    Echo,
    /// A timer-fired signal (a `Deadline`-bounded port).
    Timer,
}

/// The payload carried by a `PortOpened` event (T3 will wrap this in `Event`).
///
/// Field set is fixed per `CONCEPT.md:208-216`. This is a value type with no
/// construction logic of its own; all ids are supplied by the caller.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct PortOpened {
    /// The correlation this port tracks (unique per open instance).
    pub correlation_id: CorrelationId,
    /// The stable logical port name, independent of the correlation instance.
    pub logical_port_id: LogicalPortId,
    /// Who is permitted to close this port (invariant C).
    pub allowed_responder: AllowedResponder,
    /// The expected response shape (closed tag, not a schema document).
    pub response_schema: ResponseSchema,
    /// The timeout discipline for this port.
    pub timeout_policy: TimeoutPolicy,
    /// The turn that opened this port; a closing result must claim the same turn.
    pub parent_turn: Turn,
    /// The cell epoch at open time; a stale-epoch result is rejected (T9).
    pub epoch: Epoch,
    /// The outbound idempotency key of the originating Intent.
    pub idempotency_key: IdempotencyKey,
}

/// The subset of [`PortOpened`] that the folded `State` and `decide` need.
///
/// `State::AwaitingPorts.open` stores `BTreeMap<CorrelationId, OpenPortMeta>`
/// (T4). `decide` (T9) reads `allowed_responder`, `epoch`, and `parent_turn`
/// from here to validate an incoming result `Command`, faithful to CONCEPT's
/// `decide(state, command)` signature (no separate projection input).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct OpenPortMeta {
    /// The stable logical port name.
    pub logical_port_id: LogicalPortId,
    /// Who is permitted to close this port.
    pub allowed_responder: AllowedResponder,
    /// The epoch at open time (stale-epoch validation).
    pub epoch: Epoch,
    /// The turn that opened this port (stale-turn validation).
    pub parent_turn: Turn,
}

impl From<&PortOpened> for OpenPortMeta {
    /// Project the four fields `State`/`decide` care about out of a full
    /// [`PortOpened`] payload. Copies `logical_port_id`, `allowed_responder`,
    /// `epoch`, and `parent_turn`; drops the rest.
    fn from(opened: &PortOpened) -> Self {
        Self {
            logical_port_id: opened.logical_port_id.clone(),
            allowed_responder: opened.allowed_responder.clone(),
            epoch: opened.epoch,
            parent_turn: opened.parent_turn,
        }
    }
}

/// How a port was closed — the classification of a terminal event.
///
/// Corresponds one-to-one to the future terminal `Event` variants T3 will add:
/// `PortSucceeded` → [`TerminalKind::Succeeded`], `PortFailed` →
/// [`TerminalKind::Failed`], `PortTimedOut` → [`TerminalKind::TimedOut`],
/// `PortCancelled` → [`TerminalKind::Cancelled`]. A port has at most one
/// terminal (terminal-once, invariant C).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum TerminalKind {
    /// The responder reported success (`PortSucceeded`).
    Succeeded,
    /// The responder reported failure (`PortFailed`).
    Failed,
    /// The port timed out (`PortTimedOut`).
    TimedOut,
    /// The port was logically cancelled (`PortCancelled`).
    Cancelled,
}

/// A port-lifecycle transition distilled from an `Event` (T3).
///
/// This is the bridge that lets `evolve`/`projection` drive [`PortTracker`]
/// without this module depending on `core::event`. Each port-relevant event maps
/// to exactly one transition; non-port events map to none and are ignored by the
/// tracker. Borrows its data so folding does not require cloning the event.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PortTransition<'a> {
    /// A `PortOpened` event opening a new correlation.
    Open(&'a PortOpened),
    /// A terminal event closing an existing correlation.
    Terminal {
        /// The correlation being closed.
        correlation_id: &'a CorrelationId,
        /// How it was closed.
        kind: TerminalKind,
    },
}

/// A structurally-impossible port event encountered during a *checked* fold.
///
/// Returned only by the `*_checked` reducer methods, which `fold_checked` (T8,
/// review item 4) uses for on-disk replay so a corrupt/impossible persisted log
/// surfaces as an error instead of being silently absorbed. The *total* methods
/// never produce this — they tolerate the same situations as no-ops.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PortReplayError {
    /// `PortOpened` for a correlation that is already open or already terminal.
    DuplicateOpen {
        /// The offending correlation.
        correlation_id: CorrelationId,
    },
    /// A terminal event for a correlation that was never opened.
    TerminalWithoutOpen {
        /// The offending correlation.
        correlation_id: CorrelationId,
    },
    /// A terminal event for a correlation that is already terminal.
    AlreadyTerminal {
        /// The offending correlation.
        correlation_id: CorrelationId,
    },
}

impl fmt::Display for PortReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PortReplayError::DuplicateOpen { correlation_id } => {
                write!(f, "duplicate PortOpened for correlation {correlation_id:?}")
            }
            PortReplayError::TerminalWithoutOpen { correlation_id } => {
                write!(
                    f,
                    "terminal for never-opened correlation {correlation_id:?}"
                )
            }
            PortReplayError::AlreadyTerminal { correlation_id } => {
                write!(
                    f,
                    "terminal for already-terminal correlation {correlation_id:?}"
                )
            }
        }
    }
}

impl std::error::Error for PortReplayError {}

/// The single shared port-lifecycle reducer (review item 6).
///
/// Tracks every correlation a Cell has opened, partitioned into still-`open`
/// (with its [`OpenPortMeta`]) and `terminal` (with its [`TerminalKind`]), plus
/// the owning Cell for each correlation (used by dispatch routing, T21).
///
/// Two fold disciplines share one set of transition rules:
/// - **total** ([`open`](Self::open) / [`terminal`](Self::terminal) /
///   [`apply`](Self::apply)) — never panics, never errors. Duplicate opens and
///   redundant/never-opened terminals are absorbed as no-ops (first observation
///   wins). Used for in-memory `State` fold and projection.
/// - **checked** ([`open_checked`](Self::open_checked) /
///   [`terminal_checked`](Self::terminal_checked) /
///   [`apply_checked`](Self::apply_checked)) — identical successful behaviour,
///   but a structurally-impossible event returns [`PortReplayError`]. Used by
///   on-disk replay (`fold_checked`, T8) so a corrupt log cannot be silently
///   accepted.
///
/// Only `BTreeMap` is used, so iteration order is deterministic (invariant D).
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct PortTracker {
    open: BTreeMap<CorrelationId, OpenPortMeta>,
    terminal: BTreeMap<CorrelationId, TerminalKind>,
    owner: BTreeMap<CorrelationId, CellId>,
}

impl PortTracker {
    /// An empty tracker (no known correlations).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    // ---- total fold ------------------------------------------------------

    /// Apply one port transition with **total** semantics (never errors).
    ///
    /// This is the entry point `evolve` (T8) and `projection` (T11) call once
    /// they have mapped an `Event` to a [`PortTransition`].
    pub fn apply(&mut self, cell_id: &CellId, transition: PortTransition<'_>) {
        match transition {
            PortTransition::Open(opened) => self.open(cell_id, opened),
            PortTransition::Terminal {
                correlation_id,
                kind,
            } => {
                self.terminal(correlation_id, kind);
            }
        }
    }

    /// Open a port — **total**. If the correlation is already known (open or
    /// terminal) this is a no-op: the first observation wins, so re-applying the
    /// same `PortOpened` during a fold is idempotent.
    pub fn open(&mut self, cell_id: &CellId, opened: &PortOpened) {
        let correlation_id = &opened.correlation_id;
        if self.is_known(correlation_id) {
            return;
        }
        self.open
            .insert(correlation_id.clone(), OpenPortMeta::from(opened));
        self.owner.insert(correlation_id.clone(), cell_id.clone());
    }

    /// Close a port — **total**. First terminal wins:
    /// - already terminal → no-op (a later terminal is ignored);
    /// - currently open → moved `open → terminal`;
    /// - never opened → no-op, the correlation stays *unknown* so routing (T21)
    ///   sends it to quarantine rather than absorbing it (review item 1).
    pub fn terminal(&mut self, correlation_id: &CorrelationId, kind: TerminalKind) {
        if self.terminal.contains_key(correlation_id) {
            return;
        }
        if self.open.remove(correlation_id).is_some() {
            self.terminal.insert(correlation_id.clone(), kind);
        }
    }

    // ---- checked fold ----------------------------------------------------

    /// Apply one port transition with **checked** semantics; a
    /// structurally-impossible event yields [`PortReplayError`].
    ///
    /// # Errors
    /// See [`open_checked`](Self::open_checked) and
    /// [`terminal_checked`](Self::terminal_checked).
    pub fn apply_checked(
        &mut self,
        cell_id: &CellId,
        transition: PortTransition<'_>,
    ) -> Result<(), PortReplayError> {
        match transition {
            PortTransition::Open(opened) => self.open_checked(cell_id, opened),
            PortTransition::Terminal {
                correlation_id,
                kind,
            } => self.terminal_checked(correlation_id, kind),
        }
    }

    /// Open a port — **checked**.
    ///
    /// # Errors
    /// Returns [`PortReplayError::DuplicateOpen`] if the correlation is already
    /// known (open or terminal).
    pub fn open_checked(
        &mut self,
        cell_id: &CellId,
        opened: &PortOpened,
    ) -> Result<(), PortReplayError> {
        let correlation_id = &opened.correlation_id;
        if self.is_known(correlation_id) {
            return Err(PortReplayError::DuplicateOpen {
                correlation_id: correlation_id.clone(),
            });
        }
        self.open
            .insert(correlation_id.clone(), OpenPortMeta::from(opened));
        self.owner.insert(correlation_id.clone(), cell_id.clone());
        Ok(())
    }

    /// Close a port — **checked**.
    ///
    /// # Errors
    /// - [`PortReplayError::AlreadyTerminal`] if the correlation is already closed;
    /// - [`PortReplayError::TerminalWithoutOpen`] if it was never opened.
    pub fn terminal_checked(
        &mut self,
        correlation_id: &CorrelationId,
        kind: TerminalKind,
    ) -> Result<(), PortReplayError> {
        if self.terminal.contains_key(correlation_id) {
            return Err(PortReplayError::AlreadyTerminal {
                correlation_id: correlation_id.clone(),
            });
        }
        if self.open.remove(correlation_id).is_some() {
            self.terminal.insert(correlation_id.clone(), kind);
            Ok(())
        } else {
            Err(PortReplayError::TerminalWithoutOpen {
                correlation_id: correlation_id.clone(),
            })
        }
    }

    // ---- read queries ----------------------------------------------------

    /// Whether the correlation has ever been opened (open or terminal).
    #[must_use]
    pub fn is_known(&self, correlation_id: &CorrelationId) -> bool {
        self.open.contains_key(correlation_id) || self.terminal.contains_key(correlation_id)
    }

    /// Whether the correlation is currently open (awaiting a terminal).
    #[must_use]
    pub fn is_open(&self, correlation_id: &CorrelationId) -> bool {
        self.open.contains_key(correlation_id)
    }

    /// Whether the correlation has been closed.
    #[must_use]
    pub fn is_terminal(&self, correlation_id: &CorrelationId) -> bool {
        self.terminal.contains_key(correlation_id)
    }

    /// How the correlation was closed, if it is terminal.
    #[must_use]
    pub fn terminal_kind(&self, correlation_id: &CorrelationId) -> Option<TerminalKind> {
        self.terminal.get(correlation_id).copied()
    }

    /// The Cell that owns the correlation, if known.
    #[must_use]
    pub fn owner_cell(&self, correlation_id: &CorrelationId) -> Option<&CellId> {
        self.owner.get(correlation_id)
    }

    /// The open-port metadata for a correlation, if it is currently open.
    #[must_use]
    pub fn open_meta(&self, correlation_id: &CorrelationId) -> Option<&OpenPortMeta> {
        self.open.get(correlation_id)
    }

    /// The full map of currently-open ports (e.g. for `evolve` to mirror into
    /// `State::AwaitingPorts.open`). Deterministically ordered.
    #[must_use]
    pub fn open_ports(&self) -> &BTreeMap<CorrelationId, OpenPortMeta> {
        &self.open
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn cell(s: &str) -> CellId {
        CellId::new(s.to_owned())
    }

    /// A minimal `PortOpened` for the given correlation, owned by an executor.
    fn opened(correlation: &str) -> PortOpened {
        PortOpened {
            correlation_id: cid(correlation),
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
            response_schema: ResponseSchema::Echo,
            timeout_policy: TimeoutPolicy::None,
            parent_turn: Turn::new(7),
            epoch: Epoch::new(3),
            idempotency_key: IdempotencyKey::from_static("idem"),
        }
    }

    // ---- OpenPortMeta::from copies exactly the four fields ----------------

    #[test]
    fn open_port_meta_from_copies_four_fields() {
        let port = opened("c1");
        let meta = OpenPortMeta::from(&port);
        assert_eq!(meta.logical_port_id, port.logical_port_id);
        assert_eq!(meta.allowed_responder, port.allowed_responder);
        assert_eq!(meta.epoch, port.epoch);
        assert_eq!(meta.parent_turn, port.parent_turn);
    }

    // ---- total: open records open + owner --------------------------------

    #[test]
    fn total_open_records_open_meta_and_owner() {
        let mut tracker = PortTracker::new();
        tracker.open(&cell("cellA"), &opened("c1"));

        assert!(tracker.is_known(&cid("c1")));
        assert!(tracker.is_open(&cid("c1")));
        assert!(!tracker.is_terminal(&cid("c1")));
        assert_eq!(tracker.owner_cell(&cid("c1")), Some(&cell("cellA")));
        assert_eq!(
            tracker.open_meta(&cid("c1")),
            Some(&OpenPortMeta::from(&opened("c1")))
        );
    }

    // ---- total: first terminal wins, later terminal is a no-op -----------

    #[test]
    fn total_first_terminal_wins() {
        let mut tracker = PortTracker::new();
        tracker.open(&cell("cellA"), &opened("c1"));

        tracker.terminal(&cid("c1"), TerminalKind::Succeeded);
        assert!(tracker.is_terminal(&cid("c1")));
        assert!(!tracker.is_open(&cid("c1")));
        assert_eq!(
            tracker.terminal_kind(&cid("c1")),
            Some(TerminalKind::Succeeded)
        );

        // a later, different terminal is ignored — first wins
        tracker.terminal(&cid("c1"), TerminalKind::TimedOut);
        assert_eq!(
            tracker.terminal_kind(&cid("c1")),
            Some(TerminalKind::Succeeded)
        );
        // owner survives closure (needed for routing)
        assert_eq!(tracker.owner_cell(&cid("c1")), Some(&cell("cellA")));
    }

    // ---- total: terminal for a never-opened correlation stays unknown ----

    #[test]
    fn total_terminal_without_open_is_noop_and_stays_unknown() {
        let mut tracker = PortTracker::new();
        tracker.terminal(&cid("ghost"), TerminalKind::Failed);

        // never-opened → not recorded → routes to quarantine, not absorb
        assert!(!tracker.is_known(&cid("ghost")));
        assert!(!tracker.is_terminal(&cid("ghost")));
        assert_eq!(tracker.terminal_kind(&cid("ghost")), None);
    }

    // ---- total: duplicate open keeps the first metadata ------------------

    #[test]
    fn total_duplicate_open_keeps_first() {
        let mut tracker = PortTracker::new();
        tracker.open(&cell("cellA"), &opened("c1"));

        // a second open for the same correlation, even with different owner, is a no-op
        tracker.open(&cell("cellB"), &opened("c1"));
        assert_eq!(tracker.owner_cell(&cid("c1")), Some(&cell("cellA")));
        assert!(tracker.is_open(&cid("c1")));
    }

    // ---- total: re-open after terminal does not resurrect the port -------

    #[test]
    fn total_reopen_after_terminal_is_noop() {
        let mut tracker = PortTracker::new();
        tracker.open(&cell("cellA"), &opened("c1"));
        tracker.terminal(&cid("c1"), TerminalKind::Succeeded);

        tracker.open(&cell("cellA"), &opened("c1"));
        assert!(tracker.is_terminal(&cid("c1")));
        assert!(!tracker.is_open(&cid("c1")));
    }

    // ---- checked: rejects the three impossible cases ---------------------

    #[test]
    fn checked_rejects_duplicate_open() {
        let mut tracker = PortTracker::new();
        tracker.open_checked(&cell("cellA"), &opened("c1")).unwrap();

        let err = tracker
            .open_checked(&cell("cellA"), &opened("c1"))
            .unwrap_err();
        assert_eq!(
            err,
            PortReplayError::DuplicateOpen {
                correlation_id: cid("c1")
            }
        );
    }

    #[test]
    fn checked_rejects_terminal_without_open() {
        let mut tracker = PortTracker::new();
        let err = tracker
            .terminal_checked(&cid("ghost"), TerminalKind::Failed)
            .unwrap_err();
        assert_eq!(
            err,
            PortReplayError::TerminalWithoutOpen {
                correlation_id: cid("ghost")
            }
        );
    }

    #[test]
    fn checked_rejects_already_terminal() {
        let mut tracker = PortTracker::new();
        tracker.open_checked(&cell("cellA"), &opened("c1")).unwrap();
        tracker
            .terminal_checked(&cid("c1"), TerminalKind::Succeeded)
            .unwrap();

        let err = tracker
            .terminal_checked(&cid("c1"), TerminalKind::TimedOut)
            .unwrap_err();
        assert_eq!(
            err,
            PortReplayError::AlreadyTerminal {
                correlation_id: cid("c1")
            }
        );
    }

    // ---- checked: a legal open→terminal sequence succeeds ----------------

    #[test]
    fn checked_accepts_legal_open_then_terminal() {
        let mut tracker = PortTracker::new();
        assert!(tracker.open_checked(&cell("cellA"), &opened("c1")).is_ok());
        assert!(tracker
            .terminal_checked(&cid("c1"), TerminalKind::Succeeded)
            .is_ok());
        assert_eq!(
            tracker.terminal_kind(&cid("c1")),
            Some(TerminalKind::Succeeded)
        );
    }

    // ---- apply / apply_checked dispatch the same way as the primitives ---

    #[test]
    fn apply_matches_primitive_methods() {
        let port = opened("c1");
        let mut via_apply = PortTracker::new();
        via_apply.apply(&cell("cellA"), PortTransition::Open(&port));
        via_apply.apply(
            &cell("cellA"),
            PortTransition::Terminal {
                correlation_id: &cid("c1"),
                kind: TerminalKind::Failed,
            },
        );

        let mut via_primitives = PortTracker::new();
        via_primitives.open(&cell("cellA"), &port);
        via_primitives.terminal(&cid("c1"), TerminalKind::Failed);

        assert_eq!(via_apply, via_primitives);
    }

    proptest! {
        // Total fold never panics and never errors on an arbitrary mix of
        // opens and terminals, including impossible ones.
        #[test]
        fn total_fold_is_panic_free(ops in prop::collection::vec((0u8..4, 0usize..3), 0..40)) {
            let mut tracker = PortTracker::new();
            let owner = cell("cellA");
            for (op, which) in ops {
                let correlation = cid(&format!("c{which}"));
                match op {
                    0 => tracker.open(&owner, &opened(&format!("c{which}"))),
                    1 => tracker.terminal(&correlation, TerminalKind::Succeeded),
                    2 => tracker.terminal(&correlation, TerminalKind::Failed),
                    _ => tracker.terminal(&correlation, TerminalKind::Cancelled),
                }
                // a correlation is never simultaneously open and terminal
                prop_assert!(!(tracker.is_open(&correlation) && tracker.is_terminal(&correlation)));
            }
        }

        // Once a correlation is terminal under the total fold, its kind never
        // changes (terminal-once / first-terminal-wins).
        #[test]
        fn total_terminal_is_sticky(kinds in prop::collection::vec(0u8..4, 1..10)) {
            let mut tracker = PortTracker::new();
            tracker.open(&cell("cellA"), &opened("c1"));
            let mut expected: Option<TerminalKind> = None;
            for k in kinds {
                let kind = match k {
                    0 => TerminalKind::Succeeded,
                    1 => TerminalKind::Failed,
                    2 => TerminalKind::TimedOut,
                    _ => TerminalKind::Cancelled,
                };
                tracker.terminal(&cid("c1"), kind);
                let first = *expected.get_or_insert(kind);
                prop_assert_eq!(tracker.terminal_kind(&cid("c1")), Some(first));
            }
        }
    }
}
