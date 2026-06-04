//! Port/correlation read-model (routing + test assertions).
//!
//! [`port_projection`] folds a Cell's committed [`Event`] log into a
//! [`PortProjection`]: a *read-only* view of every correlation the Cell ever
//! opened, partitioned into still-open (with [`OpenPortMeta`]) and terminal
//! (with [`TerminalKind`]), plus the owning Cell for each correlation.
//!
//! ## One reducer, no drift (review item 6)
//!
//! The projection does **not** re-implement port-lifecycle logic. It folds the
//! *same* shared reducer ([`crate::port::PortTracker`]) that `evolve` (T8) uses
//! to maintain `State::AwaitingPorts.open`, by translating each event through
//! [`Event::port_transition`] (T3) and feeding the result to
//! [`PortTracker::apply`]. Because both views fold through one reducer with one
//! set of transition rules, the projection and `State.open` cannot diverge by
//! construction. Terminal-once, first-terminal-wins, and "owner survives
//! closure" all come straight from the tracker's total semantics (T5).
//!
//! ## A read-model, NOT an input to `decide` (review item 1)
//!
//! This projection is consumed by dispatch routing (T21) and by invariant-C /
//! e2e assertions (T16, T25). It is explicitly **not** an input to `decide`
//! (T9) — `decide` reads open-port metadata straight from
//! `State::AwaitingPorts.open`. The point of the projection is the
//! open-vs-terminal-vs-unknown distinction that makes routing safe under crash
//! redelivery: a redelivered result for a now-closed-but-*known* correlation
//! must still route to its owner Cell (so `decide` can absorb it as
//! `TerminalAlreadyClosed`), while a *never-opened* correlation is quarantined.
//! Hence [`PortProjection::owner_cell`] resolves for any known correlation —
//! open OR already-terminal — and returns `None` only for a never-opened one.
//!
//! ## MVP owner policy (`Event` carries no Cell id)
//!
//! An [`Event`] does not name a Cell — a single event slice *is* one Cell's
//! log, so in the MVP every correlation opened in that slice is owned by the
//! same Cell. Two entry points encode this:
//!
//! - [`port_projection_for_cell`] takes the owning [`CellId`] explicitly. Shell
//!   routing (T21), which reads a known Cell's log, uses this so
//!   [`PortProjection::owner_cell`] yields the real routing target.
//! - [`port_projection`] is the cell-agnostic form the plan mandates; it pins
//!   every owner to the deterministic placeholder [`implicit_owner_cell`]. It
//!   suffices for assertions (T16/T25) that only need the
//!   open/terminal/known distinction, not the concrete owner value.

use std::collections::BTreeMap;

use crate::event::Event;
use crate::ids::{CellId, CorrelationId};
use crate::port::{OpenPortMeta, PortTracker, TerminalKind};

/// The deterministic owner Cell that [`port_projection`] assigns to every
/// correlation when the caller does not name one.
///
/// A single event slice is one Cell's log, so the cell-agnostic entry point can
/// honour "every known correlation has an owner" without knowing the concrete
/// Cell: it pins all owners to this placeholder. Routing that needs the real
/// target calls [`port_projection_for_cell`] instead.
#[must_use]
pub fn implicit_owner_cell() -> CellId {
    CellId::from_static("<self>")
}

/// A read-only view of every correlation a Cell's event log ever opened.
///
/// Built only by folding [`port_projection`] / [`port_projection_for_cell`]
/// over committed events — there is no public constructor and no mutator, so a
/// `PortProjection` is always a faithful function of the events it was folded
/// from (pure read-model). All queries delegate to the shared
/// [`PortTracker`] (review item 6); the projection adds no lifecycle rules of
/// its own.
///
/// Only `BTreeMap`-backed state is used, so any exposed iteration order is
/// deterministic (invariant D).
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct PortProjection {
    tracker: PortTracker,
}

impl PortProjection {
    /// Whether the correlation has ever been opened (open OR terminal).
    ///
    /// `false` only for a never-opened correlation — the signal routing (T21)
    /// uses to quarantine an unknown result instead of absorbing it.
    #[must_use]
    pub fn is_known(&self, correlation_id: &CorrelationId) -> bool {
        self.tracker.is_known(correlation_id)
    }

    /// Whether the correlation is currently open (awaiting a terminal).
    #[must_use]
    pub fn is_open(&self, correlation_id: &CorrelationId) -> bool {
        self.tracker.is_open(correlation_id)
    }

    /// Whether the correlation has been closed by a terminal event.
    #[must_use]
    pub fn is_terminal(&self, correlation_id: &CorrelationId) -> bool {
        self.tracker.is_terminal(correlation_id)
    }

    /// How the correlation was closed, if it is terminal (first terminal wins).
    #[must_use]
    pub fn terminal_kind(&self, correlation_id: &CorrelationId) -> Option<TerminalKind> {
        self.tracker.terminal_kind(correlation_id)
    }

    /// The Cell that owns the correlation, for ANY known correlation.
    ///
    /// Resolves for an open correlation AND for an already-terminal one (the
    /// owner survives closure); returns `None` ONLY for a never-opened
    /// correlation (review item 1). This is what lets a redelivered result for a
    /// closed-but-known correlation still route to its owner.
    #[must_use]
    pub fn owner_cell(&self, correlation_id: &CorrelationId) -> Option<&CellId> {
        self.tracker.owner_cell(correlation_id)
    }

    /// The open-port metadata for a correlation, if it is currently open.
    #[must_use]
    pub fn open_meta(&self, correlation_id: &CorrelationId) -> Option<&OpenPortMeta> {
        self.tracker.open_meta(correlation_id)
    }

    /// All currently-open correlations with their [`OpenPortMeta`].
    /// Deterministically ordered (invariant D).
    #[must_use]
    pub fn open_ports(&self) -> &BTreeMap<CorrelationId, OpenPortMeta> {
        self.tracker.open_ports()
    }
}

/// Fold a Cell's committed events into a [`PortProjection`], naming the owning
/// Cell explicitly.
///
/// Each event is translated through [`Event::port_transition`] (T3); a `Some`
/// transition is applied to the shared [`PortTracker`] with `cell_id` as owner,
/// and a `None` (lifecycle / `TimerFired` / rejected) event is ignored. Pure:
/// the result depends only on `cell_id` and `events`.
#[must_use]
pub fn port_projection_for_cell(cell_id: &CellId, events: &[Event]) -> PortProjection {
    let tracker = events
        .iter()
        .fold(PortTracker::new(), |mut tracker, event| {
            if let Some(transition) = event.port_transition() {
                tracker.apply(cell_id, transition);
            }
            tracker
        });
    PortProjection { tracker }
}

/// Fold a Cell's committed events into a [`PortProjection`] (the plan's
/// cell-agnostic entry point).
///
/// Equivalent to [`port_projection_for_cell`] with [`implicit_owner_cell`] as
/// the owner: every known correlation gets a deterministic placeholder owner, so
/// the open/terminal/known distinction is exact even though the concrete owning
/// Cell is not named. Routing that needs the real target uses
/// [`port_projection_for_cell`].
#[must_use]
pub fn port_projection(events: &[Event]) -> PortProjection {
    port_projection_for_cell(&implicit_owner_cell(), events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::test_support::{
        port_cancelled, port_failed, port_opened, port_succeeded, port_timed_out, timer_fired,
        turn_started,
    };
    use crate::ids::{Epoch, ExecutorId, IdempotencyKey, LogicalPortId, Turn};
    use crate::port::{AllowedResponder, PortOpened, ResponseSchema, TimeoutPolicy};
    use proptest::prelude::*;

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn cell(s: &str) -> CellId {
        CellId::new(s.to_owned())
    }

    /// A minimal `PortOpened` for `correlation`, owned by an executor.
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

    // ---- empty fold: nothing is known -------------------------------------

    #[test]
    fn empty_fold_knows_nothing() {
        let projection = port_projection(&[]);
        assert_eq!(projection, PortProjection::default());
        assert!(!projection.is_known(&cid("c1")));
        assert!(projection.open_ports().is_empty());
    }

    // ---- open records open meta + owner -----------------------------------

    #[test]
    fn open_event_records_open_meta_and_owner() {
        let projection = port_projection_for_cell(&cell("cellA"), &[port_opened(opened("c1"))]);

        assert!(projection.is_known(&cid("c1")));
        assert!(projection.is_open(&cid("c1")));
        assert!(!projection.is_terminal(&cid("c1")));
        assert_eq!(projection.owner_cell(&cid("c1")), Some(&cell("cellA")));
        assert_eq!(
            projection.open_meta(&cid("c1")),
            Some(&OpenPortMeta::from(&opened("c1")))
        );
        assert_eq!(projection.open_ports().len(), 1);
    }

    // ---- projection::terminal_once ----------------------------------------
    // First terminal per correlation is authoritative; a later terminal neither
    // changes the kind nor reopens the port.

    #[test]
    fn terminal_once() {
        let events = vec![
            port_opened(opened("c1")),
            port_succeeded(cid("c1")),
            // a later, different terminal must be ignored — first wins
            port_timed_out(cid("c1")),
        ];
        let projection = port_projection(&events);

        assert!(projection.is_terminal(&cid("c1")));
        assert!(!projection.is_open(&cid("c1")));
        assert_eq!(
            projection.terminal_kind(&cid("c1")),
            Some(TerminalKind::Succeeded)
        );
        // terminal correlation is not an open port
        assert!(projection.open_ports().is_empty());
    }

    // ---- open/terminal mutual exclusion -----------------------------------

    #[test]
    fn open_and_terminal_are_mutually_exclusive() {
        // c1 stays open; c2 is opened then closed.
        let events = vec![
            port_opened(opened("c1")),
            port_opened(opened("c2")),
            port_failed(cid("c2")),
        ];
        let projection = port_projection(&events);

        assert!(projection.is_open(&cid("c1")) && !projection.is_terminal(&cid("c1")));
        assert!(projection.is_terminal(&cid("c2")) && !projection.is_open(&cid("c2")));
        // only the still-open correlation is an open port
        assert_eq!(projection.open_ports().len(), 1);
        assert!(projection.open_ports().contains_key(&cid("c1")));
    }

    // ---- projection::routing_known_closed ---------------------------------
    // owner_cell resolves for a known-but-terminal correlation (routes to owner,
    // NOT None); None ONLY for a never-opened correlation (review item 1).

    #[test]
    fn routing_known_closed() {
        let events = vec![port_opened(opened("c1")), port_failed(cid("c1"))];
        let projection = port_projection_for_cell(&cell("owner"), &events);

        // known-but-terminal → owner survives closure → routes to owner
        assert!(projection.is_known(&cid("c1")));
        assert!(projection.is_terminal(&cid("c1")));
        assert_eq!(projection.owner_cell(&cid("c1")), Some(&cell("owner")));

        // never-opened → unknown → owner is None → quarantine, not absorb
        assert!(!projection.is_known(&cid("ghost")));
        assert_eq!(projection.owner_cell(&cid("ghost")), None);
        assert!(!projection.is_open(&cid("ghost")));
        assert!(!projection.is_terminal(&cid("ghost")));
        assert_eq!(projection.terminal_kind(&cid("ghost")), None);
    }

    // ---- never-opened terminal stays unknown (does not absorb) -------------

    #[test]
    fn terminal_without_open_stays_unknown() {
        // a terminal for a correlation that was never opened in this log
        let projection = port_projection(&[port_cancelled(cid("ghost"))]);

        assert!(!projection.is_known(&cid("ghost")));
        assert!(!projection.is_terminal(&cid("ghost")));
        assert_eq!(projection.owner_cell(&cid("ghost")), None);
    }

    // ---- cell-agnostic form still gives every known correlation an owner ---

    #[test]
    fn cell_agnostic_form_assigns_deterministic_owner() {
        let events = vec![port_opened(opened("c1")), port_succeeded(cid("c1"))];
        let projection = port_projection(&events);

        // open OR terminal known correlation resolves to the implicit owner
        assert_eq!(
            projection.owner_cell(&cid("c1")),
            Some(&implicit_owner_cell())
        );
        // and the policy is deterministic across folds
        assert_eq!(projection, port_projection(&events));
    }

    // ---- non-port events are ignored (port_transition == None) ------------

    #[test]
    fn lifecycle_and_timer_events_are_ignored() {
        let events = vec![
            turn_started(Turn::new(1)),
            timer_fired(cid("t1")),
            port_opened(opened("c1")),
            turn_started(Turn::new(2)),
        ];
        let projection = port_projection(&events);

        // only the port correlation is tracked; turn/timer leave no correlation
        assert!(projection.is_open(&cid("c1")));
        assert!(!projection.is_known(&cid("t1")));
        assert_eq!(projection.open_ports().len(), 1);
    }

    // ---- folding is the shared PortTracker (no drift) ---------------------

    #[test]
    fn projection_matches_direct_port_tracker_fold() {
        let events = vec![
            port_opened(opened("c1")),
            port_opened(opened("c2")),
            port_succeeded(cid("c1")),
        ];
        let projection = port_projection_for_cell(&cell("cellA"), &events);

        // an independent fold of the same reducer must agree, port-for-port
        let mut tracker = PortTracker::new();
        for event in &events {
            if let Some(transition) = event.port_transition() {
                tracker.apply(&cell("cellA"), transition);
            }
        }
        assert_eq!(projection.open_ports(), tracker.open_ports());
        assert_eq!(
            projection.owner_cell(&cid("c1")),
            tracker.owner_cell(&cid("c1"))
        );
        assert_eq!(
            projection.terminal_kind(&cid("c1")),
            tracker.terminal_kind(&cid("c1"))
        );
    }

    proptest! {
        // Across an arbitrary event sequence, no correlation is ever both open
        // and terminal in the resulting projection (mutual exclusion).
        #[test]
        fn open_terminal_mutually_exclusive_property(
            ops in prop::collection::vec((0u8..5, 0usize..3), 0..40)
        ) {
            let mut events: Vec<Event> = Vec::new();
            for (op, which) in ops {
                let corr = format!("c{which}");
                events.push(match op {
                    0 => port_opened(opened(&corr)),
                    1 => port_succeeded(cid(&corr)),
                    2 => port_failed(cid(&corr)),
                    3 => port_timed_out(cid(&corr)),
                    _ => port_cancelled(cid(&corr)),
                });
            }
            let projection = port_projection(&events);
            for which in 0..3usize {
                let corr = cid(&format!("c{which}"));
                prop_assert!(!(projection.is_open(&corr) && projection.is_terminal(&corr)));
                // a terminal correlation keeps its owner (routing safety)
                if projection.is_terminal(&corr) {
                    prop_assert!(projection.owner_cell(&corr).is_some());
                }
            }
        }

        // Once a correlation is terminal, replaying more terminals never changes
        // its kind and never reopens it (terminal-once at the read level).
        #[test]
        fn first_terminal_is_authoritative_property(kinds in prop::collection::vec(0u8..4, 1..10)) {
            let mut events = vec![port_opened(opened("c1"))];
            let mut expected: Option<TerminalKind> = None;
            for k in &kinds {
                events.push(match k {
                    0 => port_succeeded(cid("c1")),
                    1 => port_failed(cid("c1")),
                    2 => port_timed_out(cid("c1")),
                    _ => port_cancelled(cid("c1")),
                });
                expected.get_or_insert(match k {
                    0 => TerminalKind::Succeeded,
                    1 => TerminalKind::Failed,
                    2 => TerminalKind::TimedOut,
                    _ => TerminalKind::Cancelled,
                });
            }
            let projection = port_projection(&events);
            prop_assert_eq!(projection.terminal_kind(&cid("c1")), expected);
            prop_assert!(!projection.is_open(&cid("c1")));
        }
    }
}
