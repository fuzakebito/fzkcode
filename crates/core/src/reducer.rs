//! `reducer` — the single pure step composing `decide` (T9) and `evolve` (T8),
//! plus the turn-advance await gate. No effects.
//!
//! ## One Command = one pure transition
//!
//! [`step`] is the canonical "one Command = one pure transition" the writer (T20)
//! drives. It calls [`decide`] exactly once to classify `cmd` against the current
//! [`State`], then — only on [`Decision::Commit`] — folds the committed batch
//! through [`evolve`] from a clone of `state` to propose `next_state`. A
//! [`Decision::Reject`] or [`Decision::NoOp`] leaves the state unchanged: the turn
//! does not advance.
//!
//! ## No effects here (no dual-write)
//!
//! [`StepOutcome`] carries ONLY the [`Decision`] and the proposed `next_state` —
//! there is no effects/outbox field. The reducer never derives outbound effects:
//! the writer (T20) derives them from the committed, seq-assigned event batch AFTER
//! `store::append`, in the same transaction. Keeping the reducer effect-free makes
//! "effects are a projection of committed events" literally true and
//! replay-identical on recovery — the reducer only proposes the state transition.
//!
//! ## Await gate (CONCEPT.md:77)
//!
//! A turn blocked in [`State::AwaitingPorts`] advances only once its
//! [`AwaitPredicate`] is satisfied by the closed (terminal) correlations a
//! [`PortProjection`] reports. [`can_advance`] is that pure gate: it reads the
//! state, projection, and predicate and mutates nothing. Because the projection
//! exposes no iterator over all terminal correlations, the closed set is built
//! narrowly from the predicate's own correlations via [`PortProjection::is_terminal`].
//!
//! Determinism: only `BTreeSet`/`BTreeMap`; no clock, random, or IO.

use std::collections::BTreeSet;

use crate::await_predicate::AwaitPredicate;
use crate::decide::decide;
use crate::decision::Decision;
use crate::evolve::evolve;
use crate::ids::CorrelationId;
use crate::message::Command;
use crate::projection::PortProjection;
use crate::state::State;

/// The result of one pure [`step`]: the [`decide`] classification plus the proposed
/// next [`State`].
///
/// Carries ONLY these two fields. There is deliberately no effects/outbox field —
/// outbound effects are a post-commit projection the writer (T20) derives from the
/// committed log, not the reducer (no dual-write). The exhaustive destructure in the
/// unit tests fails to compile if a third field is ever added.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StepOutcome {
    /// How [`decide`] classified the command (`Commit` / `Reject` / `NoOp`).
    pub decision: Decision,
    /// The proposed state after applying the decision. Equal to the input state for
    /// `Reject` / `NoOp`; the folded post-commit state for `Commit`.
    pub next_state: State,
}

/// The single pure transition: classify `cmd` against `state` with [`decide`]
/// (called exactly once), then fold any committed batch through [`evolve`] to
/// propose the next state.
///
/// - [`Decision::Commit`]: `next_state` is `batch.events()` folded from a clone of
///   `state` via [`evolve`] (decide↔evolve↔fold coherence).
/// - [`Decision::Reject`] / [`Decision::NoOp`]: `next_state` equals `state` (the
///   turn does not advance).
///
/// Pure: no effects are produced, no IO is performed, nothing is mutated.
#[must_use]
pub fn step(state: &State, cmd: &Command) -> StepOutcome {
    let decision = decide(state, cmd);
    let next_state = match &decision {
        Decision::Commit(batch) => batch.events().iter().fold(state.clone(), evolve),
        Decision::Reject(_) | Decision::NoOp => state.clone(),
    };
    StepOutcome {
        decision,
        next_state,
    }
}

/// The pure turn-advance gate (CONCEPT.md:77).
///
/// Returns `true` only when a turn is blocked awaiting ports
/// ([`State::AwaitingPorts`]) AND its [`AwaitPredicate`] is satisfied by the closed
/// (terminal) correlations the [`PortProjection`] reports. Any other state has no
/// awaiting turn to advance, so the gate stays closed. Pure: it reads `state`,
/// `projection`, and `predicate` and mutates nothing.
#[must_use]
pub fn can_advance(state: &State, projection: &PortProjection, predicate: &AwaitPredicate) -> bool {
    // Only a turn that is actually awaiting ports can advance through the gate.
    if !matches!(state, State::AwaitingPorts { .. }) {
        return false;
    }
    let closed = closed_correlations(projection, predicate);
    predicate.is_satisfied(&closed)
}

/// Build the closed-correlation set [`AwaitPredicate::is_satisfied`] is evaluated
/// against, restricted to the correlations the predicate names.
///
/// [`PortProjection`] exposes no all-terminals iterator, so instead of
/// materializing the full closed set we collect only the predicate's own
/// correlations the projection reports terminal. For [`AwaitPredicate::All`] the
/// result is a subset of `ports`, so `ports.is_subset(closed)` holds iff every
/// awaited port is terminal; for [`AwaitPredicate::Deadline`] the set contains the
/// timer iff it is terminal. Either way [`AwaitPredicate::is_satisfied`] returns
/// exactly what it would against the full closed set.
fn closed_correlations(
    projection: &PortProjection,
    predicate: &AwaitPredicate,
) -> BTreeSet<CorrelationId> {
    match predicate {
        AwaitPredicate::All { ports } => ports
            .iter()
            .filter(|correlation_id| projection.is_terminal(correlation_id))
            .cloned()
            .collect(),
        AwaitPredicate::Deadline { timer } => {
            let mut closed = BTreeSet::new();
            if projection.is_terminal(timer) {
                closed.insert(timer.clone());
            }
            closed
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decision::RejectReason;
    use crate::event::test_support::{
        port_opened, port_succeeded, port_timed_out, turn_output, turn_started,
    };
    use crate::evolve::fold_total;
    use crate::ids::{CellId, CmdId, Epoch, ExecutorId, IdempotencyKey, LogicalPortId, Turn};
    use crate::message::CommandPayload;
    use crate::port::{
        AllowedResponder, OpenPortMeta, PortOpened, ResponseSchema, TerminalKind, TimeoutPolicy,
    };
    use crate::projection::port_projection;
    use std::collections::{BTreeMap, BTreeSet};

    // ---- fixtures (mirror decide.rs) --------------------------------------

    const PORT_TURN: u64 = 7;

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn responder() -> AllowedResponder {
        AllowedResponder::Executor(ExecutorId::from_static("exec"))
    }

    fn open_meta() -> OpenPortMeta {
        OpenPortMeta {
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: responder(),
            epoch: Epoch::new(0),
            parent_turn: Turn::new(PORT_TURN),
        }
    }

    /// `AwaitingPorts` with one open port `c1` (turn already emitted its output).
    fn awaiting_with_open() -> State {
        let mut open = BTreeMap::new();
        open.insert(cid("c1"), open_meta());
        State::AwaitingPorts {
            turn: Turn::new(PORT_TURN),
            output_emitted: true,
            open,
        }
    }

    /// A minimal `PortOpened` for `correlation`, owned by the fixture executor.
    fn opened(correlation: &str) -> PortOpened {
        PortOpened {
            correlation_id: cid(correlation),
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: responder(),
            response_schema: ResponseSchema::Echo,
            timeout_policy: TimeoutPolicy::None,
            parent_turn: Turn::new(PORT_TURN),
            epoch: Epoch::new(0),
            idempotency_key: IdempotencyKey::from_static("idem"),
        }
    }

    fn lifecycle_command(payload: CommandPayload) -> Command {
        Command {
            cmd_id: CmdId::from_static("cmd-1"),
            cell_id: CellId::from_static("cell-1"),
            correlation_id: None,
            payload,
            observed_revision: None,
            target_epoch: None,
            parent_turn: None,
            allowed_responder_claim: None,
        }
    }

    fn start_turn() -> Command {
        lifecycle_command(CommandPayload::StartTurn)
    }

    fn submit_output() -> Command {
        lifecycle_command(CommandPayload::SubmitOutput)
    }

    /// A fully-valid result command closing the fixture port `c1`.
    fn valid_result(outcome: TerminalKind) -> Command {
        Command {
            cmd_id: CmdId::from_static("cmd-1"),
            cell_id: CellId::from_static("cell-1"),
            correlation_id: Some(cid("c1")),
            payload: CommandPayload::PortResult { outcome },
            observed_revision: None,
            target_epoch: Some(Epoch::new(0)),
            parent_turn: Some(Turn::new(PORT_TURN)),
            allowed_responder_claim: Some(responder()),
        }
    }

    fn one_port(s: &str) -> BTreeSet<CorrelationId> {
        let mut set = BTreeSet::new();
        set.insert(cid(s));
        set
    }

    // ---- no_effects: StepOutcome is state-only (structural guard) ----------

    #[test]
    fn no_effects_field_on_step_outcome() {
        // Exhaustive destructure (no `..`): adding an effects/outbox field would
        // fail to compile here. `StepOutcome` carries ONLY decision + next_state.
        let StepOutcome {
            decision,
            next_state,
        } = step(&State::Idle, &start_turn());
        assert!(matches!(decision, Decision::Commit(_)));
        assert_eq!(
            next_state,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: false
            }
        );
    }

    // ---- commit folds next_state (decide↔evolve↔fold coherence) -----------

    #[test]
    fn commit_folds_next_state() {
        // Idle + StartTurn -> Commit; next_state is the committed batch folded from
        // a clone of the input state.
        let outcome = step(&State::Idle, &start_turn());
        match &outcome.decision {
            Decision::Commit(batch) => {
                let folded = batch.events().iter().fold(State::Idle, evolve);
                assert_eq!(outcome.next_state, folded);
            }
            other => panic!("expected Commit, got {other:?}"),
        }
        assert_eq!(
            outcome.next_state,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: false
            }
        );

        // Multi-step coherence: stepping StartTurn then SubmitOutput equals folding
        // the equivalent committed log from `State::initial`.
        let s1 = step(&State::Idle, &start_turn()).next_state;
        let s2 = step(&s1, &submit_output()).next_state;
        let log = [turn_started(Turn::new(1)), turn_output(Turn::new(1))];
        assert_eq!(s2, fold_total(&log));
        assert_eq!(
            s2,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true
            }
        );
    }

    #[test]
    fn commit_folds_port_terminal_next_state() {
        // A valid PortResult commits the terminal; evolve folds it, closing the only
        // open port and falling back to `Generating` for the same turn.
        let state = awaiting_with_open();
        let outcome = step(&state, &valid_result(TerminalKind::Succeeded));
        assert!(matches!(outcome.decision, Decision::Commit(_)));
        assert_eq!(
            outcome.next_state,
            State::Generating {
                turn: Turn::new(PORT_TURN),
                output_emitted: true
            }
        );
    }

    // ---- reject / noop leave state unchanged (turn does not advance) -------

    #[test]
    fn reject_and_noop_leave_state_unchanged() {
        // Reject: StartTurn while already Generating is illegal -> state unchanged.
        // (decide never emits NoOp in the MVP; the `Reject(_) | NoOp` arm handles
        // both identically, so this exercises the same no-advance path.)
        let active = State::Generating {
            turn: Turn::new(3),
            output_emitted: false,
        };
        let outcome = step(&active, &start_turn());
        assert_eq!(
            outcome.decision,
            Decision::Reject(RejectReason::IllegalTransition)
        );
        assert_eq!(outcome.next_state, active);

        // A rejected port result (absent correlation) also leaves AwaitingPorts intact.
        let awaiting = awaiting_with_open();
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.correlation_id = Some(cid("never-opened"));
        let outcome = step(&awaiting, &cmd);
        assert_eq!(
            outcome.decision,
            Decision::Reject(RejectReason::TerminalAlreadyClosed)
        );
        assert_eq!(outcome.next_state, awaiting);
    }

    // ---- await_gate: false while pending, true when closed ----------------

    #[test]
    fn await_gate_blocks_until_predicate_satisfied() {
        let state = awaiting_with_open();
        let predicate = AwaitPredicate::All {
            ports: one_port("c1"),
        };

        // pending: the projection still reports c1 open -> gate closed.
        let pending = port_projection(&[port_opened(opened("c1"))]);
        assert!(!can_advance(&state, &pending, &predicate));

        // closed: the projection reports c1 terminal -> gate open.
        let closed = port_projection(&[port_opened(opened("c1")), port_succeeded(cid("c1"))]);
        assert!(can_advance(&state, &closed, &predicate));
    }

    #[test]
    fn await_gate_deadline_tracks_timer_closure() {
        let state = awaiting_with_open();
        let predicate = AwaitPredicate::Deadline { timer: cid("c1") };

        // pending: timer correlation still open.
        let pending = port_projection(&[port_opened(opened("c1"))]);
        assert!(!can_advance(&state, &pending, &predicate));

        // closed: the timer correlation closed (its bounded port timed out).
        let fired = port_projection(&[port_opened(opened("c1")), port_timed_out(cid("c1"))]);
        assert!(can_advance(&state, &fired, &predicate));
    }

    #[test]
    fn await_gate_requires_awaiting_state() {
        // Even with a fully-satisfied predicate, a state with no blocked turn cannot
        // advance: there is nothing awaiting to release.
        let closed = port_projection(&[port_opened(opened("c1")), port_succeeded(cid("c1"))]);
        let predicate = AwaitPredicate::All {
            ports: one_port("c1"),
        };
        let non_awaiting = [
            State::Idle,
            State::Completed,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true,
            },
        ];
        for state in non_awaiting {
            assert!(
                !can_advance(&state, &closed, &predicate),
                "non-awaiting {state:?} must not advance"
            );
        }
    }
}
