//! `decide(state, command) -> Decision` — the single pure write gate (invariant W).
//!
//! [`decide`] is the ONLY producer of fresh [`Event`]s in the system. It turns a
//! [`Command`] against the current folded [`State`] into exactly one of three
//! [`Decision`] outcomes: [`Decision::Commit`] (a [`DecidedBatch`] of fresh events
//! to append), [`Decision::Reject`] (a [`RejectReason`] code, nothing appended), or
//! [`Decision::NoOp`]. It is pure over its two arguments — no IO, no clock, no
//! randomness, no mutation — and it NEVER returns an `Intent` (effects are derived
//! post-commit from committed events by `derive_effects`, T10).
//!
//! ## Everything is decided from `(&State, &Command)` alone
//!
//! `decide` takes no projection or prior-payload input. Every legality check is a
//! function of the folded `State` and the single incoming `Command`:
//!
//! - **State-machine legality**: an illegal `(state, command)` edge →
//!   [`RejectReason::IllegalTransition`].
//! - **Max-1 in-flight turn**: a `StartTurn` while a turn is active
//!   (`Generating`/`AwaitingPorts`) → `IllegalTransition`.
//! - **Max-1 assistant output per turn** (invariant L, CONCEPT.md:75): a
//!   `SubmitOutput` while the active turn already has `output_emitted == true` →
//!   [`RejectReason::DuplicateTurnOutput`], decidable from `State` alone.
//! - **Result commands** (closing a port): the correlation is looked up in
//!   [`State::AwaitingPorts`]'s `open` map. An absent correlation →
//!   [`RejectReason::TerminalAlreadyClosed`] — the crash-redelivery absorption
//!   point (review item 1). When present, the command's responder/epoch/turn are
//!   validated against the open port's [`crate::port::OpenPortMeta`] (invariant C).
//!
//! ## What `decide` deliberately does NOT do
//!
//! - It does NOT detect same-`cmd_id`/different-payload conflicts (review item M):
//!   `decide` has no prior-command history, so it cannot and must not emit
//!   [`RejectReason::DuplicateConflict`]. That conflict is found by the inbox
//!   ledger (T18) and named by the writer (T20).
//! - It does NOT construct or return an `Intent`, mutate state, or touch
//!   persistence — those are downstream concerns.

use crate::decision::{Decision, RejectReason};
use crate::event::{DecidedBatch, Event, EventKind, EVENT_SCHEMA_VERSION};
use crate::ids::Turn;
use crate::message::{Command, CommandPayload};
use crate::port::TerminalKind;
use crate::state::State;

/// The turn number `decide` assigns to a freshly-started turn.
///
/// The folded `State` vocabulary (T4) does not thread a turn counter through the
/// `Idle` and `Completed` variants — both are unit variants. Because `decide` is
/// pure over `(&State, &Command)` and a `StartTurn` command carries no turn, there
/// is no prior turn to increment when a fresh turn begins, so `decide` opens every
/// fresh turn at `FIRST_TURN`. This keeps `decide` deterministic and keeps
/// `decide`↔`evolve` coherent: folding the committed `TurnStarted` yields a legal
/// `Generating { turn: FIRST_TURN, output_emitted: false }`. Threading a monotonic
/// turn counter across completions is deferred (it would require T4 to carry it).
const FIRST_TURN: Turn = Turn::new(1);

/// The pure write gate: classify `cmd` against `state` into a [`Decision`].
///
/// Returns [`Decision::Commit`] with a fresh [`DecidedBatch`] for a legal command,
/// or [`Decision::Reject`] with the matching [`RejectReason`] for an illegal one.
/// Never returns an `Intent`, never mutates, never performs IO.
#[must_use]
pub fn decide(state: &State, cmd: &Command) -> Decision {
    match &cmd.payload {
        CommandPayload::StartTurn => decide_start_turn(state),
        CommandPayload::SubmitOutput => decide_submit_output(state),
        CommandPayload::PortResult { outcome } => decide_port_result(state, cmd, *outcome),
    }
}

/// `StartTurn`: a new turn may begin only from a resting state (`Idle` or
/// `Completed`). Starting while a turn is active enforces max-1 in-flight turn, and
/// starting from a terminal sink is illegal — both → [`RejectReason::IllegalTransition`].
fn decide_start_turn(state: &State) -> Decision {
    match state {
        State::Idle | State::Completed => commit_one(EventKind::TurnStarted {
            schema_version: EVENT_SCHEMA_VERSION,
            turn: FIRST_TURN,
        }),
        State::Generating { .. }
        | State::AwaitingPorts { .. }
        | State::Failed { .. }
        | State::Cancelled => Decision::Reject(RejectReason::IllegalTransition),
    }
}

/// `SubmitOutput`: the active turn emits its single final output (invariant L). Legal
/// only while a turn is active (`Generating` or `AwaitingPorts`) and it has not yet
/// emitted; a second output → [`RejectReason::DuplicateTurnOutput`]; a submit with no
/// active turn → [`RejectReason::IllegalTransition`]. `TurnOutput` does not change the
/// state variant — it flips `output_emitted` — so the active turn id is reused.
fn decide_submit_output(state: &State) -> Decision {
    match state {
        State::Generating {
            turn,
            output_emitted,
        }
        | State::AwaitingPorts {
            turn,
            output_emitted,
            ..
        } => {
            if *output_emitted {
                Decision::Reject(RejectReason::DuplicateTurnOutput)
            } else {
                commit_one(EventKind::TurnOutput {
                    schema_version: EVENT_SCHEMA_VERSION,
                    turn: *turn,
                })
            }
        }
        State::Idle | State::Completed | State::Failed { .. } | State::Cancelled => {
            Decision::Reject(RejectReason::IllegalTransition)
        }
    }
}

/// `PortResult`: a correlated result closing one open port. Validated entirely from
/// the open port's [`crate::port::OpenPortMeta`] in [`State::AwaitingPorts`]:
///
/// 1. a result with no `correlation_id` is structurally malformed →
///    [`RejectReason::MalformedPayload`];
/// 2. a correlation that is not open in the current state — because its port already
///    closed, the turn moved on out of `AwaitingPorts`, or it was already terminal —
///    is the crash-redelivery absorption point →
///    [`RejectReason::TerminalAlreadyClosed`];
/// 3. a responder that is not the port's `allowed_responder` (invariant C) →
///    [`RejectReason::UnauthorizedResponder`];
/// 4. a `target_epoch` that is not the port's `epoch` → [`RejectReason::StaleEpoch`];
/// 5. a `parent_turn` that is not the port's `parent_turn` → [`RejectReason::StaleTurn`].
///
/// A fully-valid result commits the terminal event for its [`TerminalKind`].
fn decide_port_result(state: &State, cmd: &Command, outcome: TerminalKind) -> Decision {
    // (1) A port result MUST name the correlation it closes.
    let Some(correlation_id) = &cmd.correlation_id else {
        return Decision::Reject(RejectReason::MalformedPayload);
    };

    // (2) The correlation must be open right now. Only `AwaitingPorts` holds open
    // ports; any other state has none, so a result there is a known-closed
    // redelivery to absorb, not an illegal transition.
    let meta = match state {
        State::AwaitingPorts { open, .. } => open.get(correlation_id),
        _ => None,
    };
    let Some(meta) = meta else {
        return Decision::Reject(RejectReason::TerminalAlreadyClosed);
    };

    // (3) Invariant C: only the permitted responder may close the port.
    if cmd.allowed_responder_claim.as_ref() != Some(&meta.allowed_responder) {
        return Decision::Reject(RejectReason::UnauthorizedResponder);
    }
    // (4) Stale-epoch rejection.
    if cmd.target_epoch != Some(meta.epoch) {
        return Decision::Reject(RejectReason::StaleEpoch);
    }
    // (5) Stale-turn rejection.
    if cmd.parent_turn != Some(meta.parent_turn) {
        return Decision::Reject(RejectReason::StaleTurn);
    }

    // Legal terminal: map the reported outcome to its terminal event variant.
    let kind = match outcome {
        TerminalKind::Succeeded => EventKind::PortSucceeded {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id: correlation_id.clone(),
        },
        TerminalKind::Failed => EventKind::PortFailed {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id: correlation_id.clone(),
        },
        TerminalKind::TimedOut => EventKind::PortTimedOut {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id: correlation_id.clone(),
        },
        TerminalKind::Cancelled => EventKind::PortCancelled {
            schema_version: EVENT_SCHEMA_VERSION,
            correlation_id: correlation_id.clone(),
        },
    };
    commit_one(kind)
}

/// Wrap a single freshly-decided [`EventKind`] into a one-event commit. The only
/// place `decide` mints a [`DecidedBatch`] (the unforgeable append-unit, invariant W).
fn commit_one(kind: EventKind) -> Decision {
    Decision::Commit(DecidedBatch::new(vec![Event::new(kind)]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{CellId, CmdId, CorrelationId, Epoch, ExecutorId, LogicalPortId};
    use crate::port::{AllowedResponder, OpenPortMeta};
    use std::collections::BTreeMap;

    // ---- fixtures ---------------------------------------------------------

    const PORT_TURN: u64 = 7;

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    /// The responder permitted to close the fixture port.
    fn responder() -> AllowedResponder {
        AllowedResponder::Executor(ExecutorId::from_static("exec"))
    }

    /// The open-port metadata `decide` validates a result against.
    fn open_meta() -> OpenPortMeta {
        OpenPortMeta {
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: responder(),
            epoch: Epoch::new(0),
            parent_turn: Turn::new(PORT_TURN),
        }
    }

    /// `AwaitingPorts` with one open port `c1` (turn already emitted its output, so
    /// the output flag never masks a port-result decision).
    fn awaiting_with_open() -> State {
        let mut open = BTreeMap::new();
        open.insert(cid("c1"), open_meta());
        State::AwaitingPorts {
            turn: Turn::new(PORT_TURN),
            output_emitted: true,
            open,
        }
    }

    /// A non-result command (StartTurn / SubmitOutput) carries no port-validation
    /// fields.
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

    /// A fully-valid result command for the fixture port. Individual reject tests
    /// mutate exactly one field away from this baseline.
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

    /// Borrow the events of a `Commit`, panicking on any other outcome.
    fn commit_events(decision: &Decision) -> &[Event] {
        match decision {
            Decision::Commit(batch) => batch.events(),
            other => panic!("expected Commit, got {other:?}"),
        }
    }

    // ---- StartTurn: legal starts + max-1 in-flight turn -------------------

    #[test]
    fn legal_start_turn_from_idle_commits_turn_started() {
        let decision = decide(&State::Idle, &lifecycle_command(CommandPayload::StartTurn));
        let events = commit_events(&decision);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].turn(), Some(FIRST_TURN));
        assert_eq!(events[0].schema_version(), EVENT_SCHEMA_VERSION);
    }

    #[test]
    fn legal_start_turn_from_completed_commits_turn_started() {
        let decision = decide(
            &State::Completed,
            &lifecycle_command(CommandPayload::StartTurn),
        );
        let events = commit_events(&decision);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].turn(), Some(FIRST_TURN));
    }

    #[test]
    fn start_turn_while_generating_rejects_illegal() {
        let active = State::Generating {
            turn: Turn::new(3),
            output_emitted: false,
        };
        assert_eq!(
            decide(&active, &lifecycle_command(CommandPayload::StartTurn)),
            Decision::Reject(RejectReason::IllegalTransition)
        );
    }

    #[test]
    fn start_turn_while_awaiting_rejects_illegal() {
        assert_eq!(
            decide(
                &awaiting_with_open(),
                &lifecycle_command(CommandPayload::StartTurn)
            ),
            Decision::Reject(RejectReason::IllegalTransition)
        );
    }

    #[test]
    fn start_turn_from_terminal_sinks_rejects_illegal() {
        use crate::state::FailureReason;
        let failed = State::Failed {
            reason: FailureReason::PortFailed,
        };
        assert_eq!(
            decide(&failed, &lifecycle_command(CommandPayload::StartTurn)),
            Decision::Reject(RejectReason::IllegalTransition)
        );
        assert_eq!(
            decide(
                &State::Cancelled,
                &lifecycle_command(CommandPayload::StartTurn)
            ),
            Decision::Reject(RejectReason::IllegalTransition)
        );
    }

    // ---- SubmitOutput: first commits, duplicate rejects ------------------

    #[test]
    fn legal_submit_output_first_while_generating_commits_turn_output() {
        let state = State::Generating {
            turn: Turn::new(4),
            output_emitted: false,
        };
        let decision = decide(&state, &lifecycle_command(CommandPayload::SubmitOutput));
        let events = commit_events(&decision);
        assert_eq!(events.len(), 1);
        // TurnOutput reuses the active turn id (it does not change the variant).
        assert_eq!(events[0].turn(), Some(Turn::new(4)));
    }

    #[test]
    fn legal_submit_output_first_while_awaiting_commits_turn_output() {
        let mut open = BTreeMap::new();
        open.insert(cid("c1"), open_meta());
        let state = State::AwaitingPorts {
            turn: Turn::new(PORT_TURN),
            output_emitted: false,
            open,
        };
        let decision = decide(&state, &lifecycle_command(CommandPayload::SubmitOutput));
        let events = commit_events(&decision);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].turn(), Some(Turn::new(PORT_TURN)));
    }

    #[test]
    fn duplicate_turn_output_while_generating_rejected() {
        let state = State::Generating {
            turn: Turn::new(4),
            output_emitted: true,
        };
        assert_eq!(
            decide(&state, &lifecycle_command(CommandPayload::SubmitOutput)),
            Decision::Reject(RejectReason::DuplicateTurnOutput)
        );
    }

    #[test]
    fn duplicate_turn_output_while_awaiting_rejected() {
        // `awaiting_with_open()` already has output_emitted == true.
        assert_eq!(
            decide(
                &awaiting_with_open(),
                &lifecycle_command(CommandPayload::SubmitOutput)
            ),
            Decision::Reject(RejectReason::DuplicateTurnOutput)
        );
    }

    #[test]
    fn submit_output_without_active_turn_rejects_illegal() {
        for state in [State::Idle, State::Completed, State::Cancelled] {
            assert_eq!(
                decide(&state, &lifecycle_command(CommandPayload::SubmitOutput)),
                Decision::Reject(RejectReason::IllegalTransition),
                "submit in {state:?} should be illegal"
            );
        }
    }

    // ---- PortResult: legal terminal + terminal-kind mapping --------------

    #[test]
    fn legal_port_result_commits_terminal() {
        let decision = decide(
            &awaiting_with_open(),
            &valid_result(TerminalKind::Succeeded),
        );
        let events = commit_events(&decision);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].correlation_id(), Some(&cid("c1")));
        assert_eq!(events[0].terminal_kind(), Some(TerminalKind::Succeeded));
    }

    #[test]
    fn port_result_maps_every_terminal_kind() {
        for kind in [
            TerminalKind::Succeeded,
            TerminalKind::Failed,
            TerminalKind::TimedOut,
            TerminalKind::Cancelled,
        ] {
            let decision = decide(&awaiting_with_open(), &valid_result(kind));
            let events = commit_events(&decision);
            assert_eq!(events.len(), 1);
            assert_eq!(
                events[0].terminal_kind(),
                Some(kind),
                "outcome {kind:?} must map to the matching terminal event"
            );
            assert_eq!(events[0].correlation_id(), Some(&cid("c1")));
        }
    }

    // ---- PortResult: reject taxonomy -------------------------------------

    #[test]
    fn port_result_missing_correlation_rejects_malformed() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.correlation_id = None;
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::MalformedPayload)
        );
    }

    #[test]
    fn port_result_for_absent_correlation_rejects_terminal_already_closed() {
        // The named correlation is not in the open set (already closed / unknown).
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.correlation_id = Some(cid("never-opened"));
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::TerminalAlreadyClosed)
        );
    }

    #[test]
    fn port_result_in_non_awaiting_state_rejects_terminal_already_closed() {
        // A redelivered result after the turn moved on (no open ports) is absorbed.
        let generating = State::Generating {
            turn: Turn::new(PORT_TURN),
            output_emitted: true,
        };
        for state in [State::Idle, generating, State::Completed] {
            assert_eq!(
                decide(&state, &valid_result(TerminalKind::Succeeded)),
                Decision::Reject(RejectReason::TerminalAlreadyClosed),
                "result in {state:?} should absorb as TerminalAlreadyClosed"
            );
        }
    }

    #[test]
    fn port_result_wrong_responder_rejects_unauthorized() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.allowed_responder_claim = Some(AllowedResponder::Executor(ExecutorId::from_static(
            "impostor",
        )));
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::UnauthorizedResponder)
        );
    }

    #[test]
    fn port_result_missing_responder_claim_rejects_unauthorized() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.allowed_responder_claim = None;
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::UnauthorizedResponder)
        );
    }

    #[test]
    fn port_result_stale_epoch_rejected() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.target_epoch = Some(Epoch::new(1));
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::StaleEpoch)
        );
    }

    #[test]
    fn port_result_missing_epoch_rejects_stale_epoch() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.target_epoch = None;
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::StaleEpoch)
        );
    }

    #[test]
    fn port_result_stale_turn_rejected() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.parent_turn = Some(Turn::new(PORT_TURN + 1));
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::StaleTurn)
        );
    }

    #[test]
    fn port_result_missing_parent_turn_rejects_stale_turn() {
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.parent_turn = None;
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::StaleTurn)
        );
    }

    // ---- validation ordering: responder is checked before epoch ----------

    #[test]
    fn responder_check_precedes_epoch_check() {
        // Both responder and epoch are wrong; the responder reject wins (pins order).
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.allowed_responder_claim = Some(AllowedResponder::Executor(ExecutorId::from_static(
            "impostor",
        )));
        cmd.target_epoch = Some(Epoch::new(99));
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::UnauthorizedResponder)
        );
    }

    #[test]
    fn epoch_check_precedes_turn_check() {
        // Both epoch and turn are wrong; the epoch reject wins (pins order).
        let mut cmd = valid_result(TerminalKind::Succeeded);
        cmd.target_epoch = Some(Epoch::new(99));
        cmd.parent_turn = Some(Turn::new(PORT_TURN + 5));
        assert_eq!(
            decide(&awaiting_with_open(), &cmd),
            Decision::Reject(RejectReason::StaleEpoch)
        );
    }
}
