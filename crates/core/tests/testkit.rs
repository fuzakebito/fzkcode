//! Self-checks for the property-test foundation (`tests/support/`): generators
//! produce schema-valid values, the reference model obeys its metamorphic
//! relations, and the model's commit/reject classification matches `core::decide`.
//!
//! ## Proptest case-count profiles (`PROPTEST_CASES`)
//!
//! Each generator below is driven through `proptest`'s `TestRunner`, which honours
//! the standard `PROPTEST_CASES` environment variable (`Config::cases`) — no code
//! change is needed to retune effort:
//!
//! - local:    `PROPTEST_CASES=64   cargo test -p core -- testkit` (fast loop)
//! - CI:       `PROPTEST_CASES=1024 cargo test -p core -- testkit` (thorough)
//! - mutation: `PROPTEST_CASES=16   cargo mutants ...` (T26 — keep runs cheap)
//!
//! With no override proptest uses its default (256) cases.
//!
//! NOTE: this crate's package is literally named `core`, which shadows the
//! sysroot `core` in the test crate's prelude. `proptest!`/`prop_assert!` expand
//! to unhygienic `core::` paths that then fail to resolve, so the suites use the
//! macro-free `TestRunner::run(&strategy, ...)` API with std `assert!` instead.

mod support;

use std::collections::BTreeMap;

use proptest::test_runner::TestRunner;

use core::ids::{CellId, CmdId, CorrelationId, Epoch, ExecutorId, LogicalPortId, Turn};
use core::message::{command_digest, Command, CommandPayload};
use core::port::{AllowedResponder, OpenPortMeta, TerminalKind};
use core::state::State;

use support::{
    arb_command, arb_state, arb_transitions, assert_deterministic_replay,
    assert_ordered_outputs_eq, assert_prefix_suffix_replay_eq, command_is_schema_valid,
    decide_commits, model_accepts, replay, state_is_structurally_valid, ModelState, Transition,
};

#[test]
fn testkit_generators_valid_commands() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_command(), |cmd| {
            assert!(
                command_is_schema_valid(&cmd),
                "schema-invalid command: {cmd:?}"
            );
            assert_eq!(command_digest(&cmd), command_digest(&cmd));
            Ok(())
        })
        .unwrap();
}

#[test]
fn testkit_generators_valid_states() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_state(), |state| {
            assert!(
                state_is_structurally_valid(&state),
                "invalid state: {state:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn testkit_model_prefix_suffix_replay() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_transitions(), |transitions| {
            assert_prefix_suffix_replay_eq(&transitions);
            Ok(())
        })
        .unwrap();
}

#[test]
fn testkit_model_deterministic_replay() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_transitions(), |transitions| {
            assert_deterministic_replay(&transitions);
            assert_ordered_outputs_eq(&replay(&transitions), &replay(&transitions));
            Ok(())
        })
        .unwrap();
}

#[test]
fn testkit_model_cross_checks_decide_legality() {
    let mut runner = TestRunner::default();
    runner
        .run(&(arb_state(), arb_command()), |(state, cmd)| {
            assert_eq!(
                model_accepts(&state, &cmd),
                decide_commits(&state, &cmd),
                "model/decide disagreed: state={state:?} cmd={cmd:?}"
            );
            Ok(())
        })
        .unwrap();
}

// ----- deterministic anchors guaranteeing each path is exercised -----

fn corr(s: &str) -> CorrelationId {
    CorrelationId::new(s.to_owned())
}

fn responder() -> AllowedResponder {
    AllowedResponder::Executor(ExecutorId::from_static("exec"))
}

fn meta(turn: u64, epoch: u64) -> OpenPortMeta {
    OpenPortMeta {
        logical_port_id: LogicalPortId::from_static("lp"),
        allowed_responder: responder(),
        epoch: Epoch::new(epoch),
        parent_turn: Turn::new(turn),
    }
}

fn assert_completed(state: &ModelState) {
    assert_eq!(
        *state,
        ModelState::Completed,
        "expected Completed, got {state:?}"
    );
}

#[test]
fn testkit_model_replays_full_turn_lifecycle() {
    // given: a full open->close->complete turn driven through the model
    let log = vec![
        Transition::StartTurn { turn: Turn::new(1) },
        Transition::TurnOutput,
        Transition::PortOpened {
            correlation_id: corr("c1"),
            meta: meta(1, 0),
        },
        Transition::PortTerminal {
            correlation_id: corr("c1"),
            kind: TerminalKind::Succeeded,
        },
        Transition::TurnCompleted,
    ];

    // when: folded from the initial state (and prefix+suffix consistent)
    let final_state = assert_prefix_suffix_replay_eq(&log);

    // then: the only open port closes back to Generating, then Completed
    assert_completed(&final_state);
}

#[test]
fn testkit_model_awaiting_ports_keeps_multiple_open_in_order() {
    // given: a Generating turn that opens two correlations out of key order
    let log = vec![
        Transition::StartTurn { turn: Turn::new(1) },
        Transition::PortOpened {
            correlation_id: corr("c2"),
            meta: meta(1, 0),
        },
        Transition::PortOpened {
            correlation_id: corr("c1"),
            meta: meta(1, 0),
        },
    ];

    // when/then: both stay open in deterministic key order
    let state = replay(&log);
    assert_eq!(state.open_correlations(), vec![corr("c1"), corr("c2")]);
}

#[test]
fn testkit_model_accept_path_is_reachable_and_matches_decide() {
    // given: an AwaitingPorts state with one open port and a fully-valid result
    let mut open = BTreeMap::new();
    open.insert(corr("c1"), meta(7, 0));
    let state = State::AwaitingPorts {
        turn: Turn::new(7),
        output_emitted: true,
        open,
    };
    let cmd = Command {
        cmd_id: CmdId::from_static("cmd-1"),
        cell_id: CellId::from_static("cell-1"),
        correlation_id: Some(corr("c1")),
        payload: CommandPayload::PortResult {
            outcome: TerminalKind::Succeeded,
        },
        observed_revision: None,
        target_epoch: Some(Epoch::new(0)),
        parent_turn: Some(Turn::new(7)),
        allowed_responder_claim: Some(responder()),
    };

    // then: both the model and the real decide ACCEPT (accept path is live)
    assert!(model_accepts(&state, &cmd));
    assert!(decide_commits(&state, &cmd));
    assert_eq!(model_accepts(&state, &cmd), decide_commits(&state, &cmd));
}
