mod support;

use proptest::test_runner::TestRunner;

use core::decide::decide;
use core::decision::Decision;
use core::event::{decode_event, encode_event, Event};
use core::evolve::{evolve, fold_total};
use core::ids::{CellId, CmdId};
use core::message::{Command, CommandPayload};
use core::state::State;

use support::{arb_command, arb_transitions, assert_prefix_suffix_replay_eq};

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

fn append_committed(decision: Decision, state: &mut State, log: &mut Vec<Event>) {
    if let Decision::Commit(batch) = decision {
        for event in batch.events() {
            *state = evolve(state.clone(), event);
            log.push(event.clone());
        }
    }
}

fn committed_log(commands: &[Command]) -> Vec<Event> {
    let mut state = State::initial();
    let mut log = Vec::new();
    for command in commands {
        append_committed(decide(&state, command), &mut state, &mut log);
    }
    log
}

fn start_then_output_log() -> Vec<Event> {
    committed_log(&[
        lifecycle_command(CommandPayload::StartTurn),
        lifecycle_command(CommandPayload::SubmitOutput),
    ])
}

#[test]
fn empty_log_folds_to_idle() {
    assert_eq!(fold_total(&[]), State::Idle);
}

#[test]
fn append_only_prefix_suffix_property_over_decided_events() {
    let mut runner = TestRunner::default();
    runner
        .run(
            &proptest::collection::vec(arb_command(), 0..40),
            |commands| {
                let log = committed_log(&commands);
                let whole = fold_total(&log);

                for split in 0..=log.len() {
                    let (prefix, suffix) = log.split_at(split);
                    let staged = suffix.iter().fold(fold_total(prefix), evolve);
                    assert_eq!(
                        staged, whole,
                        "prefix plus suffix fold diverged at split {split}: {log:?}"
                    );
                }

                Ok(())
            },
        )
        .unwrap();
}

#[test]
fn support_model_prefix_suffix_property_over_generated_histories() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_transitions(), |transitions| {
            assert_prefix_suffix_replay_eq(&transitions);
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordered_history_is_order_sensitive_for_causal_output_pair() {
    let mut runner = TestRunner::default();
    runner
        .run(&proptest::collection::vec(arb_command(), 0..24), |tail| {
            let mut state = State::initial();
            let mut ordered = Vec::new();
            for command in [
                lifecycle_command(CommandPayload::StartTurn),
                lifecycle_command(CommandPayload::SubmitOutput),
            ] {
                append_committed(decide(&state, &command), &mut state, &mut ordered);
            }
            for command in &tail {
                append_committed(decide(&state, command), &mut state, &mut ordered);
            }

            assert!(
                ordered.len() >= 2,
                "causal pair did not commit: {ordered:?}"
            );
            let mut reordered = ordered.clone();
            reordered.swap(0, 1);

            assert_ne!(
                fold_total(&ordered),
                fold_total(&reordered),
                "reordering a dependent output before its turn must change the fold"
            );

            Ok(())
        })
        .unwrap();
}

#[test]
fn fold_only_surface() {
    let decision = decide(&State::Idle, &lifecycle_command(CommandPayload::StartTurn));
    let Decision::Commit(batch) = decision else {
        panic!("StartTurn from Idle must commit");
    };

    let events: &[Event] = batch.events();
    assert!(!batch.is_empty());
    assert_eq!(batch.len(), events.len());
    assert_eq!(
        fold_total(events),
        events.iter().fold(State::initial(), evolve)
    );

    let decoded: Vec<Event> = events
        .iter()
        .map(|event| decode_event(event.schema_version(), &encode_event(event)).unwrap())
        .collect();
    assert_eq!(fold_total(&decoded), fold_total(events));
}

#[test]
fn decided_history_fold_matches_incremental_state() {
    let mut runner = TestRunner::default();
    runner
        .run(
            &proptest::collection::vec(arb_command(), 0..40),
            |commands| {
                let mut state = State::initial();
                let mut log = Vec::new();
                for command in &commands {
                    append_committed(decide(&state, command), &mut state, &mut log);
                    assert_eq!(state, fold_total(&log), "incremental fold drifted");
                }
                Ok(())
            },
        )
        .unwrap();
}

#[test]
fn start_output_pair_sets_folded_output_flag() {
    assert_eq!(
        fold_total(&start_then_output_log()),
        State::Generating {
            turn: core::ids::Turn::new(1),
            output_emitted: true,
        }
    );
}
