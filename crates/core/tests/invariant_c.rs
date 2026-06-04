//! Invariant suite C — correlation terminal-once / responder / epoch / turn.
//!
//! This suite pins invariant **C** ("only the permitted responder may close a
//! port, exactly once, at the right epoch/turn") end-to-end through the public
//! pipeline: `decide` classifies a result `Command`, `evolve`/`fold_total` folds
//! the committed terminal, and `port_projection` derives the open/terminal
//! read-model. It proves:
//!
//! - **terminal-once**: under generated interleavings of result outcomes for one
//!   correlation (success-then-timeout, timeout-then-success, duplicate-success),
//!   `decide` commits EXACTLY ONE terminal event; every later result for that
//!   correlation is absorbed as `Reject(TerminalAlreadyClosed)` and commits nothing;
//! - **responder authorization** (invariant C): a wrong `allowed_responder_claim`
//!   is `Reject(UnauthorizedResponder)` and closes no port;
//! - **epoch/turn freshness**: a wrong `target_epoch` is `Reject(StaleEpoch)`, a
//!   wrong `parent_turn` is `Reject(StaleTurn)`, neither closing a port;
//! - **State/projection agreement**: for real generated logs, `State::AwaitingPorts.open`
//!   (via `fold_total`) and `port_projection`'s open/terminal view never diverge —
//!   they fold the SAME shared `PortTracker` reducer (T8/T11).
//!
//! ## Why a hand-built canonical-byte `wire` builder? (invariant W / privacy)
//!
//! An integration test cannot mint a `core::Event`: invariant W keeps `EventKind`
//! / `Event::new` crate-private, `event::test_support` is `pub(crate)`, and
//! `decide` (the only public event producer) never emits a `PortOpened`. The
//! single public way to obtain the full committed-event vocabulary from outside
//! `core` — needed for a NON-trivial, non-empty open-port agreement test — is the
//! replay/read path: build the canonical persisted bytes and reconstruct each
//! event with `decode_event` (same seam used by invariant suite D). The [`wire`]
//! module mirrors `core::event`'s documented canonical wire format; the layout is
//! pinned on purpose, so a wire-format change SHOULD break this suite.
//!
//! ## Macro-free proptest (the `core` shadowing gotcha)
//!
//! This crate's package is literally named `core`, which shadows the sysroot
//! `core` in the test crate's prelude, so `proptest!` / `prop_assert!` expand to
//! unresolvable `core::` paths. Every property is therefore driven through the
//! macro-free `TestRunner::run(&strategy, …)` API with std `assert!`/`assert_eq!`
//! (which still honours `PROPTEST_CASES`). Only the proptest *strategy* builders
//! (`prop_oneof!`, `prop::collection`, `.prop_map`) are used.

mod support;

use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::TestRunner;

use core::decide::decide;
use core::decision::{Decision, RejectReason};
use core::event::Event;
use core::evolve::{evolve, fold_total};
use core::ids::{CellId, CmdId, CorrelationId, Epoch, ExecutorId, LogicalPortId, Turn};
use core::message::{Command, CommandPayload};
use core::port::{AllowedResponder, OpenPortMeta, ResponseSchema, TerminalKind};
use core::projection::port_projection;
use core::state::State;

use support::{arb_open_map, arb_terminal_kind, model_of};

// ===========================================================================
// wire — canonical committed-event bytes -> Event via the public replay path
// ===========================================================================

/// Build canonical event bytes (mirroring `core::event`'s stable codec) and
/// reconstruct committed events through the public `decode_event` read path. This
/// is the only way an integration test can obtain `PortOpened` (and the rest of
/// the vocabulary) without widening invariant-W privacy (see the module docs).
mod wire {
    use core::event::{decode_event, Event, EVENT_SCHEMA_VERSION};
    use core::ids::ExecutorId;
    use core::port::{AllowedResponder, OpenPortMeta, ResponseSchema};

    // Fixed wire tags — the persisted contract from `core::event`'s canonical codec.
    const TAG_TURN_STARTED: u8 = 1;
    const TAG_TURN_OUTPUT: u8 = 2;
    const TAG_TURN_COMPLETED: u8 = 3;
    const TAG_PORT_OPENED: u8 = 4;
    const TAG_PORT_SUCCEEDED: u8 = 5;
    const TAG_PORT_FAILED: u8 = 6;
    const TAG_PORT_TIMED_OUT: u8 = 7;
    const TAG_PORT_CANCELLED: u8 = 8;

    const RESPONDER_CELL: u8 = 1;
    const RESPONDER_EXECUTOR: u8 = 2;
    const SCHEMA_ECHO: u8 = 1;
    const SCHEMA_TIMER: u8 = 2;
    const TIMEOUT_NONE: u8 = 0;

    fn put_u8(buf: &mut Vec<u8>, v: u8) {
        buf.push(v);
    }

    fn put_u32(buf: &mut Vec<u8>, v: u32) {
        buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_u64(buf: &mut Vec<u8>, v: u64) {
        buf.extend_from_slice(&v.to_be_bytes());
    }

    fn put_str(buf: &mut Vec<u8>, s: &str) {
        put_u64(buf, s.len() as u64);
        buf.extend_from_slice(s.as_bytes());
    }

    /// A fresh buffer carrying the canonical `[schema_version u32]` header.
    fn header() -> Vec<u8> {
        let mut buf = Vec::new();
        put_u32(&mut buf, EVENT_SCHEMA_VERSION.get());
        buf
    }

    /// Reconstruct a committed event from hand-built canonical bytes. A failure
    /// here is a builder/codec mismatch (a test bug), never expected at runtime.
    fn decode(buf: &[u8]) -> Event {
        decode_event(EVENT_SCHEMA_VERSION, buf).expect("canonical event bytes decode")
    }

    fn lifecycle(tag: u8, turn: u64) -> Event {
        let mut buf = header();
        put_u8(&mut buf, tag);
        put_u64(&mut buf, turn);
        decode(&buf)
    }

    #[must_use]
    pub fn turn_started(turn: u64) -> Event {
        lifecycle(TAG_TURN_STARTED, turn)
    }

    #[must_use]
    pub fn turn_output(turn: u64) -> Event {
        lifecycle(TAG_TURN_OUTPUT, turn)
    }

    #[must_use]
    pub fn turn_completed(turn: u64) -> Event {
        lifecycle(TAG_TURN_COMPLETED, turn)
    }

    fn terminal(tag: u8, correlation_id: &str) -> Event {
        let mut buf = header();
        put_u8(&mut buf, tag);
        put_str(&mut buf, correlation_id);
        decode(&buf)
    }

    #[must_use]
    pub fn port_succeeded(correlation_id: &str) -> Event {
        terminal(TAG_PORT_SUCCEEDED, correlation_id)
    }

    #[must_use]
    pub fn port_failed(correlation_id: &str) -> Event {
        terminal(TAG_PORT_FAILED, correlation_id)
    }

    #[must_use]
    pub fn port_timed_out(correlation_id: &str) -> Event {
        terminal(TAG_PORT_TIMED_OUT, correlation_id)
    }

    #[must_use]
    pub fn port_cancelled(correlation_id: &str) -> Event {
        terminal(TAG_PORT_CANCELLED, correlation_id)
    }

    fn put_responder(buf: &mut Vec<u8>, responder: &AllowedResponder) {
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

    #[allow(clippy::too_many_arguments)]
    fn port_opened_raw(
        correlation_id: &str,
        logical_port: &str,
        responder: &AllowedResponder,
        schema: ResponseSchema,
        parent_turn: u64,
        epoch: u64,
        idempotency_key: &str,
    ) -> Event {
        let mut buf = header();
        put_u8(&mut buf, TAG_PORT_OPENED);
        put_str(&mut buf, correlation_id);
        put_str(&mut buf, logical_port);
        put_responder(&mut buf, responder);
        put_u8(
            &mut buf,
            match schema {
                ResponseSchema::Echo => SCHEMA_ECHO,
                ResponseSchema::Timer => SCHEMA_TIMER,
            },
        );
        put_u8(&mut buf, TIMEOUT_NONE);
        put_u64(&mut buf, parent_turn);
        put_u64(&mut buf, epoch);
        put_str(&mut buf, idempotency_key);
        decode(&buf)
    }

    /// A `PortOpened` whose permitted responder is a fixed executor.
    #[must_use]
    pub fn port_opened_executor(
        correlation_id: &str,
        parent_turn: u64,
        schema: ResponseSchema,
    ) -> Event {
        let responder = AllowedResponder::Executor(ExecutorId::from_static("exec"));
        port_opened_raw(
            correlation_id,
            "lp",
            &responder,
            schema,
            parent_turn,
            0,
            "idem",
        )
    }

    /// Rebuild a `PortOpened` event carrying `meta`'s four open-port fields, with
    /// inert placeholders for the three fields `OpenPortMeta` does not retain, so
    /// `OpenPortMeta::from(decoded) == *meta` and the folded `State::AwaitingPorts.open`
    /// entry is byte-identical to `meta`.
    #[must_use]
    pub fn port_opened_from_meta(correlation_id: &str, meta: &OpenPortMeta) -> Event {
        port_opened_raw(
            correlation_id,
            meta.logical_port_id.as_str(),
            &meta.allowed_responder,
            ResponseSchema::Echo,
            meta.parent_turn.get(),
            meta.epoch.get(),
            "",
        )
    }
}

// ===========================================================================
// shared helpers
// ===========================================================================

fn corr(s: &str) -> CorrelationId {
    CorrelationId::new(s.to_owned())
}

/// The fixed open-port metadata used by the deterministic terminal-once anchors.
fn anchor_meta() -> OpenPortMeta {
    OpenPortMeta {
        logical_port_id: LogicalPortId::from_static("lp"),
        allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
        epoch: Epoch::new(0),
        parent_turn: Turn::new(1),
    }
}

/// The first `(correlation, meta)` entry of a non-empty open map (deterministic
/// BTreeMap key order). `arb_open_map` always yields at least one entry.
fn first_entry(ports: &BTreeMap<CorrelationId, OpenPortMeta>) -> (CorrelationId, OpenPortMeta) {
    let (correlation_id, meta) = ports
        .iter()
        .next()
        .expect("arb_open_map yields a non-empty map");
    (correlation_id.clone(), meta.clone())
}

/// Build a REAL `State::AwaitingPorts` whose `open` map equals `ports`, by folding
/// a committed log (`turn_started` then one `PortOpened` per port) through
/// `fold_total`. Drives core behaviour rather than hand-constructing the state.
fn awaiting_via_log(ports: &BTreeMap<CorrelationId, OpenPortMeta>) -> State {
    let mut log = vec![wire::turn_started(1)];
    for (correlation_id, meta) in ports {
        log.push(wire::port_opened_from_meta(correlation_id.as_str(), meta));
    }
    fold_total(&log)
}

/// A fully-valid result `Command` for `(correlation_id, meta)`. Reject tests mutate
/// exactly ONE field away from this baseline to isolate a single `RejectReason`.
fn result_command(
    correlation_id: &CorrelationId,
    meta: &OpenPortMeta,
    outcome: TerminalKind,
) -> Command {
    Command {
        cmd_id: CmdId::from_static("result-cmd"),
        cell_id: CellId::from_static("cell"),
        correlation_id: Some(correlation_id.clone()),
        payload: CommandPayload::PortResult { outcome },
        observed_revision: None,
        target_epoch: Some(meta.epoch),
        parent_turn: Some(meta.parent_turn),
        allowed_responder_claim: Some(meta.allowed_responder.clone()),
    }
}

/// Borrow the events of a `Commit`, panicking on any other outcome.
fn commit_events(decision: &Decision) -> &[Event] {
    match decision {
        Decision::Commit(batch) => batch.events(),
        other => panic!("expected Commit, got {other:?}"),
    }
}

/// A responder guaranteed unequal to `responder`: switch the enum variant (a
/// `Cell` is never equal to an `Executor`, whatever the wrapped id).
fn different_responder(responder: &AllowedResponder) -> AllowedResponder {
    match responder {
        AllowedResponder::Executor(_) => AllowedResponder::Cell(CellId::from_static("other")),
        AllowedResponder::Cell(_) => AllowedResponder::Executor(ExecutorId::from_static("other")),
    }
}

/// Prove a rejected attempt closed NO port: a subsequent fully-valid result for
/// the same correlation still commits a terminal (the port stayed open).
fn assert_no_terminal_committed(
    state: &State,
    correlation_id: &CorrelationId,
    meta: &OpenPortMeta,
) {
    let valid = decide(
        state,
        &result_command(correlation_id, meta, TerminalKind::Succeeded),
    );
    assert!(
        matches!(valid, Decision::Commit(_)),
        "a rejected attempt must not have closed the port (valid result no longer commits)"
    );
}

// ===========================================================================
// terminal-once
// ===========================================================================

/// Drive a generated interleaving of result outcomes for ONE correlation through
/// `decide` + `evolve`: exactly the first valid result commits its terminal; every
/// later result is absorbed as `Reject(TerminalAlreadyClosed)` and commits nothing.
#[test]
fn terminal_once_under_interleavings() {
    let mut runner = TestRunner::default();
    runner
        .run(
            &(
                arb_open_map(),
                prop::collection::vec(arb_terminal_kind(), 1..6),
            ),
            |(ports, outcomes)| {
                let (correlation_id, meta) = first_entry(&ports);
                let mut state = awaiting_via_log(&ports);
                let mut committed_terminals = 0usize;

                for outcome in outcomes {
                    let command = result_command(&correlation_id, &meta, outcome);
                    match decide(&state, &command) {
                        Decision::Commit(batch) => {
                            assert_eq!(
                                committed_terminals, 0,
                                "a second terminal committed for one correlation"
                            );
                            let events = batch.events();
                            assert_eq!(events.len(), 1, "a result commits exactly one event");
                            assert_eq!(events[0].correlation_id(), Some(&correlation_id));
                            assert_eq!(events[0].terminal_kind(), Some(outcome));
                            state = events.iter().fold(state, evolve);
                            committed_terminals += 1;
                        }
                        Decision::Reject(reason) => {
                            assert_eq!(
                                committed_terminals, 1,
                                "the first valid result must commit, got reject {reason:?}"
                            );
                            assert_eq!(
                                reason,
                                RejectReason::TerminalAlreadyClosed,
                                "a post-terminal redelivery must absorb as TerminalAlreadyClosed"
                            );
                        }
                        Decision::NoOp => panic!("decide returned NoOp for a port result"),
                    }
                }

                assert_eq!(
                    committed_terminals, 1,
                    "exactly one terminal event must commit per correlation"
                );
                Ok(())
            },
        )
        .unwrap();
}

/// success-then-timeout: the success commits the single terminal; the later
/// timeout for the same correlation is absorbed (no second terminal).
#[test]
fn terminal_once_success_then_timeout() {
    assert_terminal_once(TerminalKind::Succeeded, TerminalKind::TimedOut);
}

/// timeout-then-success: the timeout commits first; the later success is absorbed.
#[test]
fn terminal_once_timeout_then_success() {
    assert_terminal_once(TerminalKind::TimedOut, TerminalKind::Succeeded);
}

/// duplicate-success: a redelivered identical success is absorbed, not double-counted.
#[test]
fn terminal_once_duplicate_success() {
    assert_terminal_once(TerminalKind::Succeeded, TerminalKind::Succeeded);
}

/// The terminal-once anchor: a single open port, the first result of `first_kind`
/// commits exactly one terminal; a second result of `second_kind` is absorbed.
fn assert_terminal_once(first_kind: TerminalKind, second_kind: TerminalKind) {
    let correlation_id = corr("c1");
    let meta = anchor_meta();
    let mut ports = BTreeMap::new();
    ports.insert(correlation_id.clone(), meta.clone());
    let state = awaiting_via_log(&ports);

    // the first result commits exactly one terminal of `first_kind`
    let first = decide(&state, &result_command(&correlation_id, &meta, first_kind));
    let events = commit_events(&first);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].terminal_kind(), Some(first_kind));
    assert_eq!(events[0].correlation_id(), Some(&correlation_id));
    let closed = events.iter().fold(state, evolve);

    // a second result for the same correlation commits no second terminal
    let second = decide(
        &closed,
        &result_command(&correlation_id, &meta, second_kind),
    );
    assert_eq!(
        second,
        Decision::Reject(RejectReason::TerminalAlreadyClosed)
    );
    assert!(
        !matches!(second, Decision::Commit(_)),
        "no second terminal may commit"
    );
}

// ===========================================================================
// responder / epoch / turn rejects  (filter: `rejects`)
// ===========================================================================

/// Invariant C: a result whose claimed responder is not the open port's
/// `allowed_responder` is `Reject(UnauthorizedResponder)` and closes no port.
#[test]
fn unauthorized_responder_rejects() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_open_map(), |ports| {
            let (correlation_id, meta) = first_entry(&ports);
            let state = awaiting_via_log(&ports);
            let mut command = result_command(&correlation_id, &meta, TerminalKind::Succeeded);
            command.allowed_responder_claim = Some(different_responder(&meta.allowed_responder));

            assert_eq!(
                decide(&state, &command),
                Decision::Reject(RejectReason::UnauthorizedResponder)
            );
            assert_no_terminal_committed(&state, &correlation_id, &meta);
            Ok(())
        })
        .unwrap();
}

/// A result whose `target_epoch` is not the open port's epoch is `Reject(StaleEpoch)`
/// (responder kept valid so the epoch check is the one that fires) and closes no port.
#[test]
fn stale_epoch_rejects() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_open_map(), |ports| {
            let (correlation_id, meta) = first_entry(&ports);
            let state = awaiting_via_log(&ports);
            let mut command = result_command(&correlation_id, &meta, TerminalKind::Succeeded);
            command.target_epoch = Some(Epoch::new(meta.epoch.get().wrapping_add(1)));

            assert_eq!(
                decide(&state, &command),
                Decision::Reject(RejectReason::StaleEpoch)
            );
            assert_no_terminal_committed(&state, &correlation_id, &meta);
            Ok(())
        })
        .unwrap();
}

/// A result whose `parent_turn` is not the open port's turn is `Reject(StaleTurn)`
/// (responder + epoch kept valid so the turn check is the one that fires) and
/// closes no port.
#[test]
fn stale_turn_rejects() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_open_map(), |ports| {
            let (correlation_id, meta) = first_entry(&ports);
            let state = awaiting_via_log(&ports);
            let mut command = result_command(&correlation_id, &meta, TerminalKind::Succeeded);
            command.parent_turn = Some(Turn::new(meta.parent_turn.get().wrapping_add(1)));

            assert_eq!(
                decide(&state, &command),
                Decision::Reject(RejectReason::StaleTurn)
            );
            assert_no_terminal_committed(&state, &correlation_id, &meta);
            Ok(())
        })
        .unwrap();
}

/// After a real terminal closes a correlation (committed via `decide` + folded via
/// `evolve`), any later result for it is `Reject(TerminalAlreadyClosed)` and commits
/// no second terminal — across generated first/second outcome pairs.
#[test]
fn post_terminal_result_rejects_terminal_already_closed() {
    let mut runner = TestRunner::default();
    runner
        .run(
            &(arb_open_map(), arb_terminal_kind(), arb_terminal_kind()),
            |(ports, first_kind, second_kind)| {
                let (correlation_id, meta) = first_entry(&ports);
                let state = awaiting_via_log(&ports);

                let first = decide(&state, &result_command(&correlation_id, &meta, first_kind));
                let events = commit_events(&first);
                assert_eq!(
                    events.len(),
                    1,
                    "the first valid result commits one terminal"
                );
                let closed = events.iter().fold(state, evolve);

                let second = decide(
                    &closed,
                    &result_command(&correlation_id, &meta, second_kind),
                );
                assert_eq!(
                    second,
                    Decision::Reject(RejectReason::TerminalAlreadyClosed)
                );
                assert!(
                    !matches!(second, Decision::Commit(_)),
                    "no second terminal may commit"
                );
                Ok(())
            },
        )
        .unwrap();
}

// ===========================================================================
// State.open vs port_projection agreement  (filter: `state_projection_agreement`)
// ===========================================================================

/// `State::AwaitingPorts.open` (via `fold_total`) and `port_projection`'s
/// open/terminal view never diverge: both fold the SAME shared `PortTracker`
/// reducer (T8/T11). Exercised over generated valid logs that open AND close ports
/// through the public replay seam, plus a deterministic non-empty anchor.
#[test]
fn state_projection_agreement() {
    // non-empty anchor: open two ports, close one; the other stays open in BOTH views.
    let anchor = vec![
        wire::turn_started(1),
        wire::turn_output(1),
        wire::port_opened_executor("c1", 1, ResponseSchema::Echo),
        wire::port_opened_executor("c2", 1, ResponseSchema::Timer),
        wire::port_succeeded("c1"),
    ];
    assert_state_projection_agree(&anchor);
    let state = fold_total(&anchor);
    match &state {
        State::AwaitingPorts { open, .. } => {
            assert_eq!(
                open.keys().map(CorrelationId::as_str).collect::<Vec<_>>(),
                vec!["c2"]
            );
        }
        other => panic!("expected AwaitingPorts with c2 open, got {other:?}"),
    }
    let projection = port_projection(&anchor);
    assert!(
        projection.is_open(&corr("c2")),
        "c2 must be open in the projection"
    );
    assert!(
        projection.is_terminal(&corr("c1")),
        "c1 must be terminal in the projection"
    );
    assert!(
        !projection.is_open(&corr("c1")),
        "c1 must not be open in the projection"
    );

    let mut runner = TestRunner::default();
    runner
        .run(&arb_valid_port_log(), |log| {
            assert_state_projection_agree(&log);
            Ok(())
        })
        .unwrap();
}

/// Fold `log` both ways and assert `State.open` and the projection agree exactly
/// (key-for-key AND meta-for-meta), per-correlation open/terminal views are
/// consistent, and the reference model mirrors `State.open` in deterministic order.
fn assert_state_projection_agree(log: &[Event]) {
    let state = fold_total(log);
    let projection = port_projection(log);

    let state_open: BTreeMap<CorrelationId, OpenPortMeta> = match &state {
        State::AwaitingPorts { open, .. } => open.clone(),
        _ => BTreeMap::new(),
    };

    // State.open and the projection's open-port map are byte-identical maps.
    assert_eq!(
        &state_open,
        projection.open_ports(),
        "State.open vs PortProjection.open_ports diverged for {log:?}"
    );

    // per-correlation open/terminal view agreement over every correlation in the log.
    for correlation_id in log.iter().filter_map(Event::correlation_id) {
        let in_state_open = state_open.contains_key(correlation_id);
        assert_eq!(
            in_state_open,
            projection.is_open(correlation_id),
            "open view disagreed for {correlation_id:?}"
        );
        if projection.is_terminal(correlation_id) {
            assert!(
                !in_state_open,
                "projection reports {correlation_id:?} terminal while State holds it open"
            );
        }
    }

    // the reference model mirrors State.open exactly (ordered open-correlations, invariant D).
    assert_eq!(
        model_of(&state).open_correlations(),
        state_open.keys().cloned().collect::<Vec<_>>()
    );
}

/// A structurally VALID committed-event log: walk the folded `State` and only emit
/// a legal next event, with globally-unique correlation ids. Opens ports and closes
/// them with every terminal kind, so the agreement is exercised on non-empty open
/// sets. Mints events through the public replay seam (mirrors `evolve`'s in-crate
/// `arb_valid_log` and invariant suite D's builder).
fn arb_valid_port_log() -> impl Strategy<Value = Vec<Event>> {
    prop::collection::vec(0u8..6, 0..28).prop_map(|choices| build_valid_log(&choices))
}

fn build_valid_log(choices: &[u8]) -> Vec<Event> {
    let mut log = Vec::new();
    let mut state = State::initial();
    let mut next_corr: u64 = 0;
    let mut turn_counter: u64 = 0;
    for &choice in choices {
        let event = match (&state, choice) {
            // a resting state can only start a fresh turn
            (State::Idle | State::Completed, _) => {
                turn_counter += 1;
                Some(wire::turn_started(turn_counter))
            }
            // an active turn: emit output, complete, or open a fresh port
            (
                State::Generating {
                    turn,
                    output_emitted,
                },
                c,
            ) => match c {
                0 if !output_emitted => Some(wire::turn_output(turn.get())),
                1 => Some(wire::turn_completed(turn.get())),
                _ => {
                    let correlation = format!("k{next_corr}");
                    next_corr += 1;
                    Some(wire::port_opened_executor(
                        &correlation,
                        turn.get(),
                        schema_for(c),
                    ))
                }
            },
            // awaiting ports: emit output, close the first open port (each terminal
            // kind), or open another fresh port
            (
                State::AwaitingPorts {
                    turn,
                    output_emitted,
                    open,
                },
                c,
            ) => match c {
                0 if !output_emitted => Some(wire::turn_output(turn.get())),
                1 => open.keys().next().map(|c| wire::port_succeeded(c.as_str())),
                2 => open.keys().next().map(|c| wire::port_failed(c.as_str())),
                3 => open.keys().next().map(|c| wire::port_timed_out(c.as_str())),
                4 => open.keys().next().map(|c| wire::port_cancelled(c.as_str())),
                _ => {
                    let correlation = format!("k{next_corr}");
                    next_corr += 1;
                    Some(wire::port_opened_executor(
                        &correlation,
                        turn.get(),
                        schema_for(c),
                    ))
                }
            },
            _ => None,
        };
        if let Some(event) = event {
            state = evolve(state, &event);
            log.push(event);
        }
    }
    log
}

/// Alternate the response schema so generated opens exercise both payload shapes
/// (the schema is not retained in `OpenPortMeta`, so it never affects agreement).
fn schema_for(choice: u8) -> ResponseSchema {
    if choice.is_multiple_of(2) {
        ResponseSchema::Echo
    } else {
        ResponseSchema::Timer
    }
}
