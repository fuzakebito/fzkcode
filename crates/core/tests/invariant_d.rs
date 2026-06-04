//! Invariant suite D — deterministic fold + replay equivalence + metamorphic.
//!
//! This suite pins invariant **D** (deterministic, order-stable folds) at the
//! event level: a committed log replays to the same `State` after a persistence
//! round-trip, `fold_checked` agrees with `fold_total` on every valid log,
//! `derive_effects` is byte-stable across reruns and across a replay reload, the
//! fold is total and obeys the prefix/suffix metamorphic law, and the open-port
//! `BTreeMap` is independent of the order causally-independent ports arrive in.
//!
//! ## Why a hand-built canonical-byte `wire` builder?
//!
//! An integration test cannot mint a `core::Event`: invariant W keeps `EventKind`
//! / `Event::new` crate-private, `event::test_support` is `pub(crate)`, and
//! `decide` (the only public event producer) never emits a `PortOpened` or a
//! `TurnCompleted`. The single public way to obtain the full committed-event
//! vocabulary from outside `core` is exactly the replay/read path this suite is
//! about: build the canonical persisted bytes and reconstruct each event with
//! `decode_event`. The [`wire`] module mirrors `core::event`'s documented,
//! canonical wire format (`[schema u32][tag u8][fields…]`, big-endian, `u64`
//! length-prefixed strings); the layout is pinned on purpose, so a wire-format
//! change SHOULD break this replay suite.
//!
//! ## Macro-free proptest (the `core` shadowing gotcha)
//!
//! This crate's package is literally named `core`, which shadows the sysroot
//! `core` in the test crate's prelude, so `proptest!` / `prop_assert!` expand to
//! unresolvable `core::` paths. Every property is therefore driven through the
//! macro-free `TestRunner::run(&strategy, …)` API with std `assert!`/`assert_eq!`
//! (which still honours `PROPTEST_CASES`). Only the proptest *strategy* builders
//! (`prop_oneof!`, `prop::collection`, `any`, `.prop_map`) are used.

mod support;

use std::collections::BTreeMap;

use proptest::prelude::*;
use proptest::test_runner::TestRunner;

use core::derive_effects::derive_effects;
use core::event::{decode_event, encode_event, Event};
use core::evolve::{evolve, fold_checked, fold_total};
use core::ids::{CellId, CorrelationId, Seq};
use core::port::{OpenPortMeta, ResponseSchema};
use core::state::State;

use support::{arb_open_map, arb_state};

// ===========================================================================
// wire — canonical committed-event bytes -> Event via the public replay path
// ===========================================================================

/// Build canonical event bytes (mirroring `core::event`'s stable codec) and
/// reconstruct committed events through the public `decode_event` read path. This
/// is the only way an integration test can obtain the full event vocabulary
/// without widening invariant-W privacy (see the module docs).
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
    const TAG_TIMER_FIRED: u8 = 9;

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

    #[must_use]
    pub fn timer_fired(correlation_id: &str) -> Event {
        terminal(TAG_TIMER_FIRED, correlation_id)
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

    /// A `PortOpened` whose permitted responder is a fixed executor — the only
    /// shape `derive_effects` projects to an outbound `Intent`.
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
    /// `OpenPortMeta::from(decoded) == *meta`.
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

/// Persist then reconstruct a single committed event through the public codec.
fn roundtrip(event: &Event) -> Event {
    let bytes = encode_event(event);
    decode_event(event.schema_version(), &bytes).expect("committed event re-decodes")
}

/// Round-trip every event in a log (a whole-log persistence/replay reload).
fn roundtrip_log(log: &[Event]) -> Vec<Event> {
    log.iter().map(roundtrip).collect()
}

/// Assign each event the seq it would receive after `store::append` (1-based, the
/// real persisted position), the exact `&[(Seq, Event)]` shape `derive_effects` reads.
fn seq_rows(log: &[Event]) -> Vec<(Seq, Event)> {
    log.iter()
        .enumerate()
        .map(|(index, event)| (Seq::new(index as u64 + 1), event.clone()))
        .collect()
}

/// Pick an alternating response schema so generated logs exercise both `Echo` and
/// `Timer` intent payloads.
fn schema_for(choice: u8) -> ResponseSchema {
    if choice.is_multiple_of(2) {
        ResponseSchema::Echo
    } else {
        ResponseSchema::Timer
    }
}

// ----- generators -----------------------------------------------------------

/// Any single committed event (the full MVP vocabulary), schema-valid but NOT
/// necessarily legal in sequence — `fold_total`/`evolve` are total, so an
/// arbitrary mix exercises the no-op absorption paths.
fn arb_any_event() -> impl Strategy<Value = Event> {
    let correlation = "[a-d]";
    prop_oneof![
        (0u64..4).prop_map(wire::turn_started),
        (0u64..4).prop_map(wire::turn_output),
        (0u64..4).prop_map(wire::turn_completed),
        (correlation, 0u64..4, any::<bool>()).prop_map(|(corr, turn, timer)| {
            let schema = if timer {
                ResponseSchema::Timer
            } else {
                ResponseSchema::Echo
            };
            wire::port_opened_executor(&corr, turn, schema)
        }),
        correlation.prop_map(|corr| wire::port_succeeded(&corr)),
        correlation.prop_map(|corr| wire::port_failed(&corr)),
        correlation.prop_map(|corr| wire::port_timed_out(&corr)),
        correlation.prop_map(|corr| wire::port_cancelled(&corr)),
        correlation.prop_map(|corr| wire::timer_fired(&corr)),
    ]
}

/// An arbitrary (possibly illegal) committed-event log.
fn arb_any_event_log() -> impl Strategy<Value = Vec<Event>> {
    prop::collection::vec(arb_any_event(), 0..24)
}

/// A structurally VALID committed-event log: walk the folded `State` and only
/// emit a legal next event, with globally-unique correlation ids (so the running
/// checked tracker in `fold_checked` never sees a reused id). Mirrors the in-crate
/// `evolve::tests::arb_valid_log`, but mints events through the public replay path.
fn arb_valid_event_log() -> impl Strategy<Value = Vec<Event>> {
    prop::collection::vec(0u8..6, 0..24).prop_map(|choices| build_valid_log(&choices))
}

fn build_valid_log(choices: &[u8]) -> Vec<Event> {
    let mut log = Vec::new();
    let mut state = State::initial();
    let mut next_corr: u64 = 0;
    let mut turn_counter: u64 = 0;
    for &choice in choices {
        let event = match (&state, choice) {
            // A resting state can only start a fresh turn.
            (State::Idle | State::Completed, _) => {
                turn_counter += 1;
                Some(wire::turn_started(turn_counter))
            }
            // An active turn: emit output, complete, or open a fresh port.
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
                    let corr = format!("k{next_corr}");
                    next_corr += 1;
                    Some(wire::port_opened_executor(&corr, turn.get(), schema_for(c)))
                }
            },
            // Awaiting ports: emit output, close the first open port, or open another.
            (
                State::AwaitingPorts {
                    turn,
                    output_emitted,
                    open,
                },
                c,
            ) => match c {
                0 if !output_emitted => Some(wire::turn_output(turn.get())),
                1 => open
                    .keys()
                    .next()
                    .map(|corr| wire::port_succeeded(corr.as_str())),
                _ => {
                    let corr = format!("k{next_corr}");
                    next_corr += 1;
                    Some(wire::port_opened_executor(&corr, turn.get(), schema_for(c)))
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

// ===========================================================================
// replay equivalence
// ===========================================================================

#[test]
fn replay_equivalence_preserves_events_and_fold() {
    // empty-log anchor: the total projection of nothing is Idle.
    assert_eq!(fold_total(&[]), State::Idle);

    let mut runner = TestRunner::default();
    runner
        .run(&arb_any_event_log(), |log| {
            let reloaded = roundtrip_log(&log);
            // decode∘encode is identity on a committed event.
            assert_eq!(reloaded, log, "encode/decode round-trip changed the log");
            // re-encoding after a decode is byte-identical (canonical codec).
            for (original, again) in log.iter().zip(&reloaded) {
                assert_eq!(
                    encode_event(original),
                    encode_event(again),
                    "re-encode after decode was not byte-identical"
                );
            }
            // replay equivalence: the folded state is identical before/after reload.
            assert_eq!(
                fold_total(&log),
                fold_total(&reloaded),
                "fold_total diverged after a persistence round-trip"
            );
            Ok(())
        })
        .unwrap();
}

// ===========================================================================
// checked-vs-total agreement (valid logs only)
// ===========================================================================

#[test]
fn fold_checked_agrees_with_fold_total_on_valid_logs() {
    // empty-log anchor.
    assert_eq!(fold_checked(&[]), Ok(State::Idle));

    let mut runner = TestRunner::default();
    runner
        .run(&arb_valid_event_log(), |log| {
            let total = fold_total(&log);
            assert_eq!(
                fold_checked(&log),
                Ok(total.clone()),
                "fold_checked disagreed with fold_total on a valid log: {log:?}"
            );
            // the agreement survives a persistence round-trip (replay reload).
            let reloaded = roundtrip_log(&log);
            assert_eq!(
                fold_checked(&reloaded),
                Ok(total),
                "fold_checked disagreed with fold_total after a replay reload"
            );
            Ok(())
        })
        .unwrap();
}

// ===========================================================================
// effect determinism
// ===========================================================================

#[test]
fn derive_effects_is_deterministic_across_runs_and_replay() {
    let cell = CellId::from_static("cell-d");

    // deterministic anchor: an executor PortOpened derives exactly one stable intent.
    let anchor = vec![
        wire::turn_started(1),
        wire::port_opened_executor("c1", 1, ResponseSchema::Echo),
    ];
    let anchor_rows = seq_rows(&anchor);
    let anchor_intents = derive_effects(&cell, &anchor_rows);
    assert_eq!(
        anchor_intents.len(),
        1,
        "an executor PortOpened must derive one intent"
    );
    assert_eq!(
        derive_effects(&cell, &anchor_rows),
        anchor_intents,
        "derive_effects was not deterministic on repeat"
    );

    let mut runner = TestRunner::default();
    runner
        .run(&arb_valid_event_log(), |log| {
            let rows = seq_rows(&log);
            let once = derive_effects(&cell, &rows);
            // determinism across repeated runs (byte-identical intents).
            assert_eq!(
                derive_effects(&cell, &rows),
                once,
                "derive_effects was not deterministic across runs"
            );
            // re-deriving from replay-reloaded rows reproduces identical intents.
            let reloaded = seq_rows(&roundtrip_log(&log));
            assert_eq!(
                derive_effects(&cell, &reloaded),
                once,
                "derive_effects diverged after a replay reload"
            );
            Ok(())
        })
        .unwrap();
}

// ===========================================================================
// prefix/suffix metamorphic fold
// ===========================================================================

#[test]
fn prefix_suffix_metamorphic_fold_holds_at_every_split() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_any_event_log(), |log| {
            let whole = fold_total(&log);
            for split in 0..=log.len() {
                let (prefix, suffix) = log.split_at(split);
                // fold_total(a ++ b) == b.iter().fold(fold_total(a), evolve)
                let staged = suffix.iter().fold(fold_total(prefix), evolve);
                assert_eq!(
                    staged, whole,
                    "prefix++suffix fold diverged at split {split}"
                );
            }
            Ok(())
        })
        .unwrap();
}

// ===========================================================================
// totality
// ===========================================================================

#[test]
fn fold_total_and_evolve_are_total() {
    // evolve never panics and never yields an empty AwaitingPorts over arbitrary pairs.
    let mut runner = TestRunner::default();
    runner
        .run(&(arb_state(), arb_any_event()), |(state, event)| {
            let next = evolve(state, &event);
            if let State::AwaitingPorts { open, .. } = &next {
                assert!(!open.is_empty(), "evolve produced an empty AwaitingPorts");
            }
            Ok(())
        })
        .unwrap();

    // fold_total over arbitrary event sequences never panics either.
    let mut runner = TestRunner::default();
    runner
        .run(&arb_any_event_log(), |log| {
            let state = fold_total(&log);
            if let State::AwaitingPorts { open, .. } = &state {
                assert!(
                    !open.is_empty(),
                    "fold_total produced an empty AwaitingPorts"
                );
            }
            Ok(())
        })
        .unwrap();
}

// ===========================================================================
// BTree insertion-order independence
// ===========================================================================

#[test]
fn order_independence_open_map_via_fold() {
    // Opening the same causally-independent correlations in any arrival order folds
    // to the same AwaitingPorts state (the open map is a deterministic, sorted BTreeMap).
    let corrs = ["alpha", "bravo", "charlie", "delta"];
    let permutations: [[usize; 4]; 4] = [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2], [2, 0, 3, 1]];

    let folded: Vec<State> = permutations
        .iter()
        .map(|perm| {
            let mut log = vec![wire::turn_started(1)];
            for &i in perm {
                log.push(wire::port_opened_executor(
                    corrs[i],
                    1,
                    ResponseSchema::Echo,
                ));
            }
            fold_total(&log)
        })
        .collect();

    for state in &folded[1..] {
        assert_eq!(
            *state, folded[0],
            "open arrival order changed the folded state"
        );
    }
    // the surviving open map is in deterministic sorted key order.
    match &folded[0] {
        State::AwaitingPorts { open, .. } => {
            let keys: Vec<&str> = open.keys().map(CorrelationId::as_str).collect();
            assert_eq!(
                keys,
                vec!["alpha", "bravo", "charlie", "delta"],
                "open map keys were not in deterministic sorted order"
            );
        }
        other => panic!("expected AwaitingPorts, got {other:?}"),
    }
}

#[test]
fn order_independence_btreemap_insertion_is_deterministic() {
    let mut runner = TestRunner::default();
    runner
        .run(&arb_open_map(), |open| {
            // Fold the same opens in forward vs reverse arrival order.
            let forward = fold_open_map(open.iter());
            let reverse = fold_open_map(open.iter().rev());
            assert_eq!(
                forward, reverse,
                "open arrival order changed the folded state"
            );
            // and a directly-rebuilt BTreeMap is insertion-order independent too.
            let rebuilt_forward: BTreeMap<CorrelationId, OpenPortMeta> =
                open.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            let rebuilt_reverse: BTreeMap<CorrelationId, OpenPortMeta> = open
                .iter()
                .rev()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            assert_eq!(rebuilt_forward, rebuilt_reverse);
            Ok(())
        })
        .unwrap();
}

/// Fold a turn that opens every `(correlation, meta)` in `entries` arrival order.
fn fold_open_map<'a>(
    entries: impl Iterator<Item = (&'a CorrelationId, &'a OpenPortMeta)>,
) -> State {
    let mut log = vec![wire::turn_started(1)];
    for (correlation, meta) in entries {
        log.push(wire::port_opened_from_meta(correlation.as_str(), meta));
    }
    fold_total(&log)
}
