//! Total, deterministic state projection over committed events.
//!
//! [`evolve`] is the pure transition `evolve(state, event) -> state`: it realizes
//! the T4 legal transition table (`crate::state`) and is **total** — every
//! `(state, event)` pair returns a [`State`] and never panics. A second
//! `TurnOutput`, a terminal for a never-opened correlation, a port event with no
//! active turn: all are absorbed as no-ops here. Detecting those structurally
//! impossible logs is the job of [`fold_checked`], not [`evolve`].
//!
//! Two fold entry points share these transition rules:
//! - [`fold_total`] = `events.iter().fold(State::initial(), evolve)`. The TOTAL
//!   in-memory projection (`fold([]) == Idle`); never errors. This is the state
//!   `decide` (T9) reads.
//! - [`fold_checked`] re-folds the same events under a running checked
//!   [`PortTracker`] plus lifecycle validation, returning [`ReplayError`] for a
//!   structurally impossible persisted log. It agrees with [`fold_total`] on every
//!   valid log; `store::load_cell` / `recover` (T17/T24) use it so a corrupt or
//!   decode-buggy log surfaces as an error instead of a silently wrong `State`.
//!
//! ## One reducer, no drift (review item 6)
//!
//! All `State::AwaitingPorts.open` mutation is delegated to the shared T5
//! [`PortTracker`]: each port-relevant event becomes a [`PortTransition`] via
//! [`Event::port_transition`], is fed through [`PortTracker::apply`] /
//! [`PortTracker::apply_checked`], and the resulting [`PortTracker::open_ports`] is
//! mirrored back into the state. `core::projection` (T11) folds the SAME reducer,
//! so `State.open` and the projection cannot diverge by construction. `evolve`
//! never inserts into or removes from the open map directly.
//!
//! Determinism: only `BTreeMap` (inside `State`/`PortTracker`); no clock, random,
//! or IO.

use std::collections::BTreeMap;
use std::fmt;

use crate::event::{Event, EventKind};
use crate::ids::{CellId, CorrelationId, IdempotencyKey, Turn};
use crate::port::{
    OpenPortMeta, PortOpened, PortReplayError, PortTracker, PortTransition, ResponseSchema,
    TimeoutPolicy,
};
use crate::state::State;

// ===========================================================================
// evolve — the total per-event transition
// ===========================================================================

/// Apply one committed `event` to `state`, returning the next [`State`].
///
/// TOTAL: every `(state, event)` pair returns a state and never panics. Port
/// lifecycle is delegated to the shared [`PortTracker`] (review item 6); a port
/// event with no active turn, a redundant `TurnOutput`, or any other off-table
/// pair is a no-op (the state is returned unchanged). Rejecting an impossible
/// event is `decide`'s (T9) and [`fold_checked`]'s job, not this function's.
#[must_use]
pub fn evolve(state: State, event: &Event) -> State {
    // Port-lifecycle events (PortOpened + the four terminals) carry a
    // `PortTransition`; route them through the shared reducer.
    if let Some(transition) = event.port_transition() {
        return evolve_port(state, transition);
    }
    match event.kind() {
        EventKind::TurnStarted { turn, .. } => evolve_turn_started(state, *turn),
        EventKind::TurnOutput { .. } => evolve_turn_output(state),
        EventKind::TurnCompleted { .. } => evolve_turn_completed(state),
        // A timer firing drives the `Deadline` await predicate (T5/T9), not the
        // port reducer; a rejected-event audit record changes no folded state.
        EventKind::TimerFired { .. } | EventKind::RejectedEvent { .. } => state,
        // The port variants are handled above via `port_transition`. They are
        // listed (not `_`) so adding a new `EventKind` fails to compile here
        // instead of silently becoming a no-op.
        EventKind::PortOpened { .. }
        | EventKind::PortSucceeded { .. }
        | EventKind::PortFailed { .. }
        | EventKind::PortTimedOut { .. }
        | EventKind::PortCancelled { .. } => state,
    }
}

/// `TurnStarted`: open a fresh turn from `Idle` or `Completed`; any other state
/// is a no-op (a turn is already in flight or the Cell is in a terminal sink).
fn evolve_turn_started(state: State, turn: Turn) -> State {
    match state {
        State::Idle | State::Completed => State::Generating {
            turn,
            output_emitted: false,
        },
        other => other,
    }
}

/// `TurnOutput`: flip the active turn's `output_emitted` to `true` without
/// changing the variant. The flag is set unconditionally, so a second
/// `TurnOutput` for the same turn is a no-op. No active turn ⇒ no-op.
fn evolve_turn_output(state: State) -> State {
    match state {
        State::Generating { turn, .. } => State::Generating {
            turn,
            output_emitted: true,
        },
        State::AwaitingPorts { turn, open, .. } => State::AwaitingPorts {
            turn,
            output_emitted: true,
            open,
        },
        other => other,
    }
}

/// `TurnCompleted`: complete a `Generating` turn. From `AwaitingPorts` (ports
/// still open) or any other state it is a no-op.
fn evolve_turn_completed(state: State) -> State {
    match state {
        State::Generating { .. } => State::Completed,
        other => other,
    }
}

/// Apply a port `PortOpened`/terminal transition through the shared
/// [`PortTracker`]. Only the active-turn variants react; a port event with no
/// active turn is a no-op (total).
fn evolve_port(state: State, transition: PortTransition<'_>) -> State {
    match state {
        State::Generating {
            turn,
            output_emitted,
        } => apply_port(turn, output_emitted, &BTreeMap::new(), transition),
        State::AwaitingPorts {
            turn,
            output_emitted,
            open,
        } => apply_port(turn, output_emitted, &open, transition),
        other => other,
    }
}

/// Drive `current_open` + `transition` through a fresh [`PortTracker`] and mirror
/// the resulting open-port set back into the lifecycle state, preserving `turn`
/// and `output_emitted`. When the open set empties the turn falls back to
/// `Generating`; otherwise it is `AwaitingPorts`.
///
/// The open-set arithmetic (first-open-wins, terminal removal) lives entirely in
/// [`PortTracker`]; this function only seeds the tracker and clones
/// [`PortTracker::open_ports`] back — it never inserts/removes on the map itself.
fn apply_port(
    turn: Turn,
    output_emitted: bool,
    current_open: &BTreeMap<CorrelationId, OpenPortMeta>,
    transition: PortTransition<'_>,
) -> State {
    let owner = evolve_owner();
    let mut tracker = PortTracker::new();
    for (correlation_id, meta) in current_open {
        let opened = rebuild_port_opened(correlation_id, meta);
        tracker.apply(&owner, PortTransition::Open(&opened));
    }
    tracker.apply(&owner, transition);
    let open = tracker.open_ports().clone();
    if open.is_empty() {
        State::Generating {
            turn,
            output_emitted,
        }
    } else {
        State::AwaitingPorts {
            turn,
            output_emitted,
            open,
        }
    }
}

/// Replay a currently-open port back into a fresh [`PortTracker`].
///
/// [`OpenPortMeta::from`] retains only `logical_port_id`, `allowed_responder`,
/// `epoch`, and `parent_turn`; the three fields it drops (`response_schema`,
/// `timeout_policy`, `idempotency_key`) are filled with inert placeholders that
/// can never reach the mirrored open set, so the rebuilt `OpenPortMeta` is
/// byte-identical to the original.
fn rebuild_port_opened(correlation_id: &CorrelationId, meta: &OpenPortMeta) -> PortOpened {
    PortOpened {
        correlation_id: correlation_id.clone(),
        logical_port_id: meta.logical_port_id.clone(),
        allowed_responder: meta.allowed_responder.clone(),
        response_schema: ResponseSchema::Echo,
        timeout_policy: TimeoutPolicy::None,
        parent_turn: meta.parent_turn,
        epoch: meta.epoch,
        idempotency_key: IdempotencyKey::from_static(""),
    }
}

/// A fixed owner placeholder for `evolve`'s tracker calls. The owner never
/// appears in `State::AwaitingPorts.open` (only [`PortTracker::open_ports`] — the
/// `OpenPortMeta` map — is mirrored), so its value is immaterial to the result.
fn evolve_owner() -> CellId {
    CellId::from_static("<evolve>")
}

// ===========================================================================
// fold entry points
// ===========================================================================

/// The TOTAL in-memory projection: fold every event from [`State::initial`].
///
/// `fold_total(&[]) == State::Idle`. Never errors; impossible events are absorbed
/// as no-ops (see [`evolve`]). This is the state `decide` (T9) reads.
#[must_use]
pub fn fold_total(events: &[Event]) -> State {
    events.iter().fold(State::initial(), evolve)
}

/// CHECKED replay validation for persisted logs.
///
/// Re-folds `events` under a running checked [`PortTracker`] plus lifecycle
/// validation. Returns `Ok(state)` with `state == fold_total(events)` for every
/// structurally valid log, and [`ReplayError`] for a structurally impossible one
/// (terminal for a never-opened correlation, a duplicate `PortOpened`, a second
/// terminal, a `TurnOutput`/port event with no active turn, or an off-table
/// lifecycle edge).
///
/// # Errors
/// Returns a [`ReplayError`] identifying the 0-based index of the offending event
/// when the log could not have been produced by a correct `decide`/`evolve`
/// pipeline.
pub fn fold_checked(events: &[Event]) -> Result<State, ReplayError> {
    let owner = evolve_owner();
    let mut state = State::initial();
    let mut tracker = PortTracker::new();
    for (index, event) in events.iter().enumerate() {
        state = step_checked(state, &mut tracker, &owner, event, index)?;
    }
    Ok(state)
}

/// One checked fold step: validate `event` against `state`/`tracker`, then apply
/// the same transition `evolve` would. On a valid log this returns exactly what
/// `evolve` returns, keeping `fold_checked` in agreement with `fold_total`.
fn step_checked(
    state: State,
    tracker: &mut PortTracker,
    owner: &CellId,
    event: &Event,
    index: usize,
) -> Result<State, ReplayError> {
    if let Some(transition) = event.port_transition() {
        return step_port_checked(state, tracker, owner, transition, index);
    }
    match event.kind() {
        EventKind::TurnStarted { turn, .. } => match state {
            State::Idle | State::Completed => Ok(State::Generating {
                turn: *turn,
                output_emitted: false,
            }),
            _ => Err(ReplayError::ImpossibleTransition { at: index }),
        },
        EventKind::TurnOutput { .. } => match state {
            State::Generating {
                turn,
                output_emitted,
            } => {
                if output_emitted {
                    // A turn emits its single final output at most once (invariant L).
                    Err(ReplayError::DuplicateOutput { at: index })
                } else {
                    Ok(State::Generating {
                        turn,
                        output_emitted: true,
                    })
                }
            }
            State::AwaitingPorts {
                turn,
                output_emitted,
                open,
            } => {
                if output_emitted {
                    Err(ReplayError::DuplicateOutput { at: index })
                } else {
                    Ok(State::AwaitingPorts {
                        turn,
                        output_emitted: true,
                        open,
                    })
                }
            }
            _ => Err(ReplayError::OutputWithoutTurn { at: index }),
        },
        EventKind::TurnCompleted { .. } => match state {
            State::Generating { .. } => Ok(State::Completed),
            _ => Err(ReplayError::ImpossibleTransition { at: index }),
        },
        EventKind::TimerFired { .. } | EventKind::RejectedEvent { .. } => Ok(state),
        // Handled above via `port_transition`; listed for exhaustiveness so a new
        // `EventKind` fails to compile rather than slipping through.
        EventKind::PortOpened { .. }
        | EventKind::PortSucceeded { .. }
        | EventKind::PortFailed { .. }
        | EventKind::PortTimedOut { .. }
        | EventKind::PortCancelled { .. } => Ok(state),
    }
}

/// Checked port step: reject a port event with no active turn, drive the running
/// tracker with [`PortTracker::apply_checked`], then mirror its open set back into
/// the lifecycle state (same shape `evolve` produces).
fn step_port_checked(
    state: State,
    tracker: &mut PortTracker,
    owner: &CellId,
    transition: PortTransition<'_>,
    index: usize,
) -> Result<State, ReplayError> {
    let (turn, output_emitted) = match state {
        State::Generating {
            turn,
            output_emitted,
        }
        | State::AwaitingPorts {
            turn,
            output_emitted,
            ..
        } => (turn, output_emitted),
        // A port event with no active turn cannot occur in a correct log.
        _ => return Err(ReplayError::ImpossibleTransition { at: index }),
    };
    tracker
        .apply_checked(owner, transition)
        .map_err(|err| ReplayError::from_port(err, index))?;
    let open = tracker.open_ports().clone();
    Ok(if open.is_empty() {
        State::Generating {
            turn,
            output_emitted,
        }
    } else {
        State::AwaitingPorts {
            turn,
            output_emitted,
            open,
        }
    })
}

// ===========================================================================
// ReplayError
// ===========================================================================

/// A structurally impossible persisted log encountered by [`fold_checked`].
///
/// Each variant carries `at`: the 0-based index of the offending event in the
/// replayed log (the replay position; no `Seq` is threaded into `evolve`). The
/// taxonomy is extensible.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ReplayError {
    /// A lifecycle event illegal for the current state (e.g. `TurnStarted` while a
    /// turn is in flight, `TurnCompleted` while ports are still open, a port event
    /// with no active turn, or a second terminal for a correlation).
    ImpossibleTransition {
        /// 0-based index of the offending event.
        at: usize,
    },
    /// A terminal event for a correlation that was never opened.
    UnknownTerminalCorrelation {
        /// 0-based index of the offending event.
        at: usize,
        /// The never-opened correlation.
        correlation_id: CorrelationId,
    },
    /// A second `PortOpened` for an already-open (or already-terminal) correlation.
    DuplicateOpen {
        /// 0-based index of the offending event.
        at: usize,
        /// The already-known correlation.
        correlation_id: CorrelationId,
    },
    /// A `TurnOutput` with no active turn to attach it to.
    OutputWithoutTurn {
        /// 0-based index of the offending event.
        at: usize,
    },
    /// A second `TurnOutput` for a turn that already emitted its final output
    /// (invariant L).
    DuplicateOutput {
        /// 0-based index of the offending event.
        at: usize,
    },
}

impl ReplayError {
    /// Map a [`PortReplayError`] from the checked [`PortTracker`] into a
    /// [`ReplayError`] tagged with the replay position. `AlreadyTerminal` has no
    /// dedicated public variant, so it folds into [`ReplayError::ImpossibleTransition`].
    fn from_port(err: PortReplayError, at: usize) -> Self {
        match err {
            PortReplayError::DuplicateOpen { correlation_id } => {
                ReplayError::DuplicateOpen { at, correlation_id }
            }
            PortReplayError::TerminalWithoutOpen { correlation_id } => {
                ReplayError::UnknownTerminalCorrelation { at, correlation_id }
            }
            PortReplayError::AlreadyTerminal { .. } => ReplayError::ImpossibleTransition { at },
        }
    }
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplayError::ImpossibleTransition { at } => {
                write!(f, "impossible lifecycle transition at event {at}")
            }
            ReplayError::UnknownTerminalCorrelation { at, correlation_id } => write!(
                f,
                "terminal for never-opened correlation {correlation_id:?} at event {at}"
            ),
            ReplayError::DuplicateOpen { at, correlation_id } => write!(
                f,
                "duplicate PortOpened for correlation {correlation_id:?} at event {at}"
            ),
            ReplayError::OutputWithoutTurn { at } => {
                write!(f, "TurnOutput with no active turn at event {at}")
            }
            ReplayError::DuplicateOutput { at } => {
                write!(
                    f,
                    "second TurnOutput for an already-emitted turn at event {at}"
                )
            }
        }
    }
}

impl std::error::Error for ReplayError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::test_support::{
        port_cancelled, port_failed, port_opened, port_succeeded, port_timed_out, rejected,
        timer_fired, turn_completed, turn_output, turn_started,
    };
    use crate::event::RejectedReason;
    use crate::ids::{Epoch, ExecutorId, LogicalPortId};
    use crate::port::{AllowedResponder, ResponseSchema, TimeoutPolicy};
    use crate::state::FailureReason;
    use proptest::prelude::*;
    use proptest::test_runner::TestRunner;

    // ---- helpers ----------------------------------------------------------

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn meta(turn: u64, epoch: u64) -> OpenPortMeta {
        OpenPortMeta {
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
            epoch: Epoch::new(epoch),
            parent_turn: Turn::new(turn),
        }
    }

    fn opened(correlation: &str, turn: u64, epoch: u64) -> PortOpened {
        PortOpened {
            correlation_id: cid(correlation),
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
            response_schema: ResponseSchema::Echo,
            timeout_policy: TimeoutPolicy::None,
            parent_turn: Turn::new(turn),
            epoch: Epoch::new(epoch),
            idempotency_key: IdempotencyKey::from_static("idem"),
        }
    }

    // ---- an independent reference model (the obvious BTreeMap impl) --------

    /// An event distilled into the event-free model vocabulary, mirroring
    /// `tests/support::Transition`.
    enum Tr {
        StartTurn(Turn),
        Output,
        Open(CorrelationId, OpenPortMeta),
        Terminal(CorrelationId),
        Completed,
        Noop,
    }

    fn classify(event: &Event) -> Tr {
        match event.kind() {
            EventKind::TurnStarted { turn, .. } => Tr::StartTurn(*turn),
            EventKind::TurnOutput { .. } => Tr::Output,
            EventKind::TurnCompleted { .. } => Tr::Completed,
            EventKind::PortOpened { opened, .. } => {
                Tr::Open(opened.correlation_id.clone(), OpenPortMeta::from(opened))
            }
            EventKind::PortSucceeded { correlation_id, .. }
            | EventKind::PortFailed { correlation_id, .. }
            | EventKind::PortTimedOut { correlation_id, .. }
            | EventKind::PortCancelled { correlation_id, .. } => {
                Tr::Terminal(correlation_id.clone())
            }
            EventKind::TimerFired { .. } | EventKind::RejectedEvent { .. } => Tr::Noop,
        }
    }

    /// The obviously-correct reference transition — direct `BTreeMap`
    /// insert/remove, independent of `evolve`'s `PortTracker` delegation. Mirrors
    /// `tests/support::ModelState::apply` exactly.
    fn reference_apply(state: State, event: &Event) -> State {
        match (state, classify(event)) {
            (State::Idle | State::Completed, Tr::StartTurn(turn)) => State::Generating {
                turn,
                output_emitted: false,
            },
            (State::Generating { turn, .. }, Tr::Output) => State::Generating {
                turn,
                output_emitted: true,
            },
            (State::AwaitingPorts { turn, open, .. }, Tr::Output) => State::AwaitingPorts {
                turn,
                output_emitted: true,
                open,
            },
            (
                State::Generating {
                    turn,
                    output_emitted,
                },
                Tr::Open(c, m),
            ) => {
                let mut open = BTreeMap::new();
                open.insert(c, m);
                State::AwaitingPorts {
                    turn,
                    output_emitted,
                    open,
                }
            }
            (
                State::AwaitingPorts {
                    turn,
                    output_emitted,
                    mut open,
                },
                Tr::Open(c, m),
            ) => {
                open.entry(c).or_insert(m);
                State::AwaitingPorts {
                    turn,
                    output_emitted,
                    open,
                }
            }
            (
                State::AwaitingPorts {
                    turn,
                    output_emitted,
                    mut open,
                },
                Tr::Terminal(c),
            ) => {
                open.remove(&c);
                if open.is_empty() {
                    State::Generating {
                        turn,
                        output_emitted,
                    }
                } else {
                    State::AwaitingPorts {
                        turn,
                        output_emitted,
                        open,
                    }
                }
            }
            (State::Generating { .. }, Tr::Completed) => State::Completed,
            (other, _) => other,
        }
    }

    // ---- proptest strategies (in-crate; can mint Events) ------------------

    fn arb_event() -> impl Strategy<Value = Event> {
        let corr = "[a-d]";
        let lifecycle = prop_oneof![
            (0u64..4).prop_map(|t| turn_started(Turn::new(t))),
            (0u64..4).prop_map(|t| turn_output(Turn::new(t))),
            (0u64..4).prop_map(|t| turn_completed(Turn::new(t))),
        ];
        let terminals = prop_oneof![
            corr.prop_map(|c| port_succeeded(cid(&c))),
            corr.prop_map(|c| port_failed(cid(&c))),
            corr.prop_map(|c| port_timed_out(cid(&c))),
            corr.prop_map(|c| port_cancelled(cid(&c))),
            corr.prop_map(|c| timer_fired(cid(&c))),
        ];
        let opens = (corr, 0u64..4, 0u64..4)
            .prop_map(|(c, turn, epoch)| port_opened(opened(&c, turn, epoch)));
        prop_oneof![
            lifecycle,
            terminals,
            opens,
            Just(rejected(RejectedReason::Stale)),
        ]
    }

    fn arb_open_meta() -> impl Strategy<Value = OpenPortMeta> {
        (0u64..4, 0u64..4).prop_map(|(t, e)| meta(t, e))
    }

    fn arb_state() -> impl Strategy<Value = State> {
        let open_map =
            prop::collection::btree_map("[a-d]".prop_map(|c| cid(&c)), arb_open_meta(), 1..4);
        prop_oneof![
            Just(State::Idle),
            Just(State::Completed),
            Just(State::Cancelled),
            (0u64..4, any::<bool>()).prop_map(|(t, oe)| State::Generating {
                turn: Turn::new(t),
                output_emitted: oe,
            }),
            (0u64..4, any::<bool>(), open_map).prop_map(|(t, oe, open)| State::AwaitingPorts {
                turn: Turn::new(t),
                output_emitted: oe,
                open,
            }),
            prop_oneof![
                Just(FailureReason::PortFailed),
                Just(FailureReason::PortTimedOut),
                Just(FailureReason::Internal),
            ]
            .prop_map(|reason| State::Failed { reason }),
        ]
    }

    /// Build a structurally VALID event log by walking a model state and only
    /// emitting legal events, with GLOBALLY UNIQUE correlation ids (so the running
    /// checked tracker in `fold_checked` never sees a reused id).
    fn arb_valid_log() -> impl Strategy<Value = Vec<Event>> {
        prop::collection::vec(0u8..6, 0..30).prop_map(|choices| {
            let mut log = Vec::new();
            let mut state = State::initial();
            let mut next_corr: u64 = 0;
            let mut turn_counter: u64 = 0;
            for choice in choices {
                let event = match (&state, choice) {
                    // StartTurn from Idle/Completed.
                    (State::Idle | State::Completed, _) => {
                        turn_counter += 1;
                        Some(turn_started(Turn::new(turn_counter)))
                    }
                    // From an active turn, pick a legal event.
                    (
                        State::Generating {
                            turn,
                            output_emitted,
                        },
                        c,
                    ) => match c {
                        0 if !output_emitted => Some(turn_output(*turn)),
                        1 => Some(turn_completed(*turn)),
                        _ => {
                            let corr = format!("k{next_corr}");
                            next_corr += 1;
                            Some(port_opened(opened(&corr, turn.get(), 0)))
                        }
                    },
                    (
                        State::AwaitingPorts {
                            turn,
                            output_emitted,
                            open,
                        },
                        c,
                    ) => match c {
                        0 if !output_emitted => Some(turn_output(*turn)),
                        1 => {
                            // close the first open correlation
                            let corr = open.keys().next().cloned();
                            corr.map(port_succeeded)
                        }
                        _ => {
                            let corr = format!("k{next_corr}");
                            next_corr += 1;
                            Some(port_opened(opened(&corr, turn.get(), 0)))
                        }
                    },
                    _ => None,
                };
                if let Some(ev) = event {
                    state = evolve(state, &ev);
                    log.push(ev);
                }
            }
            log
        })
    }

    // ---- model_equivalence ------------------------------------------------

    #[test]
    fn model_equivalence() {
        // empty log folds to Idle
        assert_eq!(fold_total(&[]), State::Idle);

        // per-(state,event) agreement with the independent reference model
        let mut runner = TestRunner::default();
        runner
            .run(&(arb_state(), arb_event()), |(state, event)| {
                let got = evolve(state.clone(), &event);
                let want = reference_apply(state, &event);
                assert_eq!(got, want, "evolve diverged from reference model");
                Ok(())
            })
            .unwrap();

        // whole-sequence agreement: fold_total == reference fold
        let mut runner = TestRunner::default();
        runner
            .run(&prop::collection::vec(arb_event(), 0..24), |events| {
                let got = fold_total(&events);
                let want = events.iter().fold(State::initial(), reference_apply);
                assert_eq!(got, want, "fold_total diverged from reference fold");
                Ok(())
            })
            .unwrap();
    }

    // ---- output_emitted_flip ----------------------------------------------

    #[test]
    fn output_emitted_flip() {
        // first TurnOutput sets the flag
        let s = State::Generating {
            turn: Turn::new(1),
            output_emitted: false,
        };
        let s = evolve(s, &turn_output(Turn::new(1)));
        assert_eq!(
            s,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true
            }
        );

        // a second TurnOutput is a no-op in evolve
        let again = evolve(s.clone(), &turn_output(Turn::new(1)));
        assert_eq!(again, s);

        // the flag survives a port open/close cycle (Generating -> AwaitingPorts -> Generating)
        let s = evolve(s, &port_opened(opened("c1", 1, 0)));
        match &s {
            State::AwaitingPorts {
                output_emitted,
                open,
                ..
            } => {
                assert!(*output_emitted, "flag must survive into AwaitingPorts");
                assert!(open.contains_key(&cid("c1")));
            }
            other => panic!("expected AwaitingPorts, got {other:?}"),
        }
        // a TurnOutput while AwaitingPorts also keeps the flag true (no-op)
        let s = evolve(s, &turn_output(Turn::new(1)));
        match &s {
            State::AwaitingPorts { output_emitted, .. } => assert!(*output_emitted),
            other => panic!("expected AwaitingPorts, got {other:?}"),
        }
        // closing the only port returns to Generating carrying output_emitted
        let s = evolve(s, &port_succeeded(cid("c1")));
        assert_eq!(
            s,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true
            }
        );
    }

    #[test]
    fn full_turn_lifecycle_through_ports() {
        let log = vec![
            turn_started(Turn::new(1)),
            turn_output(Turn::new(1)),
            port_opened(opened("c2", 1, 0)),
            port_opened(opened("c1", 1, 0)),
            port_succeeded(cid("c2")),
            // still one port open
        ];
        let state = fold_total(&log);
        match &state {
            State::AwaitingPorts {
                open,
                output_emitted,
                turn,
            } => {
                assert_eq!(*turn, Turn::new(1));
                assert!(*output_emitted);
                // deterministic key order, only c1 remains open
                assert_eq!(open.keys().cloned().collect::<Vec<_>>(), vec![cid("c1")]);
            }
            other => panic!("expected AwaitingPorts, got {other:?}"),
        }
        // close the last port -> Generating, then complete
        let state = evolve(state, &port_succeeded(cid("c1")));
        assert_eq!(
            state,
            State::Generating {
                turn: Turn::new(1),
                output_emitted: true
            }
        );
        let state = evolve(state, &turn_completed(Turn::new(1)));
        assert_eq!(state, State::Completed);
    }

    // ---- totality ---------------------------------------------------------

    #[test]
    fn totality() {
        // evolve never panics and always returns a structurally valid state over
        // arbitrary (state, event) pairs.
        let mut runner = TestRunner::default();
        runner
            .run(&(arb_state(), arb_event()), |(state, event)| {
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
            .run(&prop::collection::vec(arb_event(), 0..40), |events| {
                let s = fold_total(&events);
                if let State::AwaitingPorts { open, .. } = &s {
                    assert!(!open.is_empty());
                }
                Ok(())
            })
            .unwrap();
    }

    // ---- fold_checked_agrees ----------------------------------------------

    #[test]
    fn fold_checked_agrees() {
        // empty log
        assert_eq!(fold_checked(&[]), Ok(State::Idle));

        // every valid log: fold_checked(log) == Ok(fold_total(log))
        let mut runner = TestRunner::default();
        runner
            .run(&arb_valid_log(), |events| {
                let total = fold_total(&events);
                let checked = fold_checked(&events);
                assert_eq!(
                    checked,
                    Ok(total),
                    "fold_checked disagreed with fold_total on a valid log: {events:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    // ---- fold_checked_rejects_impossible ----------------------------------

    #[test]
    fn fold_checked_rejects_impossible() {
        // terminal for a never-opened correlation
        let log = vec![turn_started(Turn::new(1)), port_succeeded(cid("ghost"))];
        // Generating + terminal: the lifecycle has an active turn, but the port was
        // never opened -> UnknownTerminalCorrelation.
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::UnknownTerminalCorrelation {
                at: 1,
                correlation_id: cid("ghost")
            })
        );

        // duplicate PortOpened for the same correlation
        let log = vec![
            turn_started(Turn::new(1)),
            port_opened(opened("c1", 1, 0)),
            port_opened(opened("c1", 1, 0)),
        ];
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::DuplicateOpen {
                at: 2,
                correlation_id: cid("c1")
            })
        );

        // second terminal for an already-terminal correlation
        let log = vec![
            turn_started(Turn::new(1)),
            port_opened(opened("c1", 1, 0)),
            port_succeeded(cid("c1")),
            port_failed(cid("c1")),
        ];
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::ImpossibleTransition { at: 3 })
        );

        // TurnOutput with no active turn
        let log = vec![turn_output(Turn::new(1))];
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::OutputWithoutTurn { at: 0 })
        );

        // second TurnOutput for an already-emitted turn
        let log = vec![
            turn_started(Turn::new(1)),
            turn_output(Turn::new(1)),
            turn_output(Turn::new(1)),
        ];
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::DuplicateOutput { at: 2 })
        );

        // TurnStarted while a turn is already in flight
        let log = vec![turn_started(Turn::new(1)), turn_started(Turn::new(2))];
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::ImpossibleTransition { at: 1 })
        );

        // a port event with no active turn
        let log = vec![port_opened(opened("c1", 1, 0))];
        assert_eq!(
            fold_checked(&log),
            Err(ReplayError::ImpossibleTransition { at: 0 })
        );
    }

    #[test]
    fn fold_checked_accepts_full_lifecycle() {
        let log = vec![
            turn_started(Turn::new(1)),
            turn_output(Turn::new(1)),
            port_opened(opened("c1", 1, 0)),
            port_succeeded(cid("c1")),
            turn_completed(Turn::new(1)),
        ];
        assert_eq!(fold_checked(&log), Ok(State::Completed));
        assert_eq!(fold_checked(&log), Ok(fold_total(&log)));
    }

    #[test]
    fn timer_and_rejected_events_are_noops() {
        let base = State::Generating {
            turn: Turn::new(3),
            output_emitted: true,
        };
        assert_eq!(evolve(base.clone(), &timer_fired(cid("t"))), base);
        assert_eq!(evolve(base.clone(), &rejected(RejectedReason::Stale)), base);
    }

    /// A corrupt persisted log is rejected by `fold_checked` (invariant L/D); the
    /// operator can only act on it if the rejection is informative, so each
    /// `Display` arm must render a non-empty, variant-distinct message carrying the
    /// replay position and (where present) the offending correlation id.
    #[test]
    fn replay_error_display_carries_position_and_correlation() {
        use std::collections::BTreeSet;

        let variants = [
            ReplayError::ImpossibleTransition { at: 7 },
            ReplayError::UnknownTerminalCorrelation {
                at: 3,
                correlation_id: cid("ghost"),
            },
            ReplayError::DuplicateOpen {
                at: 5,
                correlation_id: cid("dup"),
            },
            ReplayError::OutputWithoutTurn { at: 2 },
            ReplayError::DuplicateOutput { at: 9 },
        ];

        let mut rendered = Vec::new();
        for err in &variants {
            let text = err.to_string();
            assert!(
                !text.is_empty(),
                "ReplayError::Display produced empty output for {err:?}"
            );
            let at = match err {
                ReplayError::ImpossibleTransition { at }
                | ReplayError::UnknownTerminalCorrelation { at, .. }
                | ReplayError::DuplicateOpen { at, .. }
                | ReplayError::OutputWithoutTurn { at }
                | ReplayError::DuplicateOutput { at } => *at,
            };
            assert!(
                text.contains(&at.to_string()),
                "Display for {err:?} omitted the event index {at}: {text:?}"
            );
            rendered.push(text);
        }

        assert!(rendered[1].contains("ghost"), "{:?}", rendered[1]);
        assert!(rendered[2].contains("dup"), "{:?}", rendered[2]);

        let unique: BTreeSet<&String> = rendered.iter().collect();
        assert_eq!(
            unique.len(),
            rendered.len(),
            "ReplayError::Display variants are not pairwise distinct: {rendered:?}"
        );
    }
}
