//! Reusable property-test foundation for `core`'s integration suites.
//!
//! Included via `mod support;` by `crates/core/tests/*.rs`. It lives under
//! `tests/` so it never ships in any build of `core`. It provides generators
//! (`proptest` strategies), an obviously-correct reference model ([`ModelState`]
//! + [`Transition`]) shadowing the Cell state machine, and metamorphic helpers.
//!
//! Event construction is intentionally impossible here: `core`'s `Event`/
//! `EventKind`/`DecidedBatch::new` are crate-private (invariant W), so an
//! integration test cannot mint a raw `Event`. The only public path to fresh
//! events is `decide` returning `Decision::Commit(DecidedBatch)`. Suites needing
//! raw event sequences must drive them through `decide` (or add a
//! `tests/compile_fail/` fixture, T14) — they must NOT widen `Event` privacy.
//! [`Transition`] is the event-free stand-in used by the replay relations.

#![allow(dead_code)]

use std::collections::BTreeMap;

use proptest::prelude::*;

use core::decide::decide;
use core::decision::Decision;
use core::ids::{
    CellId, CmdId, CorrelationId, Epoch, ExecutorId, IdempotencyKey, LogicalPortId, Turn,
};
use core::message::{Command, CommandPayload, Destination, IntentPayload};
use core::port::{AllowedResponder, OpenPortMeta, ResponseSchema, TerminalKind, TimeoutPolicy};
use core::state::{FailureReason, State};

// ----- generators (proptest strategies), schema-valid by construction -------

fn arb_id_string() -> impl Strategy<Value = String> {
    "[a-z][a-z0-9]{0,7}"
}

pub fn arb_cell_id() -> impl Strategy<Value = CellId> {
    arb_id_string().prop_map(CellId::new)
}

pub fn arb_cmd_id() -> impl Strategy<Value = CmdId> {
    arb_id_string().prop_map(CmdId::new)
}

pub fn arb_correlation_id() -> impl Strategy<Value = CorrelationId> {
    arb_id_string().prop_map(CorrelationId::new)
}

pub fn arb_logical_port_id() -> impl Strategy<Value = LogicalPortId> {
    arb_id_string().prop_map(LogicalPortId::new)
}

pub fn arb_executor_id() -> impl Strategy<Value = ExecutorId> {
    arb_id_string().prop_map(ExecutorId::new)
}

pub fn arb_idempotency_key() -> impl Strategy<Value = IdempotencyKey> {
    arb_id_string().prop_map(IdempotencyKey::new)
}

pub fn arb_turn() -> impl Strategy<Value = Turn> {
    (0u64..1_000).prop_map(Turn::new)
}

pub fn arb_epoch() -> impl Strategy<Value = Epoch> {
    (0u64..16).prop_map(Epoch::new)
}

pub fn arb_terminal_kind() -> impl Strategy<Value = TerminalKind> {
    prop_oneof![
        Just(TerminalKind::Succeeded),
        Just(TerminalKind::Failed),
        Just(TerminalKind::TimedOut),
        Just(TerminalKind::Cancelled),
    ]
}

pub fn arb_response_schema() -> impl Strategy<Value = ResponseSchema> {
    prop_oneof![Just(ResponseSchema::Echo), Just(ResponseSchema::Timer)]
}

pub fn arb_allowed_responder() -> impl Strategy<Value = AllowedResponder> {
    prop_oneof![
        arb_executor_id().prop_map(AllowedResponder::Executor),
        arb_cell_id().prop_map(AllowedResponder::Cell),
    ]
}

pub fn arb_timeout_policy() -> impl Strategy<Value = TimeoutPolicy> {
    prop_oneof![
        Just(TimeoutPolicy::None),
        arb_correlation_id().prop_map(|timer| TimeoutPolicy::Deadline { timer }),
    ]
}

pub fn arb_destination() -> impl Strategy<Value = Destination> {
    prop_oneof![
        arb_executor_id().prop_map(Destination::Executor),
        arb_cell_id().prop_map(Destination::Cell),
    ]
}

pub fn arb_intent_payload() -> impl Strategy<Value = IntentPayload> {
    prop_oneof![
        ".{0,16}".prop_map(|message| IntentPayload::Echo { message }),
        Just(IntentPayload::Timer),
    ]
}

pub fn arb_open_port_meta() -> impl Strategy<Value = OpenPortMeta> {
    (
        arb_logical_port_id(),
        arb_allowed_responder(),
        arb_epoch(),
        arb_turn(),
    )
        .prop_map(
            |(logical_port_id, allowed_responder, epoch, parent_turn)| OpenPortMeta {
                logical_port_id,
                allowed_responder,
                epoch,
                parent_turn,
            },
        )
}

/// A non-empty open-port set (an empty set is structurally impossible in
/// `AwaitingPorts`).
pub fn arb_open_map() -> impl Strategy<Value = BTreeMap<CorrelationId, OpenPortMeta>> {
    prop::collection::btree_map(arb_correlation_id(), arb_open_port_meta(), 1..4)
}

/// A schema-valid [`Command`]: the port-validation fields are `Some` iff the
/// payload is a `PortResult`, exactly the shape `decide`/the codec expect.
pub fn arb_command() -> impl Strategy<Value = Command> {
    let lifecycle = prop_oneof![
        Just(CommandPayload::StartTurn),
        Just(CommandPayload::SubmitOutput),
    ];
    let arb_lifecycle =
        (arb_cmd_id(), arb_cell_id(), lifecycle).prop_map(|(cmd_id, cell_id, payload)| Command {
            cmd_id,
            cell_id,
            correlation_id: None,
            payload,
            observed_revision: None,
            target_epoch: None,
            parent_turn: None,
            allowed_responder_claim: None,
        });
    let arb_result = (
        arb_cmd_id(),
        arb_cell_id(),
        arb_correlation_id(),
        arb_terminal_kind(),
        arb_epoch(),
        arb_turn(),
        arb_allowed_responder(),
    )
        .prop_map(
            |(cmd_id, cell_id, correlation_id, outcome, epoch, turn, responder)| Command {
                cmd_id,
                cell_id,
                correlation_id: Some(correlation_id),
                payload: CommandPayload::PortResult { outcome },
                observed_revision: None,
                target_epoch: Some(epoch),
                parent_turn: Some(turn),
                allowed_responder_claim: Some(responder),
            },
        );
    prop_oneof![arb_lifecycle, arb_result]
}

pub fn arb_transition() -> impl Strategy<Value = Transition> {
    prop_oneof![
        arb_turn().prop_map(|turn| Transition::StartTurn { turn }),
        Just(Transition::TurnOutput),
        (arb_correlation_id(), arb_open_port_meta()).prop_map(|(correlation_id, meta)| {
            Transition::PortOpened {
                correlation_id,
                meta,
            }
        }),
        (arb_correlation_id(), arb_terminal_kind()).prop_map(|(correlation_id, kind)| {
            Transition::PortTerminal {
                correlation_id,
                kind,
            }
        }),
        Just(Transition::TurnCompleted),
        Just(Transition::Cancel),
        prop_oneof![
            Just(FailureReason::PortFailed),
            Just(FailureReason::PortTimedOut),
            Just(FailureReason::Internal),
        ]
        .prop_map(|reason| Transition::Fail { reason }),
    ]
}

pub fn arb_transitions() -> impl Strategy<Value = Vec<Transition>> {
    prop::collection::vec(arb_transition(), 0..24)
}

/// A structurally-valid public [`State`]. `AwaitingPorts` always carries a
/// non-empty open-set.
pub fn arb_state() -> impl Strategy<Value = State> {
    prop_oneof![
        Just(State::Idle),
        Just(State::Completed),
        Just(State::Cancelled),
        (arb_turn(), any::<bool>()).prop_map(|(turn, output_emitted)| State::Generating {
            turn,
            output_emitted,
        }),
        (arb_turn(), any::<bool>(), arb_open_map()).prop_map(|(turn, output_emitted, open)| {
            State::AwaitingPorts {
                turn,
                output_emitted,
                open,
            }
        }),
        prop_oneof![
            Just(FailureReason::PortFailed),
            Just(FailureReason::PortTimedOut),
            Just(FailureReason::Internal),
        ]
        .prop_map(|reason| State::Failed { reason }),
    ]
}

// ----- schema-validity self-check predicates --------------------------------

/// Structural invariants the rest of `core` assumes about a [`Command`].
#[must_use]
pub fn command_is_schema_valid(cmd: &Command) -> bool {
    if cmd.cmd_id.as_str().is_empty() || cmd.cell_id.as_str().is_empty() {
        return false;
    }
    match &cmd.payload {
        CommandPayload::PortResult { .. } => {
            cmd.correlation_id.is_some()
                && cmd.target_epoch.is_some()
                && cmd.parent_turn.is_some()
                && cmd.allowed_responder_claim.is_some()
        }
        CommandPayload::StartTurn | CommandPayload::SubmitOutput => {
            cmd.correlation_id.is_none()
                && cmd.target_epoch.is_none()
                && cmd.parent_turn.is_none()
                && cmd.allowed_responder_claim.is_none()
        }
    }
}

/// An `AwaitingPorts` open-set is never empty (an emptied set is `Generating`).
#[must_use]
pub fn state_is_structurally_valid(state: &State) -> bool {
    match state {
        State::AwaitingPorts { open, .. } => !open.is_empty(),
        _ => true,
    }
}

// ----- reference model ------------------------------------------------------

/// One abstract step against [`ModelState`] — the event-free stand-in for the
/// crate-private `Event` vocabulary. Each variant mirrors a legal `decide`/fold
/// edge so a log can drive the model without constructing any `Event`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Transition {
    StartTurn {
        turn: Turn,
    },
    TurnOutput,
    PortOpened {
        correlation_id: CorrelationId,
        meta: OpenPortMeta,
    },
    PortTerminal {
        correlation_id: CorrelationId,
        kind: TerminalKind,
    },
    TurnCompleted,
    Cancel,
    Fail {
        reason: FailureReason,
    },
}

/// The reference model state — the same six-variant shape as `core::state::State`,
/// using only deterministic `BTreeMap` for the open set.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ModelState {
    Idle,
    Generating {
        turn: Turn,
        output_emitted: bool,
    },
    AwaitingPorts {
        turn: Turn,
        output_emitted: bool,
        open: BTreeMap<CorrelationId, OpenPortMeta>,
    },
    Completed,
    Failed {
        reason: FailureReason,
    },
    Cancelled,
}

impl ModelState {
    #[must_use]
    pub fn initial() -> Self {
        ModelState::Idle
    }

    /// Apply one [`Transition`] — TOTAL: every pair returns a state, never
    /// panics. Illegal edges are no-ops (mirroring the total-fold discipline);
    /// rejecting an illegal edge is `decide`'s job, not the model's.
    #[must_use]
    pub fn apply(&self, transition: &Transition) -> Self {
        match (self, transition) {
            (ModelState::Idle | ModelState::Completed, Transition::StartTurn { turn }) => {
                ModelState::Generating {
                    turn: *turn,
                    output_emitted: false,
                }
            }
            (ModelState::Generating { turn, .. }, Transition::TurnOutput) => {
                ModelState::Generating {
                    turn: *turn,
                    output_emitted: true,
                }
            }
            (ModelState::AwaitingPorts { turn, open, .. }, Transition::TurnOutput) => {
                ModelState::AwaitingPorts {
                    turn: *turn,
                    output_emitted: true,
                    open: open.clone(),
                }
            }
            (
                ModelState::Generating {
                    turn,
                    output_emitted,
                },
                Transition::PortOpened {
                    correlation_id,
                    meta,
                },
            ) => {
                let mut open = BTreeMap::new();
                open.insert(correlation_id.clone(), meta.clone());
                ModelState::AwaitingPorts {
                    turn: *turn,
                    output_emitted: *output_emitted,
                    open,
                }
            }
            (
                ModelState::AwaitingPorts {
                    turn,
                    output_emitted,
                    open,
                },
                Transition::PortOpened {
                    correlation_id,
                    meta,
                },
            ) => {
                let mut open = open.clone();
                open.entry(correlation_id.clone())
                    .or_insert_with(|| meta.clone());
                ModelState::AwaitingPorts {
                    turn: *turn,
                    output_emitted: *output_emitted,
                    open,
                }
            }
            (
                ModelState::AwaitingPorts {
                    turn,
                    output_emitted,
                    open,
                },
                Transition::PortTerminal { correlation_id, .. },
            ) => {
                let mut open = open.clone();
                open.remove(correlation_id);
                if open.is_empty() {
                    ModelState::Generating {
                        turn: *turn,
                        output_emitted: *output_emitted,
                    }
                } else {
                    ModelState::AwaitingPorts {
                        turn: *turn,
                        output_emitted: *output_emitted,
                        open,
                    }
                }
            }
            (ModelState::Generating { .. }, Transition::TurnCompleted) => ModelState::Completed,
            (
                ModelState::Idle
                | ModelState::Generating { .. }
                | ModelState::AwaitingPorts { .. }
                | ModelState::Completed,
                Transition::Cancel,
            ) => ModelState::Cancelled,
            (
                ModelState::Generating { .. } | ModelState::AwaitingPorts { .. },
                Transition::Fail { reason },
            ) => ModelState::Failed { reason: *reason },
            _ => self.clone(),
        }
    }

    /// The open correlations in deterministic key order (empty unless awaiting).
    #[must_use]
    pub fn open_correlations(&self) -> Vec<CorrelationId> {
        match self {
            ModelState::AwaitingPorts { open, .. } => open.keys().cloned().collect(),
            _ => Vec::new(),
        }
    }
}

/// Project a public [`State`] into the reference [`ModelState`] (same shape).
#[must_use]
pub fn model_of(state: &State) -> ModelState {
    match state {
        State::Idle => ModelState::Idle,
        State::Generating {
            turn,
            output_emitted,
        } => ModelState::Generating {
            turn: *turn,
            output_emitted: *output_emitted,
        },
        State::AwaitingPorts {
            turn,
            output_emitted,
            open,
        } => ModelState::AwaitingPorts {
            turn: *turn,
            output_emitted: *output_emitted,
            open: open.clone(),
        },
        State::Completed => ModelState::Completed,
        State::Failed { reason } => ModelState::Failed { reason: *reason },
        State::Cancelled => ModelState::Cancelled,
    }
}

/// Whether the model would ACCEPT (commit) `cmd` against `state` — the shadow of
/// `decide`'s commit/reject classification, validated entirely from the public
/// `State`/`Command`. Suites cross-check this against the real `decide`.
#[must_use]
pub fn model_accepts(state: &State, cmd: &Command) -> bool {
    match &cmd.payload {
        CommandPayload::StartTurn => matches!(state, State::Idle | State::Completed),
        CommandPayload::SubmitOutput => matches!(
            state,
            State::Generating {
                output_emitted: false,
                ..
            } | State::AwaitingPorts {
                output_emitted: false,
                ..
            }
        ),
        CommandPayload::PortResult { .. } => {
            let Some(correlation_id) = &cmd.correlation_id else {
                return false;
            };
            let Some(meta) = (match state {
                State::AwaitingPorts { open, .. } => open.get(correlation_id),
                _ => None,
            }) else {
                return false;
            };
            cmd.allowed_responder_claim.as_ref() == Some(&meta.allowed_responder)
                && cmd.target_epoch == Some(meta.epoch)
                && cmd.parent_turn == Some(meta.parent_turn)
        }
    }
}

/// Whether the real `decide` committed (vs rejected/no-op) — the oracle the
/// model is cross-checked against.
#[must_use]
pub fn decide_commits(state: &State, cmd: &Command) -> bool {
    matches!(decide(state, cmd), Decision::Commit(_))
}

// ----- transition log + metamorphic helpers ---------------------------------

/// An ordered log of [`Transition`]s with replay/split helpers.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct TransitionLog(pub Vec<Transition>);

impl TransitionLog {
    #[must_use]
    pub fn new(transitions: Vec<Transition>) -> Self {
        Self(transitions)
    }

    #[must_use]
    pub fn as_slice(&self) -> &[Transition] {
        &self.0
    }

    #[must_use]
    pub fn replay_from(&self, start: ModelState) -> ModelState {
        replay_from(start, &self.0)
    }

    #[must_use]
    pub fn replay(&self) -> ModelState {
        replay(&self.0)
    }
}

/// Fold `transitions` onto `start`.
#[must_use]
pub fn replay_from(start: ModelState, transitions: &[Transition]) -> ModelState {
    transitions
        .iter()
        .fold(start, |state, transition| state.apply(transition))
}

/// Fold `transitions` from [`ModelState::initial`].
#[must_use]
pub fn replay(transitions: &[Transition]) -> ModelState {
    replay_from(ModelState::initial(), transitions)
}

/// Metamorphic relation: replaying a prefix then suffix equals replaying the
/// whole log, at EVERY split point. Returns the whole-replay result.
pub fn assert_prefix_suffix_replay_eq(transitions: &[Transition]) -> ModelState {
    let whole = replay(transitions);
    for split in 0..=transitions.len() {
        let (prefix, suffix) = transitions.split_at(split);
        let staged = replay_from(replay(prefix), suffix);
        assert_eq!(
            staged, whole,
            "prefix+suffix replay diverged at split {split}"
        );
    }
    whole
}

/// Metamorphic relation: replaying the same log twice yields identical state.
pub fn assert_deterministic_replay(transitions: &[Transition]) {
    assert_eq!(
        replay(transitions),
        replay(transitions),
        "repeated replay of an identical log diverged (nondeterminism)"
    );
}

/// Metamorphic relation: equal states expose the SAME ordered open-correlation
/// sequence (deterministic output ordering, invariant D).
pub fn assert_ordered_outputs_eq(a: &ModelState, b: &ModelState) {
    assert_eq!(
        a.open_correlations(),
        b.open_correlations(),
        "equal states exposed different open-correlation ordering"
    );
}
