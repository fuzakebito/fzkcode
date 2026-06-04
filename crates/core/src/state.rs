//! Cell `State` machine — the algebraic state a Cell folds to from its event log
//! (`State = fold(events)`, CONCEPT.md:53–55). This module defines ONLY the
//! state vocabulary: the [`State`] sum type, its [`State::initial`] seed, and the
//! `Failed` failure classification ([`FailureReason`]). The reducers that drive
//! it (`evolve`, T8) and the policy that reads it (`decide`, T9) live elsewhere
//! and are intentionally NOT implemented here.
//!
//! ## Why a sum type (CONCEPT.md:67–78)
//!
//! A Cell is always in exactly one of six states. Two structural invariants are
//! baked into the *shape* of [`State`], not enforced by runtime checks:
//!
//! - **Max one in-flight turn**: only one active-turn variant exists at a time
//!   ([`State::Generating`] xor [`State::AwaitingPorts`]); the type cannot hold
//!   two turns simultaneously.
//! - **Max one assistant final output per parent turn** (CONCEPT.md:75,
//!   review item L): the per-turn [`output_emitted`](State::Generating) flag
//!   makes "this turn already produced its final output" part of the folded
//!   state, so a second `TurnOutput` is rejectable by `decide` (T9) from `State`
//!   alone — see [`crate::decision::RejectReason::DuplicateTurnOutput`].
//!
//! ## Authoritative open-port set lives in the State (fixes Momus #1)
//!
//! [`State::AwaitingPorts`] stores `BTreeMap<CorrelationId, OpenPortMeta>` — the
//! FULL open-port metadata ([`OpenPortMeta`]: `logical_port_id`,
//! `allowed_responder`, `epoch`, `parent_turn`), not bare correlation ids. This
//! is what lets `decide(&State, &Command)` (T9) validate an incoming result
//! Command's `allowed_responder`/`epoch`/`parent_turn` directly from `State`,
//! faithful to CONCEPT's `decide(state, command)` signature (no separate
//! projection input). `evolve` (T8) mirrors [`crate::port::PortTracker::open_ports`]
//! into this map. Only `BTreeMap` is used → deterministic iteration (invariant D).
//!
//! ## Legal transition table (the conceptual contract for T8/T9)
//!
//! `evolve(state, event)` (T8) realizes the table below; `decide` (T9) rejects an
//! event/command that would require an absent edge. Events are named by their
//! `EventKind` (T3). "—" means the event is illegal/ignored in that state (T9
//! emits the matching [`crate::decision::RejectReason`]; T8 treats a replayed
//! illegal edge per its checked/total discipline).
//!
//! | From \ Event        | TurnStarted             | TurnOutput                              | PortOpened                                   | Port{Succeeded,Failed,TimedOut,Cancelled} / TimerFired | TurnCompleted        | (cancel)   |
//! |---------------------|-------------------------|-----------------------------------------|----------------------------------------------|--------------------------------------------------------|----------------------|------------|
//! | `Idle`              | → `Generating{turn, output_emitted:false}` | —                          | —                                            | —                                                      | —                    | → `Cancelled` |
//! | `Generating`        | —                       | first → set `output_emitted:true` (stay `Generating`); 2nd → reject `DuplicateTurnOutput` | → `AwaitingPorts{…, open:{cid→meta}}` | —                                       | → `Completed`        | → `Cancelled` |
//! | `AwaitingPorts`     | —                       | first → set `output_emitted:true` (stay `AwaitingPorts`); 2nd → reject `DuplicateTurnOutput` | add `cid→meta` to `open` | close `cid` in `open`; when `open` empties → `Generating{turn, output_emitted}` | (only once `open` empty) → `Completed` | → `Cancelled` |
//! | `Completed`         | (next turn) → `Generating{turn, output_emitted:false}` | —                       | —                                            | —                                                      | —                    | → `Cancelled` |
//! | `Failed`            | —                       | —                                       | —                                            | —                                                      | —                    | —          |
//! | `Cancelled`         | —                       | —                                       | —                                            | —                                                      | —                    | —          |
//!
//! Notes baked into the table:
//! - **`TurnOutput`** never changes the state *variant*; it only flips
//!   `output_emitted` `false → true` on the active turn (it may arrive while
//!   `Generating` or while `AwaitingPorts`). The flag travels with the turn
//!   across the `Generating ↔ AwaitingPorts` boundary. A second `TurnOutput` for
//!   the same turn is the `DuplicateTurnOutput` reject (T9).
//! - **Terminal port events** (`PortSucceeded`/`PortFailed`/`PortTimedOut`/
//!   `PortCancelled`) close one correlation in `open`. `TimerFired` is NOT a port
//!   terminal (T5/T3): it satisfies a `Deadline` await predicate and `decide`
//!   (T9) translates it into a `PortTimedOut` for the bounded port. When `open`
//!   becomes empty the Cell falls back to `Generating` for the same turn.
//! - **`Failed`** and **`Cancelled`** are terminal sinks: no event leaves them.

use std::collections::BTreeMap;

use crate::ids::{CorrelationId, Turn};
use crate::port::OpenPortMeta;

/// Why a Cell entered the terminal [`State::Failed`] sink.
///
/// A small, closed, deterministic classification — NOT a free-form message and
/// NOT a JSON blob (keeps `core` pure and the fold byte-stable). It records the
/// *class* of unrecoverable condition that ended the Cell; richer audit detail,
/// if ever needed, belongs in the persisted event, not in the folded `State`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum FailureReason {
    /// A port closed with a `PortFailed` terminal that ends the Cell.
    PortFailed,
    /// A bounded port timed out (its `Deadline` fired) and the Cell cannot
    /// proceed.
    PortTimedOut,
    /// The Cell reached a structurally impossible condition during fold/replay.
    Internal,
}

/// The algebraic state a Cell folds to (`State = fold(events)`).
///
/// Exactly six variants (CONCEPT.md:67–78). Handoff/compaction is deferred and
/// omitted entirely from the MVP — no extra variant for it exists. See the
/// module docs for the full legal transition table.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum State {
    /// No turn in flight. The seed state ([`State::initial`]) and the resting
    /// state between turns.
    Idle,

    /// A turn is generating: the assistant is producing its response and may
    /// dispatch Intents (which open ports, moving to [`State::AwaitingPorts`]).
    Generating {
        /// The single in-flight turn.
        turn: Turn,
        /// Whether this turn has already emitted its one final assistant output
        /// (invariant L). `TurnStarted` seeds it `false`; the first `TurnOutput`
        /// flips it `true`; a second `TurnOutput` is a `DuplicateTurnOutput`
        /// reject. The flag travels with the turn into `AwaitingPorts`.
        output_emitted: bool,
    },

    /// The turn is blocked awaiting one or more open ports (correlations). The
    /// authoritative open-port set, keyed by correlation, carries the full
    /// [`OpenPortMeta`] `decide` (T9) validates incoming results against.
    AwaitingPorts {
        /// The single in-flight turn (same turn as the `Generating` it came
        /// from).
        turn: Turn,
        /// The per-turn final-output flag (see [`State::Generating`]); preserved
        /// across the `Generating ↔ AwaitingPorts` boundary.
        output_emitted: bool,
        /// The open correlations and their metadata. Empty is impossible here
        /// (an emptied set falls back to `Generating`). `BTreeMap` only →
        /// deterministic order (invariant D).
        open: BTreeMap<CorrelationId, OpenPortMeta>,
    },

    /// The turn completed normally (`TurnCompleted`). A fresh `TurnStarted` may
    /// begin the next turn from here.
    Completed,

    /// Terminal failure sink — no event leaves this state.
    Failed {
        /// The class of failure that ended the Cell.
        reason: FailureReason,
    },

    /// Terminal cancellation sink — no event leaves this state.
    Cancelled,
}

impl State {
    /// The seed state every Cell folds from: [`State::Idle`].
    ///
    /// `fold([]) == State::initial()`. `evolve` (T8) starts here and applies the
    /// log in order.
    #[must_use]
    pub fn initial() -> Self {
        State::Idle
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{Epoch, ExecutorId, LogicalPortId};
    use crate::port::{AllowedResponder, OpenPortMeta};

    fn cid(s: &str) -> CorrelationId {
        CorrelationId::new(s.to_owned())
    }

    fn meta(turn: u64) -> OpenPortMeta {
        OpenPortMeta {
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec")),
            epoch: Epoch::new(0),
            parent_turn: Turn::new(turn),
        }
    }

    // ---- initial() is Idle ------------------------------------------------

    #[test]
    fn initial_is_idle() {
        assert_eq!(State::initial(), State::Idle);
    }

    // ---- output_emitted is part of the active-turn variants ---------------

    #[test]
    fn generating_carries_output_emitted_flag() {
        let before = State::Generating {
            turn: Turn::new(1),
            output_emitted: false,
        };
        let after = State::Generating {
            turn: Turn::new(1),
            output_emitted: true,
        };
        // The two differ ONLY in the flag — proving it is folded state.
        assert_ne!(before, after);
        match after {
            State::Generating { output_emitted, .. } => assert!(output_emitted),
            other => panic!("expected Generating, got {other:?}"),
        }
    }

    #[test]
    fn awaiting_ports_carries_output_emitted_flag() {
        let mut open = BTreeMap::new();
        open.insert(cid("c1"), meta(7));
        let state = State::AwaitingPorts {
            turn: Turn::new(7),
            output_emitted: true,
            open,
        };
        match state {
            State::AwaitingPorts { output_emitted, .. } => assert!(output_emitted),
            other => panic!("expected AwaitingPorts, got {other:?}"),
        }
    }

    // ---- open is a BTreeMap<CorrelationId, OpenPortMeta> carrying metadata --

    #[test]
    fn awaiting_ports_open_stores_full_metadata() {
        let mut open = BTreeMap::new();
        open.insert(cid("c1"), meta(7));
        open.insert(cid("c2"), meta(7));
        let state = State::AwaitingPorts {
            turn: Turn::new(7),
            output_emitted: false,
            open,
        };
        match &state {
            State::AwaitingPorts { open, .. } => {
                assert_eq!(open.len(), 2);
                // value is full OpenPortMeta, not a bare id
                let got = open.get(&cid("c1")).expect("c1 present");
                assert_eq!(got.parent_turn, Turn::new(7));
                assert_eq!(
                    got.allowed_responder,
                    AllowedResponder::Executor(ExecutorId::from_static("exec"))
                );
                assert_eq!(got.epoch, Epoch::new(0));
                assert_eq!(got.logical_port_id, LogicalPortId::from_static("lp"));
            }
            other => panic!("expected AwaitingPorts, got {other:?}"),
        }
    }

    #[test]
    fn awaiting_ports_open_is_deterministically_ordered() {
        let mut open = BTreeMap::new();
        open.insert(cid("c3"), meta(1));
        open.insert(cid("c1"), meta(1));
        open.insert(cid("c2"), meta(1));
        // BTreeMap iterates in key order regardless of insertion order.
        let keys: Vec<_> = open.keys().cloned().collect();
        assert_eq!(keys, vec![cid("c1"), cid("c2"), cid("c3")]);
    }

    // ---- the flag travels with the turn across the boundary ---------------

    #[test]
    fn output_flag_survives_generating_to_awaiting_transition_shape() {
        // Simulate evolve's conceptual move: Generating{true} opens a port and
        // becomes AwaitingPorts{true}. The flag is preserved by construction.
        let gen = State::Generating {
            turn: Turn::new(9),
            output_emitted: true,
        };
        let (turn, output_emitted) = match gen {
            State::Generating {
                turn,
                output_emitted,
            } => (turn, output_emitted),
            other => panic!("expected Generating, got {other:?}"),
        };
        let mut open = BTreeMap::new();
        open.insert(cid("c1"), meta(turn.get()));
        let awaiting = State::AwaitingPorts {
            turn,
            output_emitted,
            open,
        };
        match awaiting {
            State::AwaitingPorts {
                output_emitted,
                turn,
                ..
            } => {
                assert!(output_emitted);
                assert_eq!(turn, Turn::new(9));
            }
            other => panic!("expected AwaitingPorts, got {other:?}"),
        }
    }

    // ---- terminal sinks + failure classification --------------------------

    #[test]
    fn failed_carries_a_closed_reason() {
        assert_ne!(
            State::Failed {
                reason: FailureReason::PortFailed
            },
            State::Failed {
                reason: FailureReason::PortTimedOut
            }
        );
        assert_eq!(
            State::Failed {
                reason: FailureReason::Internal
            },
            State::Failed {
                reason: FailureReason::Internal
            }
        );
    }

    #[test]
    fn terminal_sinks_are_distinct() {
        assert_ne!(State::Cancelled, State::Completed);
        assert_ne!(
            State::Cancelled,
            State::Failed {
                reason: FailureReason::Internal
            }
        );
        assert_ne!(State::Idle, State::Completed);
    }
}
