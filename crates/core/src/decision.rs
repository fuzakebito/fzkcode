//! The outcome of `decide(&State, &Command)` (T9): a [`Decision`].
//!
//! `decide` is the pure policy that turns a `Command` against the current
//! [`crate::state::State`] into exactly one of three outcomes:
//!
//! - [`Decision::Commit`] — the command is legal; it produces a
//!   [`DecidedBatch`] of fresh events to append (invariant W: the ONLY way fresh
//!   events enter the log). An empty batch is structurally possible but a true
//!   no-op is expressed as [`Decision::NoOp`].
//! - [`Decision::Reject`] — the command is illegal for the current state; it
//!   carries a [`RejectReason`] *code* (no events appended).
//! - [`Decision::NoOp`] — the command is a recognized idempotent replay or has
//!   no effect; nothing is appended and nothing is rejected.
//!
//! This is the in-memory `decide` outcome. It is DISTINCT from the persisted
//! audit enum [`crate::event::RejectedReason`]: `event` sits *below* `decision`
//! in the dependency graph (`Decision::Commit` wraps [`DecidedBatch`], which is
//! defined in `event`), so the two reject taxonomies must not be merged and
//! `event` must never depend on `decision` (that would be a cycle). See
//! `event::RejectedReason`'s own docs for the mirror of this note.

use crate::event::DecidedBatch;

/// The three-way outcome of `decide(&State, &Command)` (the "4-classification"
/// of CONCEPT.md:220–228, with the persisted `RejectedEvent` audit record being
/// the separate [`crate::event::RejectedReason`]).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Decision {
    /// The command is legal: append this batch of freshly-decided events. This
    /// wraps a [`DecidedBatch`] — NEVER a raw `Vec<Event>` — so the unforgeable
    /// append-unit (invariant W) is the only thing that can reach `store::append`.
    Commit(DecidedBatch),
    /// The command is illegal for the current state; append nothing. The reason
    /// is a classification code (see [`RejectReason`]).
    Reject(RejectReason),
    /// The command has no effect (e.g. a recognized idempotent replay); append
    /// nothing, reject nothing.
    NoOp,
}

/// Why `decide` rejected a command — a classification CODE, not a message.
///
/// Exactly the plan taxonomy. Most variants are conditions `decide` can detect
/// from `(&State, &Command)` alone; [`RejectReason::DuplicateConflict`] is the
/// deliberate exception (see its own docs).
///
/// This enum is intentionally separate from [`crate::event::RejectedReason`]
/// (the persisted audit record). They overlap in spirit but live on opposite
/// sides of the `event → decision` dependency edge and must not be unified.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum RejectReason {
    /// The command is not a legal edge out of the current state (no transition
    /// in the table in [`crate::state`]).
    IllegalTransition,
    /// A same-`cmd_id`/different-payload conflict.
    ///
    /// **Emitted by the writer (T20) when the inbox (T18) detects the conflict —
    /// NOT by `decide`.** `decide(&State, &Command)` only sees the current
    /// `Command` and the folded `State`; it has NO access to prior commands'
    /// payload history, so it cannot and must not attempt duplicate-conflict
    /// detection. The variant lives here only so the writer can name the reject
    /// code with the same taxonomy. (Contrast [`Self::DuplicateTurnOutput`],
    /// which `decide` CAN detect from `State.output_emitted`.)
    DuplicateConflict,
    /// The command's claimed responder is not the `allowed_responder` recorded
    /// in the open port's [`crate::port::OpenPortMeta`] (invariant C).
    UnauthorizedResponder,
    /// The command references an epoch older than the open port's (stale-epoch
    /// rejection).
    StaleEpoch,
    /// The command references a turn that is not the open port's `parent_turn`
    /// (stale-turn rejection).
    StaleTurn,
    /// A terminal arrived for a correlation that is already closed
    /// (terminal-once, invariant C).
    TerminalAlreadyClosed,
    /// A second `TurnOutput` for a turn that already emitted its one final
    /// output. `decide` detects this from `State.output_emitted` alone
    /// (invariant L, CONCEPT.md:75).
    DuplicateTurnOutput,
    /// The command payload was structurally malformed.
    MalformedPayload,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::test_support::{batch, turn_started};
    use crate::ids::Turn;

    // ---- Decision::Commit wraps a DecidedBatch (not a Vec<Event>) ----------

    #[test]
    fn commit_wraps_decided_batch() {
        let b = batch(vec![turn_started(Turn::new(1))]);
        let decision = Decision::Commit(b.clone());
        match &decision {
            Decision::Commit(inner) => {
                assert_eq!(inner.len(), 1);
                assert_eq!(inner, &b);
            }
            other => panic!("expected Commit, got {other:?}"),
        }
    }

    #[test]
    fn commit_can_carry_an_empty_batch() {
        let decision = Decision::Commit(batch(Vec::new()));
        match decision {
            Decision::Commit(inner) => assert!(inner.is_empty()),
            other => panic!("expected Commit, got {other:?}"),
        }
    }

    // ---- NoOp and Reject are distinct outcomes -----------------------------

    #[test]
    fn noop_and_reject_are_distinct() {
        assert_ne!(
            Decision::NoOp,
            Decision::Reject(RejectReason::IllegalTransition)
        );
        assert_eq!(Decision::NoOp, Decision::NoOp);
    }

    // ---- the full reject taxonomy is present and the codes are distinct -----

    #[test]
    fn reject_reason_taxonomy_is_complete_and_distinct() {
        let all = [
            RejectReason::IllegalTransition,
            RejectReason::DuplicateConflict,
            RejectReason::UnauthorizedResponder,
            RejectReason::StaleEpoch,
            RejectReason::StaleTurn,
            RejectReason::TerminalAlreadyClosed,
            RejectReason::DuplicateTurnOutput,
            RejectReason::MalformedPayload,
        ];
        // every code is distinct from every other
        for (i, a) in all.iter().enumerate() {
            for (j, b) in all.iter().enumerate() {
                if i == j {
                    assert_eq!(a, b);
                } else {
                    assert_ne!(a, b);
                }
            }
        }
    }

    #[test]
    fn duplicate_turn_output_is_a_reject_reason() {
        // The variant decide CAN emit from State.output_emitted (invariant L).
        let decision = Decision::Reject(RejectReason::DuplicateTurnOutput);
        assert_eq!(
            decision,
            Decision::Reject(RejectReason::DuplicateTurnOutput)
        );
    }

    #[test]
    fn duplicate_conflict_code_exists_for_writer_use() {
        // Present in the taxonomy though decide never emits it (inbox+writer do).
        let decision = Decision::Reject(RejectReason::DuplicateConflict);
        assert_ne!(decision, Decision::Reject(RejectReason::IllegalTransition));
    }
}
