//! Stub executor (echo/timer -> correlated result Command).
//!
//! The MVP's only executor. It is a *deterministic*, side-effect-free function
//! from an outbound [`Intent`] (plus the matching open-port metadata) to the
//! inbound result [`Command`] that closes the port. There is no IO, no
//! wall-clock waiting, and no async here: the timer "timeout" is modelled by
//! emitting a [`TerminalKind::TimedOut`] result directly, so behaviour is
//! identical across restart/replay (`port::TimeoutPolicy::Deadline` is the
//! injected, deterministic timer discipline, T5).
//!
//! ## The correlation contract (T22)
//!
//! A result `Command` produced here is shaped to pass `decide`'s
//! `PortResult` validation (T9) against the supplied [`OpenPortMeta`]:
//!
//! - `cmd_id` is derived from `intent.idempotency_key` via the single canonical
//!   helper [`cmd_id_from_idempotency_key`] — never hand-rolled — so an
//!   at-least-once redelivery of the same intent collapses to one inbox row
//!   (invariant I).
//! - `correlation_id` is copied from the intent: it names the port being closed.
//! - `allowed_responder_claim` is `Executor(self.executor_id)`, matching the
//!   port's `allowed_responder` (invariant C); a mismatched claim would be
//!   rejected as `UnauthorizedResponder`.
//! - `target_epoch` / `parent_turn` are copied from the port's `OpenPortMeta`,
//!   so the result is neither stale-epoch nor stale-turn.
//!
//! Lifecycle-only fields the executor has no opinion on are left inert:
//! `observed_revision` is `None` (the executor observes no projection).
//!
//! This module depends on nothing in `shell` — not dispatch, runner, or writer.
//! It only maps `core` values to `core` values.

use core::ids::{CellId, ExecutorId};
use core::message::{cmd_id_from_idempotency_key, Command, CommandPayload, Intent, IntentPayload};
use core::port::{AllowedResponder, OpenPortMeta, TerminalKind};

/// The deterministic MVP stub executor.
///
/// Identified by a single [`ExecutorId`], which it stamps onto every result it
/// produces as the `allowed_responder_claim`. It holds no mutable state: a given
/// `(intent, meta)` pair always maps to the same `Command`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StubExecutor {
    executor_id: ExecutorId,
}

impl StubExecutor {
    /// Construct a stub executor with the identity it claims when closing ports.
    #[must_use]
    pub fn new(executor_id: ExecutorId) -> Self {
        Self { executor_id }
    }

    /// The identity this executor claims as the port's responder.
    #[must_use]
    pub fn executor_id(&self) -> &ExecutorId {
        &self.executor_id
    }

    /// Execute one [`Intent`] against its open-port metadata, producing the
    /// result [`Command`] that closes the correlation.
    ///
    /// - [`IntentPayload::Echo`] → [`TerminalKind::Succeeded`].
    /// - [`IntentPayload::Timer`] → [`TerminalKind::TimedOut`] (the deterministic
    ///   timeout, with no wall-clock waiting).
    ///
    /// `cell_id` is the owning Cell the result targets (the Cell that opened the
    /// port). `meta` supplies the epoch/turn/responder the result must match so
    /// that `decide` (T9) accepts it.
    #[must_use]
    pub fn execute(&self, cell_id: &CellId, intent: &Intent, meta: &OpenPortMeta) -> Command {
        let outcome = match &intent.payload {
            IntentPayload::Echo { .. } => TerminalKind::Succeeded,
            IntentPayload::Timer => TerminalKind::TimedOut,
        };
        self.result_command(cell_id, intent, meta, outcome)
    }

    /// Assemble the correlated result command shared by both intent kinds: the
    /// only difference between echo and timer is the [`TerminalKind`].
    fn result_command(
        &self,
        cell_id: &CellId,
        intent: &Intent,
        meta: &OpenPortMeta,
        outcome: TerminalKind,
    ) -> Command {
        Command {
            // Derived from the originating intent's outbound key via the single
            // canonical helper (never hand-rolled), so redelivery is idempotent.
            cmd_id: cmd_id_from_idempotency_key(&intent.idempotency_key),
            // The owning Cell that opened the port.
            cell_id: cell_id.clone(),
            // Names the port being closed.
            correlation_id: Some(intent.correlation_id.clone()),
            payload: CommandPayload::PortResult { outcome },
            // The executor observes no projection.
            observed_revision: None,
            // Copied from the port so the result is neither stale-epoch nor
            // stale-turn (T9 validation 4/5).
            target_epoch: Some(meta.epoch),
            parent_turn: Some(meta.parent_turn),
            // Invariant C: claim to be exactly this executor.
            allowed_responder_claim: Some(AllowedResponder::Executor(self.executor_id.clone())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::ids::{CorrelationId, Epoch, IdempotencyKey, IntentId, LogicalPortId, Turn};
    use core::message::Destination;

    fn executor() -> StubExecutor {
        StubExecutor::new(ExecutorId::from_static("stub-exec"))
    }

    fn cell() -> CellId {
        CellId::from_static("cell-1")
    }

    /// The open-port metadata the result must line up with (epoch/turn/responder).
    fn meta() -> OpenPortMeta {
        OpenPortMeta {
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("stub-exec")),
            epoch: Epoch::new(0),
            parent_turn: Turn::new(7),
        }
    }

    fn echo_intent() -> Intent {
        Intent {
            intent_id: IntentId::from_static("i-echo"),
            destination: Destination::Executor(ExecutorId::from_static("stub-exec")),
            correlation_id: CorrelationId::from_static("corr-echo"),
            idempotency_key: IdempotencyKey::from_static("idem-echo"),
            payload: IntentPayload::Echo {
                message: "hello".to_owned(),
            },
        }
    }

    fn timer_intent() -> Intent {
        Intent {
            intent_id: IntentId::from_static("i-timer"),
            destination: Destination::Executor(ExecutorId::from_static("stub-exec")),
            correlation_id: CorrelationId::from_static("corr-timer"),
            idempotency_key: IdempotencyKey::from_static("idem-timer"),
            payload: IntentPayload::Timer,
        }
    }

    // ---- constructor / accessor ------------------------------------------

    #[test]
    fn executor_id_roundtrips() {
        assert_eq!(
            executor().executor_id(),
            &ExecutorId::from_static("stub-exec")
        );
    }

    // ---- echo -> Succeeded, fields asserted directly (no decide) ----------

    #[test]
    fn echo_produces_succeeded_port_result() {
        let cmd = executor().execute(&cell(), &echo_intent(), &meta());

        assert_eq!(
            cmd.payload,
            CommandPayload::PortResult {
                outcome: TerminalKind::Succeeded
            }
        );
    }

    #[test]
    fn echo_result_fields_match_contract() {
        let intent = echo_intent();
        let meta = meta();
        let cmd = executor().execute(&cell(), &intent, &meta);

        // cmd_id derives from the intent's idempotency key via the canonical helper.
        assert_eq!(
            cmd.cmd_id,
            cmd_id_from_idempotency_key(&intent.idempotency_key)
        );
        // owning cell targeted.
        assert_eq!(cmd.cell_id, cell());
        // correlation copied from the intent.
        assert_eq!(cmd.correlation_id, Some(intent.correlation_id.clone()));
        // epoch / turn copied from the open-port meta.
        assert_eq!(cmd.target_epoch, Some(meta.epoch));
        assert_eq!(cmd.parent_turn, Some(meta.parent_turn));
        // responder claim is exactly this executor.
        assert_eq!(
            cmd.allowed_responder_claim,
            Some(AllowedResponder::Executor(ExecutorId::from_static(
                "stub-exec"
            )))
        );
        // executor has no projection opinion.
        assert_eq!(cmd.observed_revision, None);
        // and the claim matches the port's permitted responder (invariant C).
        assert_eq!(
            cmd.allowed_responder_claim.as_ref(),
            Some(&meta.allowed_responder)
        );
    }

    // ---- timer -> TimedOut, deterministic, no clock -----------------------

    #[test]
    fn timer_produces_timed_out_port_result() {
        let cmd = executor().execute(&cell(), &timer_intent(), &meta());

        assert_eq!(
            cmd.payload,
            CommandPayload::PortResult {
                outcome: TerminalKind::TimedOut
            }
        );
    }

    #[test]
    fn timer_result_fields_match_contract() {
        let intent = timer_intent();
        let meta = meta();
        let cmd = executor().execute(&cell(), &intent, &meta);

        assert_eq!(
            cmd.cmd_id,
            cmd_id_from_idempotency_key(&intent.idempotency_key)
        );
        assert_eq!(cmd.correlation_id, Some(intent.correlation_id.clone()));
        assert_eq!(cmd.target_epoch, Some(meta.epoch));
        assert_eq!(cmd.parent_turn, Some(meta.parent_turn));
        assert_eq!(
            cmd.allowed_responder_claim,
            Some(AllowedResponder::Executor(ExecutorId::from_static(
                "stub-exec"
            )))
        );
    }

    #[test]
    fn timer_is_deterministic_across_runs() {
        // No wall-clock waiting: identical inputs -> byte-identical result,
        // every time. Run it repeatedly to make the determinism explicit.
        let exec = executor();
        let intent = timer_intent();
        let meta = meta();

        let first = exec.execute(&cell(), &intent, &meta);
        for _ in 0..1000 {
            assert_eq!(exec.execute(&cell(), &intent, &meta), first);
        }
    }

    #[test]
    fn echo_is_deterministic_across_runs() {
        let exec = executor();
        let intent = echo_intent();
        let meta = meta();

        let first = exec.execute(&cell(), &intent, &meta);
        for _ in 0..1000 {
            assert_eq!(exec.execute(&cell(), &intent, &meta), first);
        }
    }

    // ---- distinct intents -> distinct cmd_ids (injective key mapping) -----

    #[test]
    fn distinct_intents_yield_distinct_cmd_ids() {
        let exec = executor();
        let echo = exec.execute(&cell(), &echo_intent(), &meta());
        let timer = exec.execute(&cell(), &timer_intent(), &meta());
        assert_ne!(echo.cmd_id, timer.cmd_id);
    }
}
