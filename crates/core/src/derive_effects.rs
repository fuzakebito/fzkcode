//! `derive_effects(&CellId, &[(Seq, Event)]) -> Vec<Intent>` — the committed-only
//! outbound projection.
//!
//! ## Committed rows in, ordered intents out (no dual-write)
//!
//! The input is **seq-assigned committed event rows only**: the writer (T20) calls
//! this AFTER `store::append` (T17) has assigned each event its `seq`, so the
//! `event_seq` baked into every derived id is the real, persisted log position.
//! `derive_effects` deliberately accepts `&[(Seq, Event)]` and NOT a
//! [`crate::event::DecidedBatch`] — effects are a *projection/cache* of the
//! committed log (`CONCEPT.md:88`), never a second write path. Re-driving the same
//! rows (e.g. on recovery) reproduces byte-identical intents, so there is nothing to
//! reconcile.
//!
//! ## What projects to an Intent (MVP)
//!
//! Only a [`crate::event::Event`] that is a `PortOpened` whose `allowed_responder`
//! is an [`AllowedResponder::Executor`] yields an outbound [`Intent`] — exactly one.
//! `Cell`-responder ports, all four terminal events, `TimerFired`, the lifecycle
//! events, and `RejectedEvent` yield nothing. Output order follows input row order,
//! and within one event the per-effect order is its `effect_index`.
//!
//! ## Deterministic id derivation (fixed formula — review item R3-3)
//!
//! `core` never invents ids (no random, no uuid). Each outbound id is derived from
//! the committed row via a FIXED, length-prefixed, version-tagged formula:
//!
//! ```text
//! intent_id       = H("fzk:intent" ‖ cell_id ‖ event_seq ‖ effect_index ‖ VERSION)
//! idempotency_key = H("fzk:idem"   ‖ cell_id ‖ event_seq ‖ effect_index
//!                                  ‖ destination ‖ correlation_id ‖ VERSION)
//! ```
//!
//! where `VERSION` is [`DERIVE_EFFECTS_VERSION`] and `effect_index` is the 0-based
//! position of the intent among the intents derived from THE SAME event (so an event
//! that one day yields several intents never collides). `H` is FNV-1a/64 over
//! canonical length-prefixed bytes — the same fixed, std-version-independent
//! discipline as T3's command digest (`std`'s `DefaultHasher` is NOT stable across
//! releases, and these ids are persisted/replayed). Including `VERSION` makes any
//! future change to the derivation explicit and versioned.
//!
//! ## Cross-boundary link (invariant I)
//!
//! A result `Command.cmd_id` is later derived from the originating
//! `Intent.idempotency_key` (`message::cmd_id_from_idempotency_key`, T22), so this
//! formula is what ultimately collapses an at-least-once executor redelivery to ONE
//! inbox row.

use crate::event::{put_str, put_u32, put_u64, put_u8, Event};
use crate::ids::{CellId, CorrelationId, IdempotencyKey, IntentId, Seq};
use crate::message::{Destination, Intent, IntentPayload};
use crate::port::{AllowedResponder, ResponseSchema};

/// The version tag baked into every derived `intent_id` / `idempotency_key`.
///
/// Bumping it is the explicit, versioned signal that the derivation formula has
/// changed; it deliberately changes every derived id (review item R3-3).
pub const DERIVE_EFFECTS_VERSION: u32 = 1;

// --- domain-separation tags (fixed, never reordered) -----------------------
const DOMAIN_INTENT_ID: &str = "fzk:intent";
const DOMAIN_IDEMPOTENCY_KEY: &str = "fzk:idem";

// --- canonical Destination tags (fixed, never reordered) -------------------
const DEST_EXECUTOR: u8 = 1;
const DEST_CELL: u8 = 2;

// FNV-1a/64: the same fixed, dependency-free algorithm `message::command_digest`
// uses. An independent copy keeps the two modules decoupled; both rely on FNV being
// version-stable (unlike `std`'s `DefaultHasher`) because these values are persisted
// and compared across potentially-upgraded binaries.
const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Canonically encode a [`Destination`]: a one-byte variant tag then the wrapped id.
/// Only `Executor` is produced in the MVP, but `Cell` is encoded too so the formula
/// stays canonical and total.
fn put_destination(buf: &mut Vec<u8>, destination: &Destination) {
    match destination {
        Destination::Executor(executor_id) => {
            put_u8(buf, DEST_EXECUTOR);
            put_str(buf, executor_id.as_str());
        }
        Destination::Cell(cell_id) => {
            put_u8(buf, DEST_CELL);
            put_str(buf, cell_id.as_str());
        }
    }
}

/// Derive the deterministic `intent_id` for the `effect_index`-th effect of the
/// committed event at `event_seq` (see the module-level formula). Pure and
/// dependency-free: the same inputs always yield the same id.
#[must_use]
pub fn derive_intent_id(cell_id: &CellId, event_seq: Seq, effect_index: u32) -> IntentId {
    let mut buf = Vec::new();
    put_str(&mut buf, DOMAIN_INTENT_ID);
    put_str(&mut buf, cell_id.as_str());
    put_u64(&mut buf, event_seq.get());
    put_u32(&mut buf, effect_index);
    put_u32(&mut buf, DERIVE_EFFECTS_VERSION);
    IntentId::new(format!("intent-{:016x}", fnv1a64(&buf)))
}

/// Derive the deterministic `idempotency_key` for the `effect_index`-th effect of
/// the committed event at `event_seq` (see the module-level formula). The
/// `destination` and `correlation_id` are folded in so two distinct routings never
/// share an outbound idempotency key. Pure and dependency-free.
#[must_use]
pub fn derive_idempotency_key(
    cell_id: &CellId,
    event_seq: Seq,
    effect_index: u32,
    destination: &Destination,
    correlation_id: &CorrelationId,
) -> IdempotencyKey {
    let mut buf = Vec::new();
    put_str(&mut buf, DOMAIN_IDEMPOTENCY_KEY);
    put_str(&mut buf, cell_id.as_str());
    put_u64(&mut buf, event_seq.get());
    put_u32(&mut buf, effect_index);
    put_destination(&mut buf, destination);
    put_str(&mut buf, correlation_id.as_str());
    put_u32(&mut buf, DERIVE_EFFECTS_VERSION);
    IdempotencyKey::new(format!("idem-{:016x}", fnv1a64(&buf)))
}

/// One outbound effect distilled from a committed event, BEFORE its deterministic
/// ids are stamped on. Keeping the blueprint separate from id assignment is what
/// makes `effect_index` explicit (it is the enumeration position in
/// [`derive_effects`]), even though the MVP derives at most one effect per event.
struct EffectSpec {
    destination: Destination,
    correlation_id: CorrelationId,
    payload: IntentPayload,
}

/// Pick the outbound payload for an executor port from its response schema. The echo
/// message is derived deterministically from the correlation id (never random data).
fn payload_for_schema(schema: ResponseSchema, correlation_id: &CorrelationId) -> IntentPayload {
    match schema {
        ResponseSchema::Echo => IntentPayload::Echo {
            message: format!("echo:{}", correlation_id.as_str()),
        },
        ResponseSchema::Timer => IntentPayload::Timer,
    }
}

/// The outbound effects a single committed event projects to, in deterministic
/// per-event order. In the MVP only a `PortOpened` whose `allowed_responder` is an
/// `Executor` yields an effect (exactly one); every other event yields none.
fn effect_specs_for_event(event: &Event) -> Vec<EffectSpec> {
    let mut specs = Vec::new();
    if let Some(opened) = event.port_opened() {
        if let AllowedResponder::Executor(executor_id) = &opened.allowed_responder {
            specs.push(EffectSpec {
                destination: Destination::Executor(executor_id.clone()),
                correlation_id: opened.correlation_id.clone(),
                payload: payload_for_schema(opened.response_schema, &opened.correlation_id),
            });
        }
    }
    specs
}

/// Project seq-assigned committed event rows to outbound [`Intent`]s.
///
/// Deterministic and order-stable: output follows input row order, and within one
/// event the effects follow their `effect_index`. Every id is derived from the
/// committed row via the fixed formula (see the module docs), so re-driving the same
/// rows reproduces byte-identical intents. Does no IO and mutates nothing.
#[must_use]
pub fn derive_effects(cell_id: &CellId, committed: &[(Seq, Event)]) -> Vec<Intent> {
    let mut intents = Vec::new();
    for (event_seq, event) in committed {
        for (effect_index, spec) in effect_specs_for_event(event).into_iter().enumerate() {
            let effect_index = effect_index as u32;
            let intent_id = derive_intent_id(cell_id, *event_seq, effect_index);
            let idempotency_key = derive_idempotency_key(
                cell_id,
                *event_seq,
                effect_index,
                &spec.destination,
                &spec.correlation_id,
            );
            intents.push(Intent {
                intent_id,
                destination: spec.destination,
                correlation_id: spec.correlation_id,
                idempotency_key,
                payload: spec.payload,
            });
        }
    }
    intents
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::test_support::{
        port_cancelled, port_failed, port_opened, port_succeeded, port_timed_out, rejected,
        timer_fired, turn_completed, turn_output, turn_started,
    };
    use crate::event::{decode_event, encode_event, RejectedReason};
    use crate::ids::{Epoch, ExecutorId, LogicalPortId, Turn};
    use crate::port::{PortOpened, TimeoutPolicy};

    fn cell() -> CellId {
        CellId::from_static("cell-1")
    }

    /// A `PortOpened` whose permitted responder is an executor.
    fn exec_opened(corr: &str, schema: ResponseSchema) -> PortOpened {
        PortOpened {
            correlation_id: CorrelationId::new(corr.to_owned()),
            logical_port_id: LogicalPortId::from_static("lp"),
            allowed_responder: AllowedResponder::Executor(ExecutorId::from_static("exec-1")),
            response_schema: schema,
            timeout_policy: TimeoutPolicy::None,
            parent_turn: Turn::new(1),
            epoch: Epoch::ZERO,
            idempotency_key: IdempotencyKey::from_static("port-idem"),
        }
    }

    /// A `PortOpened` whose permitted responder is another Cell — yields no Intent.
    fn cell_opened(corr: &str) -> PortOpened {
        PortOpened {
            allowed_responder: AllowedResponder::Cell(CellId::from_static("other-cell")),
            ..exec_opened(corr, ResponseSchema::Echo)
        }
    }

    // ---- determinism: same rows -> byte-identical intents -----------------

    #[test]
    fn determinism_same_rows_are_byte_identical() {
        let rows = [
            (
                Seq::new(1),
                port_opened(exec_opened("c1", ResponseSchema::Echo)),
            ),
            (
                Seq::new(2),
                port_opened(exec_opened("c2", ResponseSchema::Timer)),
            ),
        ];
        let a = derive_effects(&cell(), &rows);
        let b = derive_effects(&cell(), &rows);
        assert_eq!(a, b);
        assert_eq!(a.len(), 2);
    }

    // ---- selectivity: only an executor PortOpened yields an Intent --------

    #[test]
    fn selectivity_only_executor_portopened_yields_intent() {
        let rows = [
            (Seq::new(1), turn_started(Turn::new(1))),
            (Seq::new(2), turn_output(Turn::new(1))),
            (Seq::new(3), turn_completed(Turn::new(1))),
            (Seq::new(4), port_succeeded(CorrelationId::from_static("x"))),
            (Seq::new(5), port_failed(CorrelationId::from_static("y"))),
            (Seq::new(6), port_timed_out(CorrelationId::from_static("z"))),
            (Seq::new(7), port_cancelled(CorrelationId::from_static("w"))),
            (Seq::new(8), timer_fired(CorrelationId::from_static("t"))),
            (Seq::new(9), rejected(RejectedReason::Stale)),
            (Seq::new(10), port_opened(cell_opened("cellport"))),
            (
                Seq::new(11),
                port_opened(exec_opened("execport", ResponseSchema::Echo)),
            ),
        ];
        let intents = derive_effects(&cell(), &rows);
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].correlation_id,
            CorrelationId::from_static("execport")
        );
        assert_eq!(
            intents[0].destination,
            Destination::Executor(ExecutorId::from_static("exec-1"))
        );
    }

    // ---- no Intent for a Cell-responder port ------------------------------

    #[test]
    fn no_intent_for_cell_responder_port() {
        let rows = [(Seq::new(1), port_opened(cell_opened("c1")))];
        assert!(derive_effects(&cell(), &rows).is_empty());
    }

    // ---- non-port events yield zero intents -------------------------------

    #[test]
    fn non_port_events_yield_zero_intents() {
        let rows = [
            (Seq::new(1), turn_started(Turn::new(1))),
            (Seq::new(2), turn_output(Turn::new(1))),
            (Seq::new(3), turn_completed(Turn::new(1))),
            (Seq::new(4), port_succeeded(CorrelationId::from_static("x"))),
            (Seq::new(5), timer_fired(CorrelationId::from_static("t"))),
            (Seq::new(6), rejected(RejectedReason::Malformed)),
        ];
        assert!(derive_effects(&cell(), &rows).is_empty());
    }

    // ---- id formula: derived intent matches the public helpers ------------

    #[test]
    fn id_formula_matches_public_helpers() {
        let rows = [(
            Seq::new(5),
            port_opened(exec_opened("c1", ResponseSchema::Echo)),
        )];
        let intents = derive_effects(&cell(), &rows);
        let intent = &intents[0];
        assert_eq!(intent.intent_id, derive_intent_id(&cell(), Seq::new(5), 0));
        assert_eq!(
            intent.idempotency_key,
            derive_idempotency_key(
                &cell(),
                Seq::new(5),
                0,
                &intent.destination,
                &intent.correlation_id,
            )
        );
    }

    // ---- seq sensitivity: a different seq changes both ids ----------------

    #[test]
    fn changing_seq_changes_ids() {
        let at5 = derive_effects(
            &cell(),
            &[(
                Seq::new(5),
                port_opened(exec_opened("c1", ResponseSchema::Echo)),
            )],
        );
        let at6 = derive_effects(
            &cell(),
            &[(
                Seq::new(6),
                port_opened(exec_opened("c1", ResponseSchema::Echo)),
            )],
        );
        assert_ne!(at5[0].intent_id, at6[0].intent_id);
        assert_ne!(at5[0].idempotency_key, at6[0].idempotency_key);
    }

    // ---- effect_index disambiguates ids (explicit, even at one-per-event) --

    #[test]
    fn effect_index_disambiguates_ids() {
        let c = cell();
        assert_ne!(
            derive_intent_id(&c, Seq::new(5), 0),
            derive_intent_id(&c, Seq::new(5), 1)
        );
        let dest = Destination::Executor(ExecutorId::from_static("exec-1"));
        let corr = CorrelationId::from_static("c1");
        assert_ne!(
            derive_idempotency_key(&c, Seq::new(5), 0, &dest, &corr),
            derive_idempotency_key(&c, Seq::new(5), 1, &dest, &corr),
        );
    }

    // ---- cell id is part of the formula -----------------------------------

    #[test]
    fn changing_cell_id_changes_ids() {
        let a = derive_intent_id(&CellId::from_static("cell-a"), Seq::new(1), 0);
        let b = derive_intent_id(&CellId::from_static("cell-b"), Seq::new(1), 0);
        assert_ne!(a, b);
    }

    // ---- idempotency_key folds in destination + correlation ---------------

    #[test]
    fn idempotency_key_depends_on_destination_and_correlation() {
        let c = cell();
        let corr = CorrelationId::from_static("c1");
        let d1 = Destination::Executor(ExecutorId::from_static("exec-1"));
        let d2 = Destination::Executor(ExecutorId::from_static("exec-2"));
        assert_ne!(
            derive_idempotency_key(&c, Seq::new(1), 0, &d1, &corr),
            derive_idempotency_key(&c, Seq::new(1), 0, &d2, &corr),
        );
        let corr2 = CorrelationId::from_static("c2");
        assert_ne!(
            derive_idempotency_key(&c, Seq::new(1), 0, &d1, &corr),
            derive_idempotency_key(&c, Seq::new(1), 0, &d1, &corr2),
        );
    }

    // ---- payload follows the port's response schema -----------------------

    #[test]
    fn payload_follows_response_schema() {
        let echo = derive_effects(
            &cell(),
            &[(
                Seq::new(1),
                port_opened(exec_opened("c1", ResponseSchema::Echo)),
            )],
        );
        assert_eq!(
            echo[0].payload,
            IntentPayload::Echo {
                message: "echo:c1".to_owned()
            }
        );
        let timer = derive_effects(
            &cell(),
            &[(
                Seq::new(1),
                port_opened(exec_opened("c2", ResponseSchema::Timer)),
            )],
        );
        assert_eq!(timer[0].payload, IntentPayload::Timer);
    }

    // ---- output order follows input row order -----------------------------

    #[test]
    fn output_order_follows_input_row_order() {
        let rows = [
            (
                Seq::new(1),
                port_opened(exec_opened("first", ResponseSchema::Echo)),
            ),
            (
                Seq::new(2),
                port_opened(exec_opened("second", ResponseSchema::Timer)),
            ),
            (
                Seq::new(3),
                port_opened(exec_opened("third", ResponseSchema::Echo)),
            ),
        ];
        let intents = derive_effects(&cell(), &rows);
        assert_eq!(intents.len(), 3);
        assert_eq!(intents[0].correlation_id.as_str(), "first");
        assert_eq!(intents[1].correlation_id.as_str(), "second");
        assert_eq!(intents[2].correlation_id.as_str(), "third");
    }

    // ---- replay: effects from reloaded (seq, event) rows == in-memory -----

    #[test]
    fn replay_from_decoded_rows_matches_in_memory() {
        let rows = [
            (
                Seq::new(1),
                port_opened(exec_opened("c1", ResponseSchema::Echo)),
            ),
            (
                Seq::new(2),
                port_opened(exec_opened("c2", ResponseSchema::Timer)),
            ),
        ];
        let in_memory = derive_effects(&cell(), &rows);

        // Simulate a recovery reload: persist then reconstruct each event, keeping
        // its assigned seq. decode_event is the READ path (no append capability).
        let reloaded: Vec<(Seq, Event)> = rows
            .iter()
            .map(|(seq, event)| {
                let bytes = encode_event(event);
                (
                    *seq,
                    decode_event(event.schema_version(), &bytes).expect("decodes"),
                )
            })
            .collect();

        let from_reload = derive_effects(&cell(), &reloaded);
        assert_eq!(in_memory, from_reload);
    }
}
