# AGENTS.md

fzkcode — a "can't write a wrong state update" agent substrate. The thesis is
*structural*: wrong state should be **impossible to write by construction**, not
avoided by careful coding. The model below is the whole core; everything else
(shell, UI, executors, policies) is an adapter on top of it.

`CONCEPT.md` (Japanese) is the long-form spec with the derived concepts, handoff,
and operational refinements. The load-bearing model is inlined here so this file
is self-contained.

## The model (核)

**3 nouns + 2 pure functions + 5 invariants.** Nothing else is a primitive.

### Nouns

- **Event** — committed fact. Immutable, append-only and totally ordered per Cell. The only truth.
- **Cell** — a single-writer Event stream with identity. Holds no state; state is `fold(events)`.
- **Message** — an envelope (destination, correlation id, idempotency key, payload). Two directions only:
  - **inbound = Command** (the only input that changes state)
  - **outbound = Intent** (a request to the world / another Cell; the result returns as a correlated Command)

### Functions

- **`decide(state, command) -> Event[] | Reject`** — the only write gate. **Never returns an Intent.**
- **`fold(events) -> X`** — projection in general. All of these are instances of `fold`, not separate primitives:
  - `evolve(state, event) -> state`
  - `derive_effects(committed Event) -> Intent[]` — input is **committed events only**, so replay
    regenerates identical Intents and there is **no dual-write path**.
  - open-correlation / routing read-models.

### Invariants (L / W / D / I / C)

- **L** — per-Cell log is single-writer, append-only, totally ordered, immutable; state via `fold` only.
- **W** — Events are produced **only** as `decide`'s output (enforced by opaque, non-constructible `Event`/`DecidedBatch`).
- **D** — state and every projection are deterministic total folds (same log ⇒ same result; no clock/random/IO).
- **I** — Message delivery is at-least-once, effect-once per idempotency key.
- **C** — each correlation terminalizes exactly once, terminal is final, closable only by its `allowed_responder`.

### Derived (not primitives — never grow the core)

State, Projection, Port (= open correlation), Intent, Subagent (= child Cell), Session (= Cell chain via
handoff), Policy, Handoff/Compaction, Timer, Tool, Question, Mailbox, Task list — all are Event variants,
payload shapes, projection predicates, or compositions.

### Guarantees: by construction vs by contract

Only the first list may be called "impossible".

- **by construction** (core invariants + single writer): duplicate/sibling turns, Intent dual-write,
  double-terminal, post-terminal command, reorder/lost-update, stale-epoch wake, handoff `Migrated`
  terminality, UI overwriting core state.
- **by contract** (holds only if the adapter honors it): external exactly-once (impossible — core gives
  at-least-once + idempotency key), physical cancel, responder-identity authenticity, cross-Cell stale reads.

## Status & roadmap

The **core MVP vertical slice is complete**: `crates/core` (the model above) + `crates/shell` (single-machine
IO) prove all 5 invariants end-to-end (open a Port → dispatch an Intent → close terminal-once → advance
state → survive crash/replay), gated by property/model/metamorphic tests and `cargo-mutants` (0 survivors).

**From here we build extensions** — shell capabilities, a UI, and real adapters — *on top of* the frozen
core. The core does not grow; extensions are added as Event/Command variants plus out-of-core parts.

Every extension is one of three kinds, all connected only by the `Message`/`Event` envelope:

- **Impure executor** (any language; external IO) — LLM provider, tool runner, MCP, shell, browser, vector DB.
- **Pure policy** (deterministic, versioned, no IO/clock/random, replay-compatible) — model routing, authz, planner policy.
- **Cell kind** (a new subsystem with its own `decide`/`fold`) — planner, reviewer, memory, mailbox, task-list, model router, handoff summarizer, sandbox, team coordinator.

**Shell and UI are themselves extensions, not a privileged center.** Mandatory adapters: persistence
appender, command router, intent runner, idempotency ledger. Everything else (UI, LLM provider, tools,
MCP, routers, memory, planners) is optional.

Every extension MUST: return results as Commands (failures too), carry an idempotency key on Intents,
read projections only, and **never** mutate the Event log / write state directly / re-close a terminal /
put clock·random·IO inside `core`.

> Build order is still smallest-first: add a variant or an adapter; prove it doesn't touch the core's
> mutation path; keep `cargo-mutants` green on the invariant modules.

## Layout

Cargo workspace (edition 2021, stable toolchain), two crates:

- `crates/core` — PURE. No IO, clock, randomness, async, and **no normal
  dependencies** (only dev-deps `proptest`/`trybuild`). Holds `decide`/`fold`
  and the Event/State/Message vocabulary. Do NOT add a runtime dependency here.
- `crates/shell` — the IO layer: SQLite(WAL) persistence, single writer thread
  (1 command = 1 transaction), `flock` single-instance lock, in-memory dispatch,
  outbox runner, crash recovery, stub executor. Depends on `core` + `rusqlite` + `fs2`.

The 5 **core-invariant modules** (`crates/core/src/`): `decide`, `evolve`,
`derive_effects`, `projection`, `await_predicate`. These encode L/W/D/I/C and are
the hard mutation-test gate — treat changes here with extra care.

> New extensions live outside these two crates' core path: a real executor is a new
> shell adapter (or its own crate); a UI is a projection reader + Command producer;
> a new Cell kind adds Event/Command variants, never a 4th noun.

## Commands

The release gate runs in this order (see plan `.omo/plans/fzkcode-core-mvp.md`):

```
cargo fmt
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo mutants --in-place -- --package core   # gate: 0 missed mutants
```

- Single module: `cargo test -p core decide` / `cargo test -p shell schema`.
- E2E demo: `cargo run --example e2e_slice` (lives in `crates/shell/examples/`).
- `rustfmt.toml` sets `max_width = 100`.

## Hard constraints (enforced structurally — do not break)

- `unsafe_code = "forbid"` is set workspace-wide AND per-crate (`#![forbid(unsafe_code)]`).
  This is intentional/redundant (review item R3-5): invariant **W** (Events only via
  `decide`) rests on safe-Rust privacy — opaque `Event`/`DecidedBatch` are
  non-constructible outside `core`. Never add `unsafe`, `transmute`, or weaken visibility.
- `core` must stay pure: anything needing IO/clock/random/async belongs in `shell`
  or an external adapter, never in `core`.
- `decide` returns `Event[] | Reject` only — it never emits Intents. Outbound
  Messages come solely from `derive_effects` over **committed** Events (avoids dual-write).
- Extensions never add a primitive: no 4th noun, no second mutation path. New behavior
  is an Event/Command variant (in `core`) plus an adapter (outside the core path).

## Testing quirks

- Invariant property tests: `crates/core/tests/invariant_{l,c,d}.rs` (proptest).
- Compile-fail harness (`tests/compile_fail.rs`, trybuild) proves the W-boundary
  rejects forged appends; cases are `tests/compile_fail/*.rs` paired with `.stderr`.
  A clean no-op (0 cases) still exits 0.
- `crates/core/tests/support/mod.rs` is the proptest generator kit. It is a `tests/`
  support module by design — there is deliberately **no** shipped `core::testkit`.
- `.cargo-mutants.toml` scopes mutation to the 5 invariant modules only (intentional,
  not narrowed to hide survivors).

## Notes

- `.omo/` (plans, boulder, evidence) and `/target`, `*.db`, `mutants.out*` are gitignored.
- The detailed task plan and per-task verification commands live in
  `.omo/plans/fzkcode-core-mvp.md` (gitignored but present locally).
- `CONCEPT.md` holds the full model, derived concepts, handoff/compaction, and the
  operational refinements (Port payload, Reject taxonomy, snapshot/upcaster, cancel,
  await conditions). Read it before extending core semantics.
