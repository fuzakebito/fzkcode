# AGENTS.md

fzkcode — a "can't write a wrong state update" agent substrate. The spec is
`CONCEPT.md` (Japanese): 3 nouns (Event / Cell / Message) + 2 pure functions
(`decide`, `fold`) + 5 invariants **L/W/D/I/C**. Read it before touching core logic.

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
