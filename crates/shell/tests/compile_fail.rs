//! Compile-fail harness (trybuild) for the shell's W-boundary.
//!
//! These cases prove the durable write path cannot be subverted: `store::append`
//! accepts ONLY `&core::event::DecidedBatch` (the unforgeable append-unit minted
//! by `core::decide`). There is no overload taking a `Vec<Event>`, `[Event]`, or a
//! bare `Event`, and the shell cannot mint an `Event`/`DecidedBatch` of its own.
//!
//! Each `tests/compile_fail/*.rs` case is expected to FAIL to compile; its
//! committed `.stderr` pins the rejection. With zero cases the harness is a clean
//! no-op (mirrors the `core` scaffold contract).

use std::path::Path;

#[test]
fn compile_fail() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compile_fail");
    assert!(
        dir.is_dir(),
        "compile-fail case directory must exist: {}",
        dir.display()
    );

    let cases: Vec<_> = std::fs::read_dir(&dir)
        .expect("read compile_fail case directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .collect();

    if cases.is_empty() {
        return;
    }

    let harness = trybuild::TestCases::new();
    for case in &cases {
        harness.compile_fail(case);
    }
}
