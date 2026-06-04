//! Compile-fail harness (trybuild). Zero real cases today; T14 populates
//! `tests/compile_fail/*.rs` to prove the W-boundary rejects forged appends
//! (e.g. wrapping a decoded `Event` into a `DecidedBatch`, or writing an
//! `EventKind` literal outside `core`).
//!
//! With zero cases the harness is a clean no-op and exits 0 (the T7 scaffold
//! contract): it asserts the cases directory exists, then hands any present
//! `.rs` case to trybuild — skipping trybuild entirely when none exist.

use std::path::Path;

#[test]
fn compile_fail() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compile_fail");
    assert!(
        dir.is_dir(),
        "compile-fail case directory must exist for T14 to populate: {}",
        dir.display()
    );

    let mut cases: Vec<_> = std::fs::read_dir(&dir)
        .expect("read compile_fail case directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .collect();
    cases.sort();

    if cases.is_empty() {
        return;
    }

    let harness = trybuild::TestCases::new();
    for case in &cases {
        harness.compile_fail(case);
    }
}
