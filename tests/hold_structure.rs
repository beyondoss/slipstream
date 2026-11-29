//! `ForeignPolicy::Hold` never writes the fold: a structure pin over `repair::run_watch`.
//!
//! The decision (`protocol::foreign_action`, proven in Verus: `Hold ==> ForeignAction::Hold`) is
//! only half the property. The other half is that the shell, once it has decided to hold, returns
//! `KvError::Foreign` before it calls anything that can write the fold: the repair planner, the
//! key-listing resync, the artifact restore, or a send to the main loop (the only task that owns
//! the fold). This test reads the source of `run_watch` and pins that every Hold arm reaches
//! `return Err(held(..))` with none of those between it and the decision. It is red on a fixture
//! mutant that puts a repair before the return.

const SRC: &str = include_str!("../src/repair.rs");

/// What may write the fold, or hand the main loop (which owns it) a request.
const WRITERS: &[&str] = &[
    "plan(",
    "resync_stale_keys(",
    "restore_from_artifact(",
    ".send(",
    "repairs",
    "watching(",
    "forget_cursor",
];

fn run_watch(src: &str) -> &str {
    let start = src
        .find("pub(crate) async fn run_watch")
        .expect("run_watch exists");
    let rest = &src[start..];
    let end = rest.find("\n}\n").expect("run_watch ends");
    &rest[..end]
}

/// Every `ForeignAction::Hold` in `body` is followed by `return Err(held(` with no writer between.
fn check(body: &str) -> Result<usize, String> {
    let mut arms = 0;
    let mut from = 0;
    while let Some(at) = body[from..].find("ForeignAction::Hold") {
        let at = from + at;
        let tail = &body[at..];
        let ret = tail
            .find("return Err(held(")
            .ok_or("a Hold arm never returns the typed outcome")?;
        let between = &tail[..ret];
        for w in WRITERS {
            if between.contains(w) {
                return Err(format!("a Hold arm reaches `{w}` before it returns"));
            }
        }
        if between.contains("ForeignAction::") && between.matches("ForeignAction::").count() > 1 {
            return Err("a Hold arm runs into another arm before it returns".into());
        }
        arms += 1;
        from = at + 1;
    }
    Ok(arms)
}

#[test]
fn every_hold_arm_returns_before_anything_that_writes_the_fold() {
    // The foreign cursor, the foreign cursor-less fold, and a stale adoption.
    assert_eq!(check(run_watch(SRC)), Ok(3));
}

#[test]
fn the_held_outcome_itself_writes_nothing() {
    let start = SRC.find("fn held(").expect("held exists");
    let body = &SRC[start..];
    let body = &body[..body.find("\n}\n").unwrap()];
    for w in WRITERS {
        assert!(!body.contains(w), "`held` reaches `{w}`");
    }
}

/// FIXTURE MUTANT: the Hold arm of a foreign cursor runs the key-listing resync before it returns.
#[test]
fn a_repair_before_the_return_is_caught() {
    let mutant = run_watch(SRC).replacen(
        "return Err(held(health, cursor.origin(), stream));",
        "resync_stale_keys(reader, scratch, (true, None), repairs).await?;\n return Err(held(health, cursor.origin(), stream));",
        1,
    );
    assert_ne!(mutant, run_watch(SRC), "the fixture matched");
    assert!(check(&mutant).is_err());
}

/// FIXTURE MUTANT: a Hold arm that falls through to the repair (no return).
#[test]
fn a_hold_that_falls_through_is_caught() {
    let mutant = run_watch(SRC).replacen("return Err(held(health, provenance, stream));", "", 1);
    assert_ne!(mutant, run_watch(SRC), "the fixture matched");
    assert!(check(&mutant).is_err());
}
