//! The built `plinth-sim` binary: its exit status and output.

use std::process::Command;

fn plinth_sim(args: &[&str]) -> (Option<i32>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_plinth-sim")).args(args).output().expect("plinth-sim runs");
    (out.status.code(), String::from_utf8(out.stdout).expect("utf8"))
}

#[test]
fn one_seed_passes_and_bad_flags_fail() {
    let (status, text) = plinth_sim(&["--seed", "1", "--count", "1"]);
    assert_eq!(status, Some(0), "{text}");
    assert!(text.lines().any(|l| l.starts_with("seed 1: ok (")), "{text}");
    assert_eq!(text.lines().last(), Some("all 1 seeds passed"));
    assert_eq!(plinth_sim(&["--count", "x"]).0, Some(2));
}
