//! `plinth-sim`: run whole-cluster simulator seeds over the kv test engine
//! and print one line per seed. A failing seed replays exactly with
//! `--seed N --count 1 --trace` and the same other flags.

#![forbid(unsafe_code)]

use std::process::ExitCode;

fn main() -> ExitCode {
    let mut out = std::io::stdout().lock();
    ExitCode::from(plinth_simrun::cli(std::env::args_os(), &mut out))
}
