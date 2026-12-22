//! Periodic-sync seeds that once lost balance: a destination held credits
//! it bounced (their key had moved home) while the source started new
//! epochs, and after each rebase it only asked to resume, so the bounced
//! credits never went back and the source kept the entries for ever.
//!
//! A timing change moves every run, and a seed that no longer reaches its
//! case still passes (714, 455, 1405 and 1589, pinned here first, did). These
//! go red with the fix they name undone, with the 1 ms batch window: check
//! that again when the runs move.

use plinth_simrun::cli;

fn passes(seed: &str) {
    let mut out = Vec::new();
    let status = cli(["plinth-sim", "--seed", seed, "--count", "1", "--sync", "off"], &mut out);
    let text = String::from_utf8(out).expect("utf8");
    assert_eq!(status, 0, "{text}");
}

#[test]
fn seed_463_keeps_every_bounced_credit_across_rebases() {
    passes("463");
}

#[test]
fn seed_1363_keeps_every_bounced_credit_across_rebases() {
    passes("1363");
}

// A source leader whose epoch start was still due took an ack of the old
// epoch: its DeliveryAck applied after the start and was ignored, and the
// leader, having recorded the mark, never proposed it again.

#[test]
fn seed_4872_takes_no_ack_of_an_epoch_it_is_leaving() {
    passes("4872");
}

#[test]
fn seed_9299_takes_no_ack_of_an_epoch_it_is_leaving() {
    passes("9299");
}
