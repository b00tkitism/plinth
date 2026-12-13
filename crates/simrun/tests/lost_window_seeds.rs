//! Periodic-sync seeds that once lost balance: a destination held credits
//! it bounced (their key had moved home) while the source started new
//! epochs, and after each rebase it only asked to resume, so the bounced
//! credits never went back and the source kept the entries for ever.

use plinth_simrun::cli;

fn passes(seed: &str) {
    let mut out = Vec::new();
    let status = cli(["plinth-sim", "--seed", seed, "--count", "1", "--sync", "off"], &mut out);
    let text = String::from_utf8(out).expect("utf8");
    assert_eq!(status, 0, "{text}");
}

#[test]
fn seed_714_keeps_every_bounced_credit_across_rebases() {
    passes("714");
}

#[test]
fn seed_455_keeps_every_bounced_credit_across_rebases() {
    passes("455");
}

// A source leader whose epoch start was still due took an ack of the old
// epoch: its DeliveryAck applied after the start and was ignored, and the
// leader, having recorded the mark, never proposed it again.

#[test]
fn seed_1405_takes_no_ack_of_an_epoch_it_is_leaving() {
    passes("1405");
}

#[test]
fn seed_1589_takes_no_ack_of_an_epoch_it_is_leaving() {
    passes("1589");
}
