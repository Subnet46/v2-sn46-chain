//! The chain client's metadata checks: strict unless a dev build is told otherwise.

use sn46_chain::ChainChecks;

#[test]
fn the_default_is_strict_and_unknown_names_are_refused() {
    assert_eq!(ChainChecks::default(), ChainChecks::Strict);
    assert_eq!(ChainChecks::parse(None), Some(ChainChecks::Strict));
    assert_eq!(ChainChecks::parse(Some("strict")), Some(ChainChecks::Strict));
    assert_eq!(ChainChecks::parse(Some("localnet")), Some(ChainChecks::Localnet));
    assert_eq!(ChainChecks::parse(Some("loose")), None);
}

/// `cargo test --release` runs this with `debug_assertions` off: the release refusal.
#[test]
fn only_a_dev_build_allows_localnet() {
    assert!(ChainChecks::Strict.allowed());
    assert_eq!(ChainChecks::Localnet.allowed(), cfg!(debug_assertions));
}

#[test]
fn a_finalized_head_stuck_on_one_block_is_an_outage_within_the_stall_limit() {
    // 2 Dec, control on finney: a silent chainHead follow subscription kept answering block
    // 9635941 for 52 minutes. Every read checks the head; a head that does not move is refused.
    use sn46_chain::{ClientError, HEAD_STALL_LIMIT, HeadWatch};
    use std::time::{Duration, Instant};
    let start = Instant::now();
    let mut watch = HeadWatch::default();
    assert_eq!(watch.observe(9_635_941, start), Ok(()));
    assert_eq!(watch.observe(9_635_941, start + HEAD_STALL_LIMIT), Ok(()), "not yet");
    let later = start + HEAD_STALL_LIMIT + Duration::from_secs(1);
    assert_eq!(watch.observe(9_635_941, later), Err(ClientError::Unavailable));
    assert_eq!(watch.observe(9_635_940, later), Err(ClientError::Unavailable), "an older node");
    // A head that moves is never refused, however long the client runs.
    let mut moving = HeadWatch::default();
    for step in 0..1_000u64 {
        let at = start + Duration::from_secs(12 * step);
        assert_eq!(moving.observe(9_635_941 + step, at), Ok(()));
    }
}
