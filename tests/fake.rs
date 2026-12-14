//! The fake chain keeps the rules experiments B and P observed (PRD P6 "Tests": rate limit, non
//! leader, a missing reveal, the metadata check, and the Yuma expiry).

use sn46_chain::fake::{Event, FakeChain, FakeSubnet};
use sn46_chain::{
    ChainClient, ClientError, Neuron, Refusal, Runtime, SubnetParams, rate_limit_open,
};
use sn46_types::epoch::{ConsensusMode, WeightRow};
use sn46_types::ids::{Block, Coldkey, Hotkey, Netuid, Uid};

const NETUID: Netuid = Netuid::new(2);
const RUNTIME: Runtime = Runtime { spec_version: 497 };

fn hot(n: u8) -> Hotkey {
    Hotkey::from_public_key([n; 32])
}

fn neuron(uid: u16, stake: u64, permit: bool) -> Neuron {
    let key = u8::try_from(uid).unwrap() + 1;
    Neuron {
        uid: Uid::new(uid),
        hotkey: hot(key),
        coldkey: Coldkey::from_public_key([key + 100; 32]),
        validator_permit: permit,
        stake_rao: stake,
    }
}

fn chain(mode: ConsensusMode, commit_reveal: bool) -> FakeChain {
    let params = SubnetParams {
        netuid: NETUID,
        tempo: 40,
        mode,
        commit_reveal,
        weights_rate_limit: 0,
        // 13.889 tempos of 40 (experiment B: 555.6 blocks).
        activity_cutoff_blocks: sn46_chain::activity_cutoff_blocks(13_889, 40),
        last_epoch_block: Block::new(1_000),
        reveal_period_epochs: 1,
        version_key: 0,
    };
    FakeChain::new(FakeSubnet {
        runtime: RUNTIME,
        params,
        owner_coldkey: Coldkey::from_public_key([1; 32]),
        neurons: vec![
            neuron(0, 0, false),
            neuron(1, 10_000, true),
            neuron(2, 1_000, true),
            neuron(3, 0, false),
        ],
        emission_per_block: 410,
    })
}

fn row(mode: ConsensusMode) -> WeightRow {
    WeightRow::for_mode(mode, vec![(Uid::new(3), 65_535)], (Uid::new(0), 30_000)).unwrap()
}

#[tokio::test]
async fn a_second_row_inside_the_rate_limit_is_refused_with_custom_error_6() {
    let fake = chain(ConsensusMode::Yuma, false);
    fake.set_rate_limit(100);
    let ours = fake.client(hot(2));
    ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await.unwrap();
    fake.advance(99);
    let again = ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await;
    assert_eq!(again, Err(ClientError::Refused(Refusal::TooFast)));
    fake.advance(1);
    assert!(ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await.is_ok());
    assert_eq!(Refusal::from_custom(6), Refusal::TooFast);
}

#[tokio::test]
async fn the_rate_limit_is_read_before_a_write_so_none_is_sent_inside_it() {
    // Release review P0 (5 Dec): on finney a write inside the limit hung or failed without
    // "Custom error: 6"; the signer must learn TooFast without submitting.
    let fake = chain(ConsensusMode::Yuma, false);
    fake.set_rate_limit(100);
    let ours = fake.client(hot(2));
    assert_eq!(rate_limit_open(&ours, NETUID, Uid::new(1)).await, Ok(()), "never wrote: open");
    ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await.unwrap();
    fake.advance(99);
    let shut = rate_limit_open(&ours, NETUID, Uid::new(1)).await;
    assert_eq!(shut, Err(ClientError::Refused(Refusal::TooFast)));
    fake.advance(1);
    assert_eq!(rate_limit_open(&ours, NETUID, Uid::new(1)).await, Ok(()));
    assert!(ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await.is_ok());
}

#[tokio::test]
async fn under_null_only_the_stake_leader_may_write() {
    let fake = chain(ConsensusMode::Null, false);
    let leader = fake.client(hot(2));
    let other = fake.client(hot(3));
    let refused = other.set_weights(NETUID, &row(ConsensusMode::Null)).await;
    assert_eq!(refused, Err(ClientError::Refused(Refusal::NotPermitted)));
    assert!(leader.set_weights(NETUID, &row(ConsensusMode::Null)).await.is_ok());
    let graph = leader.metagraph(NETUID).await.unwrap();
    assert_eq!(graph.stake_leader(), Some(Uid::new(1)));
    assert_eq!(Refusal::from_custom(255), Refusal::NotPermitted);
}

#[tokio::test]
async fn a_plaintext_row_is_refused_while_commit_reveal_is_on() {
    let fake = chain(ConsensusMode::Yuma, true);
    let ours = fake.client(hot(2));
    let refused = ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await;
    assert_eq!(refused, Err(ClientError::Refused(Refusal::NotPermitted)));
}

#[tokio::test]
async fn a_commit_is_revealed_at_the_next_epoch_when_its_round_is_stored() {
    let fake = chain(ConsensusMode::Yuma, true);
    let ours = fake.client(hot(2));
    let round = ours.drand_round().await.unwrap();
    ours.commit_row(NETUID, &row(ConsensusMode::Yuma), round).await.unwrap();
    let to_epoch = fake.blocks_to_epoch();
    fake.advance(to_epoch);
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    let events = fake.events_at(epoch);
    assert!(events.contains(&Event::Revealed { uid: Uid::new(1) }), "{events:?}");
    let stored = ours.weights(NETUID, Uid::new(1)).await.unwrap();
    assert_eq!(stored, row(ConsensusMode::Yuma).stored());
}

#[tokio::test]
async fn a_commit_whose_round_is_not_stored_in_time_is_dropped_with_no_event() {
    let fake = chain(ConsensusMode::Yuma, true);
    let ours = fake.client(hot(2));
    let far = ours.drand_round().await.unwrap() + 10_000;
    ours.commit_row(NETUID, &row(ConsensusMode::Yuma), far).await.unwrap();
    for _ in 0..2 {
        let to_epoch = fake.blocks_to_epoch();
        fake.advance(to_epoch);
        let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
        assert!(fake.events_at(epoch).is_empty(), "a missing reveal is silent");
    }
    // Gone after the second epoch: a missing reveal event is a failed submission, nothing stored.
    assert!(ours.weights(NETUID, Uid::new(1)).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_yuma_row_past_the_activity_cutoff_no_longer_counts() {
    let fake = chain(ConsensusMode::Yuma, false);
    let ours = fake.client(hot(2));
    ours.set_weights(NETUID, &row(ConsensusMode::Yuma)).await.unwrap();
    fake.advance(555);
    assert!(fake.counted_row(Uid::new(1)).is_some());
    fake.advance(1);
    assert!(fake.counted_row(Uid::new(1)).is_none(), "13.9 tempos of 40: stakers are paid");
}

#[tokio::test]
async fn an_upgrade_is_served_unless_it_changed_an_item_the_client_uses() {
    let fake = chain(ConsensusMode::Yuma, false);
    let client = fake.client(hot(2));
    assert_eq!(client.runtime().await, Ok(RUNTIME));
    fake.upgrade(Runtime { spec_version: 498 }, None);
    assert_eq!(client.runtime().await, Ok(Runtime { spec_version: 498 }));
    fake.upgrade(Runtime { spec_version: 499 }, Some("Weights"));
    let refused = ClientError::RuntimeMismatch { got: 499, item: "Weights" };
    assert_eq!(client.runtime().await, Err(refused.clone()));
    assert_eq!(client.head().await.map(|_| ()), Err(refused.clone()), "every read is refused");
    assert_eq!(client.subnet(NETUID).await.map(|_| ()), Err(refused));
}

#[tokio::test]
async fn an_unavailable_chain_is_an_error_not_a_default() {
    let fake = chain(ConsensusMode::Yuma, false);
    let client = fake.client(hot(2));
    fake.set_available(false);
    assert_eq!(client.head().await, Err(ClientError::Unavailable));
    assert_eq!(client.weights(NETUID, Uid::new(1)).await, Err(ClientError::Unavailable));
}

#[test]
fn epochs_come_every_tempo_blocks_from_the_last_one() {
    let fake = chain(ConsensusMode::Yuma, false);
    assert_eq!(fake.blocks_to_epoch(), 40, "tempo 40 from the epoch at block 1,000");
    fake.advance(40);
    assert_eq!(fake.blocks_to_epoch(), 40);
    fake.advance(39);
    assert_eq!(fake.blocks_to_epoch(), 1);
}

#[test]
fn the_cutoff_scales_with_tempo_not_the_legacy_5000() {
    assert_eq!(sn46_chain::activity_cutoff_blocks(13_889, 40), 555);
    assert_eq!(sn46_chain::activity_cutoff_blocks(13_889, 360), 5_000);
    assert_eq!(sn46_chain::activity_cutoff_blocks(13_889, 50_400), 700_005);
}

#[tokio::test]
async fn under_yuma_two_commits_both_stay_queued_and_both_reveal() {
    // Experiment P: under Yuma the queue held both commits and both revealed; under Null the
    // second replaced the first.
    let fake = chain(ConsensusMode::Yuma, true);
    let ours = fake.client(hot(2));
    let round = ours.drand_round().await.unwrap();
    let first =
        WeightRow::for_mode(ConsensusMode::Yuma, vec![(Uid::new(3), 65_535)], (Uid::new(0), 1))
            .unwrap();
    ours.commit_row(NETUID, &first, round).await.unwrap();
    ours.commit_row(NETUID, &row(ConsensusMode::Yuma), round + 1_000_000).await.unwrap();
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    assert!(
        fake.events_at(epoch).contains(&Event::Revealed { uid: Uid::new(1) }),
        "the first one opens"
    );
    assert_eq!(ours.weights(NETUID, Uid::new(1)).await.unwrap(), first.stored());
}

#[tokio::test]
async fn a_commit_that_missed_its_boundary_is_cleaned_at_the_next_even_if_its_round_arrived() {
    // Experiment B: a round 1 later than the pulse stored at the first boundary was still pending
    // after it and gone after the second, with no event.
    let fake = chain(ConsensusMode::Yuma, true);
    let ours = fake.client(hot(2));
    let round = ours.drand_round().await.unwrap();
    ours.commit_row(NETUID, &row(ConsensusMode::Yuma), round).await.unwrap();
    fake.set_drand_lag(1_000);
    fake.advance(fake.blocks_to_epoch());
    fake.set_drand_lag(1);
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    assert!(fake.events_at(epoch).is_empty(), "expired, not revealed");
    assert!(ours.weights(NETUID, Uid::new(1)).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_hotkey_without_a_validator_permit_cannot_write_under_yuma() {
    // Codex pass 3: the runtime refuses a row from a neuron without a validator permit.
    let fake = chain(ConsensusMode::Yuma, false);
    let miner = fake.client(hot(4)); // UID 3, no permit
    let refused = miner.set_weights(NETUID, &row(ConsensusMode::Yuma)).await;
    let no_permit = Refusal::Module("SubtensorModule.NeuronNoValidatorPermit".into());
    assert_eq!(refused, Err(ClientError::Refused(no_permit.clone())));
    fake.set_mode(ConsensusMode::Yuma, true);
    let round = miner.drand_round().await.unwrap();
    assert_eq!(
        miner.commit_row(NETUID, &row(ConsensusMode::Yuma), round).await,
        Err(ClientError::Refused(no_permit))
    );
}

#[tokio::test]
async fn a_row_naming_an_unregistered_uid_is_refused_and_a_commit_of_one_never_opens() {
    // Codex pass 4: the runtime refuses a row naming a UID that is not registered.
    let fake = chain(ConsensusMode::Yuma, false);
    let ours = fake.client(hot(2));
    let bad =
        WeightRow::for_mode(ConsensusMode::Yuma, vec![(Uid::new(999), 65_535)], (Uid::new(0), 1))
            .unwrap();
    let invalid = Refusal::Module("SubtensorModule.UidVecContainInvalidOne".into());
    assert_eq!(ours.set_weights(NETUID, &bad).await, Err(ClientError::Refused(invalid)));
    assert!(ours.weights(NETUID, Uid::new(1)).await.unwrap().is_empty(), "nothing stored");
    // Encrypted, it cannot be checked at commit time: it is dropped when opened, with no event.
    fake.set_mode(ConsensusMode::Yuma, true);
    let round = ours.drand_round().await.unwrap();
    ours.commit_row(NETUID, &bad, round).await.unwrap();
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    assert!(fake.events_at(epoch).is_empty());
    assert!(ours.weights(NETUID, Uid::new(1)).await.unwrap().is_empty());
}

#[tokio::test]
async fn an_epoch_pays_the_pool_by_the_counting_row_into_hotkey_alpha_and_burns_the_owner_uid() {
    // The signer settles against `TotalHotkeyAlpha` changes across the epoch block (experiment B):
    // the fake pays `pool x w / sum(w)` there, and a UID of the owner's coldkey is burned.
    let mut subnet_neurons =
        vec![neuron(0, 0, false), neuron(1, 10_000, true), neuron(3, 0, false)];
    subnet_neurons[0].coldkey = Coldkey::from_public_key([1; 32]);
    let fake = FakeChain::new(FakeSubnet {
        runtime: RUNTIME,
        params: SubnetParams {
            netuid: NETUID,
            tempo: 40,
            mode: ConsensusMode::Null,
            commit_reveal: false,
            weights_rate_limit: 0,
            activity_cutoff_blocks: sn46_chain::activity_cutoff_blocks(13_889, 40),
            last_epoch_block: Block::new(1_000),
            reveal_period_epochs: 1,
            version_key: 0,
        },
        owner_coldkey: Coldkey::from_public_key([1; 32]),
        neurons: subnet_neurons,
        emission_per_block: 410,
    });
    let ours = fake.client(hot(2));
    let row = WeightRow::for_mode(
        ConsensusMode::Null,
        vec![(Uid::new(3), 65_535)],
        (Uid::new(0), 20_000),
    )
    .unwrap();
    ours.set_weights(NETUID, &row).await.unwrap();
    let before = ours.head().await.unwrap().block;
    let to_epoch = fake.blocks_to_epoch();
    fake.advance(to_epoch);
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    let pool = ours.pending_server_emission_at(NETUID, Block::new(epoch.get() - 1)).await.unwrap();
    assert_eq!(pool, 410 * 39, "collected every block since the last epoch");
    let miner_before = ours.hotkey_alpha_at(NETUID, &hot(4), before).await.unwrap();
    let miner_after = ours.hotkey_alpha_at(NETUID, &hot(4), epoch).await.unwrap();
    let pool_at_epoch = 410 * 40;
    // The chain's prefix floors in UID order: the burn UID 0 first takes floor(20,000 x 16,400 /
    // 85,535) = 3,834, the miner the rest of the pool, 12,566 (one more than its own floor).
    assert_eq!(miner_after - miner_before, pool_at_epoch - pool_at_epoch * 20_000 / 85_535);
    let emitted = ours.miner_emission_at(NETUID, epoch).await.unwrap().unwrap();
    assert_eq!(emitted.iter().sum::<u64>(), pool_at_epoch, "the event is the whole pool");
    assert_eq!((emitted[0], emitted[3]), (3_834, 12_566), "the owner's share is in the event");
    assert_eq!(ours.miner_emission_at(NETUID, Block::new(epoch.get() - 1)).await.unwrap(), None);
    assert_eq!(
        ours.weights_at(NETUID, Uid::new(1), Block::new(epoch.get() - 1)).await.unwrap(),
        row.stored()
    );
    assert!(
        ours.weights_at(NETUID, Uid::new(1), Block::new(before.get() - 1))
            .await
            .unwrap()
            .is_empty()
    );
    let owner_credit = ours.hotkey_alpha_at(NETUID, &hot(1), epoch).await.unwrap();
    assert_eq!(owner_credit, 0, "the owner's UID is burned, not credited");
    let graph = ours.metagraph_at(NETUID, before).await.unwrap();
    assert_eq!(graph.block, before);
}

#[tokio::test]
async fn a_row_revealed_at_a_boundary_is_the_row_that_boundary_pays() {
    let fake = chain(ConsensusMode::Null, true);
    fake.set_tempo(360);
    fake.advance(fake.blocks_to_epoch());
    fake.advance(2);
    let ours = fake.client(hot(2));
    let row =
        WeightRow::for_mode(ConsensusMode::Null, vec![(Uid::new(3), 65_535)], (Uid::new(0), 10))
            .unwrap();
    sn46_chain::commit_for_next_boundary(&ours, NETUID, &row).await.unwrap();
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    let before = ours.hotkey_alpha_at(NETUID, &hot(4), Block::new(epoch.get() - 1)).await.unwrap();
    let after = ours.hotkey_alpha_at(NETUID, &hot(4), epoch).await.unwrap();
    assert!(after > before, "the revealed row paid at its own boundary");
}

#[tokio::test]
async fn a_reveal_that_lands_after_its_epoch_pays_at_the_next_one() {
    // The DO localnet (1 Dec): the epoch at 1697729 ran by the old row, the reveal was in 1697730.
    let fake = chain(ConsensusMode::Null, true);
    fake.set_tempo(360);
    fake.set_reveal_lag(1);
    fake.advance(fake.blocks_to_epoch());
    fake.advance(2);
    let ours = fake.client(hot(2));
    let row =
        WeightRow::for_mode(ConsensusMode::Null, vec![(Uid::new(3), 65_535)], (Uid::new(0), 10))
            .unwrap();
    let committed = sn46_chain::commit_for_next_boundary(&ours, NETUID, &row).await.unwrap();
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    let chain = ours.clone();
    // Paid by our row: the miner far ahead of the burn UID (with no row yet, Null splits equally).
    let paid = move |b: Block| {
        let chain = chain.clone();
        async move {
            let emitted = chain.miner_emission_at(NETUID, b).await.unwrap().unwrap();
            emitted[3] > emitted[0]
        }
    };
    assert!(!paid(epoch).await, "the epoch ran by the old row (none: an equal split)");
    fake.advance(sn46_chain::REVEAL_LAG_MAX);
    let revealed = sn46_chain::confirm_reveal(&ours, NETUID, &hot(2), &committed).await.unwrap();
    assert_eq!(revealed.get(), epoch.get() + 1);
    fake.advance(fake.blocks_to_epoch());
    let next = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    assert_eq!(sn46_chain::first_epoch_from(&ours, NETUID, revealed).await.unwrap(), Some(next));
    assert!(paid(next).await, "the revealed row paid at the next epoch");
}

#[tokio::test]
async fn stake_dividends_raise_a_staked_miners_alpha_but_not_its_incentive() {
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    let row =
        WeightRow::for_mode(ConsensusMode::Null, vec![(Uid::new(3), 65_535)], (Uid::new(0), 1))
            .unwrap();
    ours.set_weights(NETUID, &row).await.unwrap();
    fake.set_stake(Uid::new(3), 1_000);
    fake.set_dividend_per_epoch(7_000);
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    let before = ours.hotkey_alpha_at(NETUID, &hot(4), Block::new(epoch.get() - 1)).await.unwrap();
    let after = ours.hotkey_alpha_at(NETUID, &hot(4), epoch).await.unwrap();
    let incentive = ours.miner_emission_at(NETUID, epoch).await.unwrap().unwrap()[3];
    assert!(incentive > 0);
    assert!(after - before > incentive, "the alpha change holds a dividend on top");
}

#[tokio::test]
async fn the_owner_hotkey_keeps_its_self_weight_and_burns_it_any_other_loses_it() {
    for owner in [true, false] {
        let fake = chain(ConsensusMode::Null, false);
        let ours = fake.client(hot(2));
        // The leader UID 1 under the owner's coldkey, its burn entry on itself.
        fake.set_owner_hotkey(owner.then(|| hot(2)));
        let row = WeightRow::for_mode(
            ConsensusMode::Null,
            vec![(Uid::new(3), 65_535)],
            (Uid::new(1), 65_535),
        )
        .unwrap();
        ours.set_weights(NETUID, &row).await.unwrap();
        let graph = ours.metagraph(NETUID).await.unwrap();
        assert_eq!(graph.is_owner_hotkey(&hot(2)), owner);
        fake.advance(fake.blocks_to_epoch());
        let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
        let emitted = ours.miner_emission_at(NETUID, epoch).await.unwrap().unwrap();
        let pool = 410 * 40;
        if owner {
            assert_eq!((emitted[1], emitted[3]), (pool / 2, pool / 2), "half kept for the burn");
            let burned = ours.hotkey_alpha_at(NETUID, &hot(2), epoch).await.unwrap();
            assert_eq!(burned, 0, "the owner hotkey's share is burned, not credited");
        } else {
            assert_eq!((emitted[1], emitted[3]), (0, pool), "the self-weight is dropped");
        }
    }
}

#[tokio::test]
async fn null_with_no_weight_left_pays_every_uid_equally_and_history_stays_put() {
    // Codex pass 1: a non-owner leader's self-only row is masked to nothing, and Null then splits
    // the pool equally over every registered UID; and a later stake change does not rewrite the
    // metagraph of an earlier block.
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    let selfish = WeightRow::for_mode(ConsensusMode::Null, vec![], (Uid::new(1), 65_535)).unwrap();
    ours.set_weights(NETUID, &selfish).await.unwrap();
    fake.advance(fake.blocks_to_epoch());
    let epoch = ours.subnet(NETUID).await.unwrap().last_epoch_block;
    let emitted = ours.miner_emission_at(NETUID, epoch).await.unwrap().unwrap();
    assert_eq!(emitted, vec![410 * 10; 4], "equal quarters of 40 blocks of 410");
    fake.advance(1);
    fake.set_stake(Uid::new(2), 1_000_000);
    let then = ours.metagraph_at(NETUID, epoch).await.unwrap();
    assert_eq!(then.stake_leader(), Some(Uid::new(1)), "the leader as it was at the epoch");
    let now = ours.metagraph_at(NETUID, ours.head().await.unwrap().block).await.unwrap();
    assert_eq!(now.stake_leader(), Some(Uid::new(2)));
}

#[tokio::test]
async fn the_moving_price_is_read_as_of_a_block() {
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    let start = ours.head().await.unwrap().block;
    let one = sn46_chain::fake::ONE_TAO_PER_ALPHA;
    assert_eq!(ours.moving_price_at(NETUID, start).await.unwrap(), one, "one TAO until set");
    fake.advance(3);
    fake.set_moving_price(one / 500);
    let set_at = ours.head().await.unwrap().block;
    fake.advance(3);
    assert_eq!(ours.moving_price_at(NETUID, start).await.unwrap(), one, "older blocks keep theirs");
    assert_eq!(ours.moving_price_at(NETUID, set_at).await.unwrap(), one / 500);
    assert_eq!(
        ours.moving_price_at(Netuid::new(9), set_at).await,
        Err(ClientError::NoSubnet),
        "another subnet has no price here"
    );
}

/// Every read of the state at `block`, in the trait's order: `Ok` when all were served.
async fn history_at(client: &impl ChainClient, block: Block) -> Vec<Result<(), ClientError>> {
    vec![
        client.drand_round_at(block).await.map(|_| ()),
        client.subnet_at(NETUID, block).await.map(|_| ()),
        client.last_epoch_at(NETUID, block).await.map(|_| ()),
        client.timestamp_at(block).await.map(|_| ()),
        client.metagraph_at(NETUID, block).await.map(|_| ()),
        client.pending_server_emission_at(NETUID, block).await.map(|_| ()),
        client.moving_price_at(NETUID, block).await.map(|_| ()),
        client.weights_at(NETUID, Uid::new(1), block).await.map(|_| ()),
        client.miner_emission_at(NETUID, block).await.map(|_| ()),
        client.hotkey_alpha_at(NETUID, &hot(4), block).await.map(|_| ()),
        client.revealed_row_at(NETUID, &hot(2), block).await.map(|_| ()),
    ]
}

#[tokio::test]
async fn a_read_behind_the_horizon_fails_as_a_pruned_node_does() {
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    fake.advance(300);
    let epoch = Block::new(1_040);
    assert!(history_at(&ours, epoch).await.iter().all(Result::is_ok), "a fake keeps everything");
    fake.keep_blocks(256);
    // The live client's answer when the node has discarded a block's state: an outage.
    let pruned = history_at(&ours, epoch).await;
    assert_eq!(pruned.len(), 11);
    assert!(pruned.iter().all(|read| *read == Err(ClientError::Unavailable)), "{pruned:?}");
    // The horizon is 256 blocks behind the finalized head, 1,300.
    assert_eq!(ours.timestamp_at(Block::new(1_043)).await, Err(ClientError::Unavailable));
    assert!(history_at(&ours, Block::new(1_044)).await.iter().all(Result::is_ok));
    // It moves with the head, and reads of the head never meet it.
    fake.advance(1);
    assert_eq!(ours.timestamp_at(Block::new(1_044)).await, Err(ClientError::Unavailable));
    assert_eq!(ours.head().await.unwrap().block, Block::new(1_301));
    assert!(ours.metagraph(NETUID).await.is_ok());
    fake.set_finality_lag(1);
    assert!(ours.timestamp_at(Block::new(1_044)).await.is_ok(), "counted from the finalized head");
}

#[tokio::test]
async fn the_archive_serves_what_the_node_forgot() {
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    ours.set_weights(NETUID, &row(ConsensusMode::Null)).await.unwrap();
    fake.advance(300);
    let epoch = Block::new(1_040);
    let paid = ours.miner_emission_at(NETUID, epoch).await.unwrap();
    assert!(paid.is_some(), "an epoch ran there");
    fake.keep_blocks(256);
    assert_eq!(ours.miner_emission_at(NETUID, epoch).await, Err(ClientError::Unavailable));
    fake.with_archive();
    // The client picks the node by the head it last read, 1,000 here: the block is recent to
    // it, and the node it asks has pruned it. The live client fails so until it reads the head.
    assert_eq!(ours.miner_emission_at(NETUID, epoch).await, Err(ClientError::Unavailable));
    assert_eq!(ours.tip().await.unwrap().block, Block::new(1_300), "the tip is not that read");
    assert_eq!(ours.timestamp_at(epoch).await, Err(ClientError::Unavailable));
    // A client that connects now reads the head as it does so.
    assert!(fake.client(hot(3)).timestamp_at(epoch).await.is_ok());
    assert_eq!(ours.head().await.unwrap().block, Block::new(1_300));
    assert!(history_at(&ours, epoch).await.iter().all(Result::is_ok));
    assert_eq!(ours.miner_emission_at(NETUID, epoch).await.unwrap(), paid, "the same history");
}

#[tokio::test]
async fn the_archive_is_asked_only_for_blocks_the_client_calls_old() {
    // The live client picks the archive by age (`RECENT_BLOCKS` behind the head), not by what the
    // node has pruned: a node that keeps less fails the reads in between, archive or not.
    let recent = sn46_chain::live::RECENT_BLOCKS;
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    fake.advance(300);
    fake.keep_blocks(50).with_archive();
    assert_eq!(ours.head().await.unwrap().block, Block::new(1_300));
    let behind = |blocks: u64| Block::new(1_300 - blocks);
    assert!(ours.timestamp_at(behind(50)).await.is_ok(), "the node holds it");
    assert_eq!(ours.timestamp_at(behind(51)).await, Err(ClientError::Unavailable));
    assert_eq!(ours.timestamp_at(behind(recent)).await, Err(ClientError::Unavailable));
    assert!(ours.timestamp_at(behind(recent + 1)).await.is_ok(), "the archive holds it");
}

#[tokio::test]
async fn a_read_before_an_upgrade_sees_the_old_runtime() {
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    fake.advance(10);
    fake.upgrade(Runtime { spec_version: 498 }, Some("Weights"));
    fake.advance(5);
    let refused = ClientError::RuntimeMismatch { got: 498, item: "Weights" };
    // The upgrade applies from its block, 1,010: older blocks are still read, under spec 497.
    assert!(history_at(&ours, Block::new(1_009)).await.iter().all(Result::is_ok));
    let after = history_at(&ours, Block::new(1_010)).await;
    assert!(after.iter().all(|read| *read == Err(refused.clone())), "{after:?}");
    assert_eq!(ours.head().await, Err(refused.clone()));
    // A later upgrade that leaves the client's items alone is served; the blocks between are not.
    fake.upgrade(Runtime { spec_version: 499 }, None);
    assert_eq!(ours.runtime().await, Ok(Runtime { spec_version: 499 }));
    assert_eq!(ours.timestamp_at(Block::new(1_014)).await, Err(refused));
    assert!(ours.timestamp_at(Block::new(1_015)).await.is_ok());
}

#[tokio::test]
async fn an_upgrade_reaches_the_tip_before_the_finalized_head() {
    let fake = chain(ConsensusMode::Null, false);
    let ours = fake.client(hot(2));
    fake.set_finality_lag(3);
    fake.advance(10);
    fake.upgrade(Runtime { spec_version: 498 }, Some("Tempo"));
    let refused = ClientError::RuntimeMismatch { got: 498, item: "Tempo" };
    assert_eq!(ours.tip().await, Err(refused.clone()));
    assert_eq!(ours.runtime().await, Ok(RUNTIME), "the finalized head is still before it");
    assert!(ours.set_weights(NETUID, &row(ConsensusMode::Null)).await.is_ok());
    fake.advance(3);
    assert_eq!(ours.runtime().await, Err(refused.clone()));
    assert_eq!(ours.set_weights(NETUID, &row(ConsensusMode::Null)).await, Err(refused));
}

#[tokio::test]
async fn a_head_read_answers_with_the_finalized_head_it_was_checked_at() {
    // The live client reads the head's state at the finalized block, under that block's runtime.
    // The fake once checked the finalized runtime and answered with the tip's state: a graph
    // labelled with a block whose own read it refused (Codex review).
    let fake = chain(ConsensusMode::Null, false);
    let (ours, uid) = (fake.client(hot(2)), Uid::new(1));
    fake.set_finality_lag(3);
    fake.advance(10);
    // At the tip, 1,010: a stake, a row, and an upgrade that changes an item the client uses.
    fake.set_stake(Uid::new(3), 77);
    ours.set_weights(NETUID, &row(ConsensusMode::Null)).await.unwrap();
    assert_eq!(ours.last_update_at(NETUID, uid, Block::new(1_010)).await, Ok(Block::new(1_010)));
    fake.upgrade(Runtime { spec_version: 498 }, Some("Weights"));
    let head = Block::new(1_007);
    let graph = ours.metagraph(NETUID).await.unwrap();
    assert_eq!(graph.block, head);
    assert_eq!(graph.neuron(Uid::new(3)).unwrap().stake_rao, 0, "staked after that block");
    assert_eq!(ours.metagraph_at(NETUID, graph.block).await, Ok(graph));
    assert_eq!(ours.weights(NETUID, uid).await, Ok(vec![]), "the row is not finalized yet");
    assert_eq!(ours.last_update(NETUID, uid).await, Ok(Block::new(0)));
    let pending = ours.pending_server_emission(NETUID).await;
    assert_eq!(pending, Ok(410 * 7), "seven blocks' emission, not ten");
    assert_eq!(pending, ours.pending_server_emission_at(NETUID, head).await);
    // Once the tip's block is finalized the head has its row, under that block's runtime, which
    // this client refuses.
    fake.advance(2);
    assert_eq!(ours.weights(NETUID, uid).await, Ok(vec![]), "1,009");
    fake.advance(1);
    let refused = ClientError::RuntimeMismatch { got: 498, item: "Weights" };
    assert_eq!(ours.weights(NETUID, uid).await, Err(refused.clone()));
    assert_eq!(ours.metagraph(NETUID).await.map(|_| ()), Err(refused));
}

#[tokio::test]
async fn last_update_at_reads_the_block_it_names() {
    let fake = chain(ConsensusMode::Null, false);
    let (ours, uid) = (fake.client(hot(2)), Uid::new(1));
    fake.advance(5);
    ours.set_weights(NETUID, &row(ConsensusMode::Null)).await.unwrap();
    fake.advance(295);
    assert_eq!(ours.last_update_at(NETUID, uid, Block::new(1_004)).await, Ok(Block::new(0)));
    assert_eq!(ours.last_update_at(NETUID, uid, Block::new(1_005)).await, Ok(Block::new(1_005)));
    // The live client reads it from the node itself (it asks for the tip), never the archive:
    // behind the node's horizon it fails, where a read that goes to the archive is served.
    fake.keep_blocks(128).with_archive();
    assert_eq!(ours.head().await.unwrap().block, Block::new(1_300));
    let pruned = Block::new(1_171);
    assert!(ours.weights_at(NETUID, uid, pruned).await.is_ok(), "the archive holds it");
    assert_eq!(ours.last_update_at(NETUID, uid, pruned).await, Err(ClientError::Unavailable));
    assert_eq!(ours.last_update_at(NETUID, uid, Block::new(1_172)).await, Ok(Block::new(1_005)));
    // The rate limit is judged at the tip: with the tip back under a runtime the client reads
    // and the finalized head still under one it refuses, it is the tip's runtime that counts.
    fake.set_finality_lag(3);
    fake.upgrade(Runtime { spec_version: 498 }, Some("Weights"));
    fake.advance(2);
    fake.upgrade(Runtime { spec_version: 499 }, None);
    fake.advance(1);
    let refused = ClientError::RuntimeMismatch { got: 498, item: "Weights" };
    assert_eq!(ours.head().await, Err(refused.clone()), "the finalized head, 1,300");
    assert_eq!(ours.last_update(NETUID, uid).await, Err(refused.clone()));
    assert_eq!(rate_limit_open(&ours, NETUID, uid).await, Ok(()));
    assert_eq!(ours.last_update_at(NETUID, uid, Block::new(1_301)).await, Err(refused));
}

#[tokio::test]
async fn a_lagging_head_reads_the_settings_and_the_graph_it_had() {
    // Codex pass 2: with the finalized head behind the fake's first block, or behind a change,
    // the head's reads gave the tip's settings, graph, pool and drand lag.
    let fake = chain(ConsensusMode::Yuma, false);
    let ours = fake.client(hot(2));
    fake.set_finality_lag(3);
    let before = ours.subnet(NETUID).await.unwrap();
    let round = ours.drand_round().await.unwrap();
    // All at the fake's first block, 1,000, with the head at 997.
    fake.set_mode(ConsensusMode::Null, true);
    fake.set_rate_limit(100);
    fake.set_reveal_period(2);
    fake.set_tempo(20);
    fake.set_drand_lag(50);
    fake.set_stake(Uid::new(3), 77);
    fake.set_owner_hotkey(Some(hot(4)));
    fake.set_moving_price(7);
    fake.upgrade(Runtime { spec_version: 498 }, Some("Weights"));
    assert_eq!(ours.head().await.unwrap().block, Block::new(997));
    assert_eq!(ours.subnet(NETUID).await, Ok(before), "mode, commit-reveal, limit, period, tempo");
    assert_eq!(ours.drand_round().await, Ok(round), "the lag of that block");
    let graph = ours.metagraph(NETUID).await.unwrap();
    assert_eq!((graph.neuron(Uid::new(3)).unwrap().stake_rao, graph.owner_hotkey), (0, None));
    assert_eq!(ours.pending_server_emission(NETUID).await, Ok(0), "not 997 blocks of emission");
    let price = ours.moving_price_at(NETUID, Block::new(999)).await;
    assert_eq!(price, Ok(sn46_chain::fake::ONE_TAO_PER_ALPHA));
    // The reads at a block agree, before the change and at it.
    assert_eq!(ours.subnet_at(NETUID, Block::new(999)).await, Ok(before));
    assert_eq!(ours.drand_round_at(Block::new(997)).await, Ok(round));
    let refused = ClientError::RuntimeMismatch { got: 498, item: "Weights" };
    assert_eq!(ours.subnet_at(NETUID, Block::new(1_000)).await, Err(refused));
    // Once finalized, under a runtime the client reads, the head has them.
    fake.upgrade(Runtime { spec_version: 499 }, None);
    fake.advance(3);
    let now = ours.subnet(NETUID).await.unwrap();
    assert_eq!((now.mode, now.commit_reveal), (ConsensusMode::Null, true));
    assert_eq!((now.weights_rate_limit, now.reveal_period_epochs, now.tempo), (100, 2, 20));
    assert_eq!(ours.metagraph(NETUID).await.unwrap().owner_hotkey, Some(hot(4)));
    assert!(ours.drand_round().await.unwrap() < round, "fifty rounds behind now");
}
