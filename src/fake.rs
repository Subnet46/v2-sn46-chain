//! An in-memory chain with the rules experiments B and P observed on spec 497 (see the crate
//! docs). One subnet, a fixed set of neurons, blocks advanced by the test. Each client signs as
//! one hotkey; clients made from one `FakeChain` share its state.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use sn46_types::epoch::{ConsensusMode, WeightRow};
use sn46_types::ids::{Block, Coldkey, Hotkey, Netuid, Uid};

use crate::live::RECENT_BLOCKS;
use crate::{
    ChainClient, ClientError, Head, Landed, Metagraph, Neuron, Refusal, Runtime, SubnetParams,
    row_lists,
};

/// Milliseconds per block of the fast local image (experiment P: about 0.31 s).
pub const BLOCK_MILLIS: u64 = 310;
/// Drand quicknet period.
pub const DRAND_PERIOD_MILLIS: u64 = 3_000;
/// The fake's block 0 in Unix milliseconds: a real-looking time after quicknet's genesis, so the
/// rounds quicknet has published by a block's timestamp mean something (Codex pass 2).
pub const CLOCK_BASE_MILLIS: u64 = 1_800_000_000_000;
/// The most blocks one `advance` call walks, so a test cannot spin for ever.
pub const ADVANCE_MAX: u64 = 1_000_000;
/// The fake's `SubnetMovingPrice` until a test sets another: one TAO per alpha, as I96F32 bits.
pub const ONE_TAO_PER_ALPHA: u128 = 1 << 32;

/// What a reveal did at an epoch boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// `TimelockedWeightsRevealed`: the commit was opened and stored.
    Revealed { uid: Uid },
    /// `WeightsSet`: a row was stored, plain or revealed.
    WeightsSet { uid: Uid },
}

#[derive(Debug, Clone)]
struct Commit {
    uid: Uid,
    row: Vec<(Uid, u16)>,
    round: u64,
    /// Epoch boundaries this commit has already missed.
    missed: u8,
}

/// One UID's stored rows as (block, row), oldest first.
type RowHistory = Vec<(u64, Vec<(Uid, u16)>)>;

/// The neurons and the owner hotkey from a block on (`set_stake`, `set_owner_hotkey`).
type Snapshot = (u64, Vec<Neuron>, Option<Hotkey>);

/// A runtime from a block on, and the item it changed if it changed one the client uses.
type Upgrade = (u64, Runtime, Option<&'static str>);

#[derive(Debug)]
struct State {
    /// The runtime until the first upgrade.
    runtime: Runtime,
    /// Every upgrade, oldest first.
    upgrades: Vec<Upgrade>,
    block: u64,
    params: SubnetParams,
    owner_coldkey: Coldkey,
    owner_hotkey: Option<Hotkey>,
    neurons: Vec<Neuron>,
    /// Every change of the neurons or the owner hotkey, oldest first, so `metagraph_at` an earlier
    /// block reads what was true then (Codex pass 1).
    snapshots: Vec<Snapshot>,
    weights: BTreeMap<Uid, Vec<(Uid, u16)>>,
    /// Every row stored, per UID, as (block, row), oldest first.
    rows: BTreeMap<Uid, RowHistory>,
    /// `LastUpdate`: every block a UID's write counted at, oldest first.
    last_update: BTreeMap<Uid, Vec<u64>>,
    commits: Vec<Commit>,
    /// Drand rounds the chain lags behind real time (its off-chain worker), from each block on,
    /// as (block, rounds), oldest first.
    drand_lags: Vec<(u64, u64)>,
    /// Blocks the finalized head lags the tip (`head` reads finalized, `tip` the best block).
    finality_lag: u64,
    /// Every epoch block so far, oldest first.
    epochs: Vec<u64>,
    /// The subnet's settings (tempo, mode, commit-reveal, rate limit, reveal period) from each
    /// block on, oldest first: a read at an earlier block sees those it had then, not the tip's.
    settings: Vec<(u64, SubnetParams)>,
    /// Blocks the next due epoch is held back (the per-block epoch cap).
    defer: u64,
    pending_server_emission: u64,
    /// `SubnetMovingPrice` bits (I96F32) from each block on, as (block, bits), oldest first.
    moving_price: Vec<(u64, u128)>,
    /// `TotalHotkeyAlpha` per hotkey: every change, as (block, total), oldest first.
    alpha: BTreeMap<Hotkey, Vec<(u64, u64)>>,
    /// Rao added to the miners' pool per block.
    emission_per_block: u64,
    /// What each epoch paid every UID as miner incentive (`IncentiveAlphaEmittedToMiners`),
    /// UID-indexed, by epoch block.
    emissions: BTreeMap<u64, Vec<u64>>,
    /// Rao each epoch pays the staked neurons, pro rata to stake (the validator slot).
    dividend_per_epoch: u64,
    events: BTreeMap<u64, Vec<Event>>,
    /// The row stored for a hotkey at the end of a block whose reveal opened one of its commits.
    revealed: BTreeMap<(u64, Uid), Vec<(Uid, u16)>>,
    /// Blocks after its epoch that a boundary's reveals land: 0 as on experiment P's chain (stored
    /// before the epoch pays), 1 as on the DO localnet (1 Dec: the epoch pays by the old row).
    reveal_lag: u64,
    /// Opened commits waiting for their reveal block, as (block, commit).
    due_reveals: Vec<(u64, Commit)>,
    available: bool,
    /// Finney (5 Dec): a write inside the rate limit fails as an outage, not `TooFast`.
    unclean_rate_limit: bool,
    /// The next this many writes land but answer `Unavailable` (a lost finalization watch).
    lost_outcomes: u32,
    /// The next this many head reads of `Weights` answer from a node one write behind (finney's
    /// load-balanced entrypoint, 5 Dec): the row before the last write.
    stale_weight_reads: u32,
    /// Blocks behind the finalized head the node still holds state for (`keep_blocks`); `None`
    /// keeps everything.
    kept_blocks: Option<u64>,
    /// Whether an archive node is configured (`with_archive`).
    archive: bool,
}

/// The shared chain; make a client per signing hotkey with [`FakeChain::client`].
#[derive(Debug, Clone)]
pub struct FakeChain {
    state: Arc<Mutex<State>>,
}

/// One hotkey's view of the fake chain.
#[derive(Debug, Clone)]
pub struct FakeClient {
    state: Arc<Mutex<State>>,
    signer: Hotkey,
    /// The highest finalized head this client has read, as `LiveChain` keeps it: a block's age,
    /// and so the node asked for it, is counted from there, not from where the chain is.
    seen_head: Arc<AtomicU64>,
}

/// How to build a fake subnet.
#[derive(Debug, Clone)]
pub struct FakeSubnet {
    pub runtime: Runtime,
    pub params: SubnetParams,
    pub owner_coldkey: Coldkey,
    pub neurons: Vec<Neuron>,
    pub emission_per_block: u64,
}

fn lock(state: &Mutex<State>) -> std::sync::MutexGuard<'_, State> {
    // A panicking test thread must not turn every later call into a second panic.
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl FakeChain {
    pub fn new(mut subnet: FakeSubnet) -> Self {
        subnet.neurons.sort_unstable_by_key(|n| n.uid);
        debug_assert!(subnet.neurons.len() <= crate::NEURONS_MAX);
        let block = subnet.params.last_epoch_block.get();
        let state = State {
            runtime: subnet.runtime,
            upgrades: Vec::new(),
            block,
            params: subnet.params,
            owner_coldkey: subnet.owner_coldkey,
            owner_hotkey: None,
            // Each history starts at block 0, before the fake's first block: a change made at
            // that block does not reach the blocks a lagging finalized head still reads.
            snapshots: vec![(0, subnet.neurons.clone(), None)],
            neurons: subnet.neurons,
            weights: BTreeMap::new(),
            rows: BTreeMap::new(),
            last_update: BTreeMap::new(),
            commits: Vec::new(),
            drand_lags: vec![(0, 1)],
            finality_lag: 0,
            epochs: vec![block],
            settings: vec![(0, subnet.params)],
            defer: 0,
            pending_server_emission: 0,
            moving_price: vec![(0, ONE_TAO_PER_ALPHA)],
            alpha: BTreeMap::new(),
            emission_per_block: subnet.emission_per_block,
            emissions: BTreeMap::new(),
            dividend_per_epoch: 0,
            events: BTreeMap::new(),
            revealed: BTreeMap::new(),
            reveal_lag: 0,
            due_reveals: Vec::new(),
            available: true,
            unclean_rate_limit: false,
            lost_outcomes: 0,
            stale_weight_reads: 0,
            kept_blocks: None,
            archive: false,
        };
        Self { state: Arc::new(Mutex::new(state)) }
    }

    pub fn client(&self, signer: Hotkey) -> FakeClient {
        // The live client reads the head when it connects.
        let seen_head = Arc::new(AtomicU64::new(finalized(&lock(&self.state))));
        FakeClient { state: Arc::clone(&self.state), signer, seen_head }
    }

    /// Walk `blocks` blocks, running every epoch boundary on the way.
    pub fn advance(&self, blocks: u64) {
        debug_assert!(blocks <= ADVANCE_MAX, "a test advanced the fake too far");
        let mut s = lock(&self.state);
        for _ in 0..blocks.min(ADVANCE_MAX) {
            s.block = s.block.saturating_add(1);
            s.pending_server_emission =
                s.pending_server_emission.saturating_add(s.emission_per_block);
            if crate::next_boundary(s.params.last_epoch_block.get(), s.params.tempo) <= s.block {
                if s.defer > 0 {
                    s.defer = s.defer.saturating_sub(1);
                } else {
                    run_epoch(&mut s);
                }
            }
            apply_due_reveals(&mut s);
        }
    }

    /// Blocks until the next epoch boundary (1 when the next block is one).
    pub fn blocks_to_epoch(&self) -> u64 {
        let s = lock(&self.state);
        crate::blocks_to_boundary(s.block, s.params.last_epoch_block.get(), s.params.tempo)
    }

    pub fn events_at(&self, block: Block) -> Vec<Event> {
        lock(&self.state).events.get(&block.get()).cloned().unwrap_or_default()
    }

    /// The row Yuma pays for `uid` now: `None` when it has none or it is past the cutoff.
    pub fn counted_row(&self, uid: Uid) -> Option<Vec<(Uid, u16)>> {
        let s = lock(&self.state);
        let updated = updated_by(&s, uid, s.block)?;
        let age = s.block.saturating_sub(updated);
        if s.params.mode == ConsensusMode::Yuma && age > s.params.activity_cutoff_blocks {
            return None;
        }
        s.weights.get(&uid).cloned()
    }

    pub fn set_mode(&self, mode: ConsensusMode, commit_reveal: bool) {
        let mut s = lock(&self.state);
        s.params.mode = mode;
        s.params.commit_reveal = commit_reveal;
        note_settings(&mut s);
    }
    pub fn set_rate_limit(&self, blocks: u64) {
        let mut s = lock(&self.state);
        s.params.weights_rate_limit = blocks;
        note_settings(&mut s);
    }
    pub fn set_available(&self, available: bool) {
        lock(&self.state).available = available;
    }
    /// A write inside the rate limit answers `Unavailable` instead of `TooFast`, as finney did.
    pub fn set_unclean_rate_limit(&self, unclean: bool) {
        lock(&self.state).unclean_rate_limit = unclean;
    }
    /// The next `writes` plain writes land, then answer `Unavailable`.
    pub fn lose_write_outcomes(&self, writes: u32) {
        lock(&self.state).lost_outcomes = writes;
    }
    /// The next `reads` head reads of `Weights` answer the row before the last write.
    pub fn stale_weight_reads(&self, reads: u32) {
        lock(&self.state).stale_weight_reads = reads;
    }
    /// The node prunes: it holds state for `blocks` blocks behind the finalized head, and a read
    /// at an older block fails as the live client's does against such a node, `Unavailable`.
    pub fn keep_blocks(&self, blocks: u64) -> &Self {
        lock(&self.state).kept_blocks = Some(blocks);
        self
    }
    /// An archive node that holds every block, asked as the live client asks its own: only for
    /// blocks more than `RECENT_BLOCKS` behind the finalized head the client last read. A node
    /// that keeps fewer than that still fails the reads in between, and so does a read by a
    /// client whose last head is old: it still takes the block for recent.
    pub fn with_archive(&self) -> &Self {
        lock(&self.state).archive = true;
        self
    }
    /// A runtime upgrade to `runtime` from the current block on, changing `changed` among the
    /// items the client uses. Earlier blocks keep the runtime they had.
    pub fn upgrade(&self, runtime: Runtime, changed: Option<&'static str>) {
        let mut s = lock(&self.state);
        let block = s.block;
        s.upgrades.retain(|(at, _, _)| *at != block);
        s.upgrades.push((block, runtime, changed));
    }
    /// How many drand rounds the chain's store lags behind real time.
    pub fn set_drand_lag(&self, rounds: u64) {
        let mut s = lock(&self.state);
        let block = s.block;
        s.drand_lags.retain(|(at, _)| *at != block);
        s.drand_lags.push((block, rounds));
    }
    /// Hold the next due epoch back by `blocks` (the per-block epoch cap, experiment P).
    pub fn defer_next_epoch(&self, blocks: u64) {
        lock(&self.state).defer = blocks;
    }
    /// A new tempo from the current block (the owner's call).
    pub fn set_tempo(&self, tempo: u16) {
        let mut s = lock(&self.state);
        s.params.tempo = tempo;
        note_settings(&mut s);
    }
    /// `RevealPeriodEpochs`.
    pub fn set_reveal_period(&self, epochs: u64) {
        let mut s = lock(&self.state);
        s.params.reveal_period_epochs = epochs;
        note_settings(&mut s);
    }
    /// How many blocks after its epoch a boundary's reveals land.
    pub fn set_reveal_lag(&self, blocks: u64) {
        lock(&self.state).reveal_lag = blocks;
    }
    /// How many blocks the finalized head lags the tip.
    pub fn set_finality_lag(&self, blocks: u64) {
        lock(&self.state).finality_lag = blocks;
    }
    /// Rao each epoch pays as stake dividends to every staked neuron, pro rata to stake, into
    /// `TotalHotkeyAlpha` (under Null every staked UID receives them, experiment B).
    pub fn set_dividend_per_epoch(&self, rao: u64) {
        lock(&self.state).dividend_per_epoch = rao;
    }
    /// `SubnetOwnerHotkey` from now on.
    pub fn set_owner_hotkey(&self, hotkey: Option<Hotkey>) {
        let mut s = lock(&self.state);
        s.owner_hotkey = hotkey;
        snapshot(&mut s);
    }
    /// `SubnetMovingPrice` from now on, as I96F32 bits (TAO per alpha times 2^32).
    pub fn set_moving_price(&self, bits: u128) {
        let mut s = lock(&self.state);
        let block = s.block;
        s.moving_price.retain(|(at, _)| *at != block);
        s.moving_price.push((block, bits));
    }
    /// The alpha staked on `uid`'s hotkey from now on.
    pub fn set_stake(&self, uid: Uid, rao: u64) {
        let mut s = lock(&self.state);
        if let Some(neuron) = s.neurons.iter_mut().find(|n| n.uid == uid) {
            neuron.stake_rao = rao;
        }
        snapshot(&mut s);
    }
}

/// Records the subnet's settings as they are from the current block on.
fn note_settings(s: &mut State) {
    let (block, params) = (s.block, s.params);
    s.settings.retain(|(at, _)| *at != block);
    s.settings.push((block, params));
}

/// Records the neurons and the owner hotkey as they are from the current block on.
fn snapshot(s: &mut State) {
    let (block, neurons, owner) = (s.block, s.neurons.clone(), s.owner_hotkey);
    s.snapshots.retain(|(at, _, _)| *at != block);
    s.snapshots.push((block, neurons, owner));
}

fn timestamp_of(block: u64) -> u64 {
    CLOCK_BASE_MILLIS.saturating_add(block.saturating_mul(BLOCK_MILLIS))
}

/// The newest round the chain had stored at `block`: what quicknet had published by then, less
/// the chain's lag.
fn drand_round_at(s: &State, block: u64) -> u64 {
    let lag = s.drand_lags.iter().rev().find(|(at, _)| *at <= block).map_or(0, |(_, lag)| *lag);
    crate::reveal::published_round(timestamp_of(block)).saturating_sub(lag)
}

fn finalized(s: &State) -> u64 {
    s.block.saturating_sub(s.finality_lag)
}

/// The runtime of `block` and the item it changed, if any.
fn runtime_at(s: &State, block: u64) -> (Runtime, Option<&'static str>) {
    let then = s.upgrades.iter().rev().find(|(at, _, _)| *at <= block);
    then.map_or((s.runtime, None), |(_, runtime, changed)| (*runtime, *changed))
}

/// What a read or write at `block` meets first: a node out of reach, or a runtime that changed
/// an item the client uses (as `LiveChain::fit` refuses every block of such a runtime, and only
/// those).
fn gate(s: &State, block: u64) -> Result<(), ClientError> {
    if !s.available {
        return Err(ClientError::Unavailable);
    }
    let (runtime, changed) = runtime_at(s, block);
    changed.map_or(Ok(()), |item| {
        Err(ClientError::RuntimeMismatch { got: runtime.spec_version, item })
    })
}

/// Whether the node the client would ask still holds the state at `block`: the archive when
/// there is one and the block is old against `seen_head`, the highest head the client has read
/// (`LiveChain::reader`), else the node itself.
fn held(s: &State, block: u64, seen_head: u64) -> Result<(), ClientError> {
    if s.archive && block.saturating_add(RECENT_BLOCKS) < seen_head {
        return Ok(());
    }
    held_by_node(s, block)
}

/// Whether the node itself still holds the state at `block`: it prunes behind the head the chain
/// is at.
fn held_by_node(s: &State, block: u64) -> Result<(), ClientError> {
    match s.kept_blocks {
        Some(kept) if block.saturating_add(kept) < finalized(s) => Err(ClientError::Unavailable),
        _ => Ok(()),
    }
}

/// Every UID of a row is a registered neuron (the runtime's `UidVecContainInvalidOne` check).
fn registered(s: &State, row: &[(Uid, u16)]) -> bool {
    row.iter().all(|(uid, _)| s.neurons.iter().any(|n| n.uid == *uid))
}

/// The row the epoch pays by: under Null the stake leader's; under Yuma, standing in for consensus,
/// the row of the permit holder with the most stake whose row is inside the activity cutoff. A
/// fake simplification: the live chain clips rows to stake-weighted consensus (experiment B).
fn counting_row(s: &State) -> Option<Vec<(Uid, u16)>> {
    let graph = metagraph_of(s);
    let uid = match s.params.mode {
        ConsensusMode::Null => graph.stake_leader()?,
        ConsensusMode::Yuma => {
            let fresh = |n: &&Neuron| {
                updated_by(s, n.uid, s.block)
                    .is_some_and(|at| s.block.saturating_sub(at) <= s.params.activity_cutoff_blocks)
            };
            let permitted = graph.neurons.iter().filter(|n| n.validator_permit).filter(fresh);
            permitted.max_by_key(|n| (n.stake_rao, std::cmp::Reverse(n.uid)))?.uid
        }
    };
    // The chain drops a validator's weight on its own UID, except the subnet owner hotkey's, which
    // it keeps (and burns, being the owner's): experiment B, `null_winner_shares`.
    let own = graph.neuron(uid).map(|n| n.hotkey);
    let keeps_self = own.is_some_and(|hotkey| graph.is_owner_hotkey(&hotkey));
    let row = s.weights.get(&uid)?;
    Some(row.iter().copied().filter(|(target, _)| *target != uid || keeps_self).collect())
}

/// Pays the miners' pool by the counting row as the chain does (`apportion_units`: prefix floors
/// in UID order, so the whole pool is paid), records it as the epoch's per-UID incentive (the
/// `IncentiveAlphaEmittedToMiners` event) and adds it to `TotalHotkeyAlpha`, except for a UID of
/// the owner's coldkey or the owner hotkey, which is burned (experiment B, `get_owner_hotkeys`).
fn pay_pool(s: &mut State, block: u64) {
    let pool = s.pending_server_emission;
    let width = s.neurons.last().map_or(0, |n| usize::from(n.uid.get()).saturating_add(1));
    let mut emissions = vec![0u64; width];
    let mut row = counting_row(s).unwrap_or_default();
    let mut sum = row.iter().fold(0u128, |sum, (_, w)| sum.saturating_add(u128::from(*w)));
    // Null with no weight left (no row, an all-zero row, or only a masked self-weight) pays every
    // registered UID equally (`apportion_equal_units`, experiment B), which is the same prefix
    // split over a row of ones.
    if sum == 0 && s.params.mode == ConsensusMode::Null {
        row = s.neurons.iter().map(|n| (n.uid, 1)).collect();
        sum = u128::try_from(row.len()).unwrap_or(0);
    }
    let (mut prefix, mut allocated) = (0u128, 0u64);
    for (uid, weight) in row.iter().filter(|_| sum > 0) {
        prefix = prefix.saturating_add(u128::from(*weight));
        let through = prefix.saturating_mul(u128::from(pool)).checked_div(sum).unwrap_or(0);
        let through = u64::try_from(through).unwrap_or(pool);
        if let Some(slot) = emissions.get_mut(usize::from(uid.get())) {
            *slot = through.saturating_sub(allocated);
        }
        allocated = through;
    }
    debug_assert!(allocated <= pool, "no row pays more than the pool");
    for neuron in s.neurons.clone() {
        let paid = emissions.get(usize::from(neuron.uid.get())).copied().unwrap_or(0);
        let owners = neuron.coldkey == s.owner_coldkey || s.owner_hotkey == Some(neuron.hotkey);
        if paid > 0 && !owners {
            add_alpha(s, neuron.hotkey, block, paid);
        }
    }
    s.emissions.insert(block, emissions);
}

/// The validator slot: `dividend_per_epoch` to every staked neuron, pro rata to its stake.
fn pay_dividends(s: &mut State, block: u64) {
    let total = s.neurons.iter().fold(0u128, |sum, n| sum.saturating_add(u128::from(n.stake_rao)));
    let budget = u128::from(s.dividend_per_epoch);
    for neuron in s.neurons.clone() {
        let share = budget.saturating_mul(u128::from(neuron.stake_rao)).checked_div(total);
        let share = u64::try_from(share.unwrap_or(0)).unwrap_or(0);
        if share > 0 {
            add_alpha(s, neuron.hotkey, block, share);
        }
    }
}

fn add_alpha(s: &mut State, hotkey: Hotkey, block: u64, rao: u64) {
    let history = s.alpha.entry(hotkey).or_default();
    let before = history.last().map_or(0, |(_, total)| *total);
    history.push((block, before.saturating_add(rao)));
}

/// `LastUpdate` of `uid` as of `block`: its last write by then, if any.
fn updated_by(s: &State, uid: Uid, block: u64) -> Option<u64> {
    s.last_update.get(&uid)?.iter().rev().find(|at| **at <= block).copied()
}

/// The rows `uid` had stored by `block`, oldest first.
fn rows_by(s: &State, uid: Uid, block: u64) -> &[(u64, Vec<(Uid, u16)>)] {
    let history = s.rows.get(&uid).map_or(&[][..], Vec::as_slice);
    let until = history.partition_point(|(at, _)| *at <= block);
    history.get(..until).unwrap_or(&[])
}

/// What had collected for the miners at `block`: every block's emission since the last epoch.
fn pending_at(s: &State, block: u64) -> u64 {
    // A block before the fake's first epoch has collected nothing the fake knows of: not every
    // block since genesis.
    let last = s.epochs.iter().rev().find(|e| **e <= block).or(s.epochs.first());
    s.emission_per_block.saturating_mul(block.saturating_sub(last.copied().unwrap_or(block)))
}

/// The metagraph as of `block`: the neurons and owner hotkey as the last change at or before it
/// left them (Codex pass 1).
fn metagraph_at(s: &State, block: u64) -> Metagraph {
    let then = s.snapshots.iter().rev().find(|(at, _, _)| *at <= block);
    let (_, neurons, owner_hotkey) = then.cloned().unwrap_or_default();
    Metagraph { block: Block::new(block), neurons, owner_hotkey, ..metagraph_of(s) }
}

/// Stores `row` as `uid`'s, remembering when.
fn store_row(s: &mut State, uid: Uid, row: Vec<(Uid, u16)>, block: u64) {
    s.weights.insert(uid, row.clone());
    s.rows.entry(uid).or_default().push((block, row));
}

fn run_epoch(s: &mut State) {
    let block = s.block;
    s.params.last_epoch_block = Block::new(block);
    s.epochs.push(block);
    // The runtime opens commits with its own block's drand state; finality lag only changes what
    // clients read (Codex pass 3).
    let stored_round = drand_round_at(s, block);
    let mut kept = Vec::new();
    for mut commit in std::mem::take(&mut s.commits) {
        // A commit that already missed its boundary is cleaned at the next one with no event,
        // even if its round has arrived since (experiment B).
        if commit.missed > 0 {
            continue;
        }
        // Opened but naming an unregistered UID: dropped with no event (Codex pass 4).
        if commit.round <= stored_round && !registered(s, &commit.row) {
            continue;
        }
        if commit.round <= stored_round {
            let at = block.saturating_add(s.reveal_lag);
            s.due_reveals.push((at, commit));
        } else {
            // Not decryptable yet: kept for one more epoch, then cleaned with no event.
            commit.missed = 1;
            kept.push(commit);
        }
    }
    s.commits = kept;
    // With no lag the boundary's reveals are stored before it pays (experiment P): a row revealed
    // here is the row this epoch pays by (signer Codex pass 1). With a lag they land later and
    // this epoch pays by the old row.
    apply_due_reveals(s);
    pay_pool(s, block);
    pay_dividends(s, block);
    s.pending_server_emission = 0;
}

/// Stores the reveals due at the current block.
fn apply_due_reveals(s: &mut State) {
    let block = s.block;
    let (due, later): (Vec<_>, Vec<_>) =
        std::mem::take(&mut s.due_reveals).into_iter().partition(|(at, _)| *at <= block);
    s.due_reveals = later;
    for (_, commit) in due {
        store_row(s, commit.uid, commit.row.clone(), block);
        s.revealed.insert((block, commit.uid), commit.row.clone());
        s.last_update.entry(commit.uid).or_default().push(block);
        let events = s.events.entry(block).or_default();
        events.push(Event::Revealed { uid: commit.uid });
        events.push(Event::WeightsSet { uid: commit.uid });
    }
}

impl FakeClient {
    /// A read at the finalized head, as the live client's reads without a block are: `f` is
    /// given that block and answers with the state as of it, never the tip's, which may already
    /// be under a runtime this read was not checked against.
    fn read<T>(
        &self,
        f: impl FnOnce(&State, u64) -> Result<T, ClientError>,
    ) -> Result<T, ClientError> {
        let s = lock(&self.state);
        self.head_gate(&s)?;
        f(&s, finalized(&s))
    }

    /// What a read or write at the finalized head meets first. A node that answers shows the
    /// client its head, as every such read of `LiveChain` goes through its head watch.
    fn head_gate(&self, s: &State) -> Result<(), ClientError> {
        if s.available {
            self.seen_head.fetch_max(finalized(s), Ordering::Relaxed);
        }
        gate(s, finalized(s))
    }

    /// A read of the state at `block`, which the node must still hold, under that block's
    /// runtime. No read of the head: it does not move what the client takes for recent.
    fn read_at<T>(
        &self,
        block: Block,
        f: impl FnOnce(&State) -> Result<T, ClientError>,
    ) -> Result<T, ClientError> {
        let s = lock(&self.state);
        held(&s, block.get(), self.seen_head.load(Ordering::Relaxed))?;
        gate(&s, block.get())?;
        f(&s)
    }

    fn signer_uid(s: &State, signer: &Hotkey) -> Result<Uid, ClientError> {
        s.neurons.iter().find(|n| n.hotkey == *signer).map(|n| n.uid).ok_or(ClientError::NoNeuron)
    }

    /// The checks subtensor runs before a row from `uid` is accepted, plain or committed.
    fn admit(s: &State, uid: Uid) -> Result<(), ClientError> {
        let last = updated_by(s, uid, s.block);
        let limit = s.params.weights_rate_limit;
        if last.is_some_and(|at| s.block.saturating_sub(at) < limit) {
            return Err(ClientError::Refused(Refusal::TooFast));
        }
        if s.params.mode == ConsensusMode::Null {
            let graph = metagraph_of(s);
            if graph.stake_leader() != Some(uid) {
                return Err(ClientError::Refused(Refusal::NotPermitted));
            }
        }
        // Under Yuma a row needs a validator permit (Codex pass 3).
        let permitted = s.neurons.iter().any(|n| n.uid == uid && n.validator_permit);
        if s.params.mode == ConsensusMode::Yuma && !permitted {
            let name = "SubtensorModule.NeuronNoValidatorPermit".to_owned();
            return Err(ClientError::Refused(Refusal::Module(name)));
        }
        Ok(())
    }
}

/// The subnet's settings as of `block`: its tempo then and its last epoch by then.
fn params_at(s: &State, netuid: Netuid, block: u64) -> Result<SubnetParams, ClientError> {
    if netuid != s.params.netuid {
        return Err(ClientError::NoSubnet);
    }
    let last = s.epochs.iter().rev().find(|e| **e <= block).copied().unwrap_or(0);
    let then = s.settings.iter().rev().find(|(at, _)| *at <= block).map_or(s.params, |t| t.1);
    Ok(SubnetParams { last_epoch_block: Block::new(last), ..then })
}

fn metagraph_of(s: &State) -> Metagraph {
    Metagraph {
        netuid: s.params.netuid,
        block: Block::new(s.block),
        owner_coldkey: s.owner_coldkey,
        owner_hotkey: s.owner_hotkey,
        neurons: s.neurons.clone(),
    }
}

impl ChainClient for FakeClient {
    async fn runtime(&self) -> Result<Runtime, ClientError> {
        self.read(|s, head| Ok(runtime_at(s, head).0))
    }
    async fn head(&self) -> Result<Head, ClientError> {
        self.read(|_, head| Ok(Head { block: Block::new(head), timestamp_ms: timestamp_of(head) }))
    }
    async fn subnet(&self, netuid: Netuid) -> Result<SubnetParams, ClientError> {
        self.read(|s, head| params_at(s, netuid, head))
    }
    async fn subnet_at(&self, netuid: Netuid, block: Block) -> Result<SubnetParams, ClientError> {
        self.read_at(block, |s| params_at(s, netuid, block.get()))
    }
    async fn metagraph(&self, netuid: Netuid) -> Result<Metagraph, ClientError> {
        self.read(|s, head| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            Ok(metagraph_at(s, head))
        })
    }
    async fn weights(&self, netuid: Netuid, uid: Uid) -> Result<Vec<(Uid, u16)>, ClientError> {
        let mut s = lock(&self.state);
        self.head_gate(&s)?;
        if netuid != s.params.netuid {
            return Err(ClientError::NoSubnet);
        }
        // The rows the finalized head holds: a write is read here once it is finalized.
        let stale = s.stale_weight_reads > 0;
        s.stale_weight_reads = s.stale_weight_reads.saturating_sub(1);
        let history = rows_by(&s, uid, finalized(&s));
        let read = history.len().checked_sub(if stale { 2 } else { 1 });
        Ok(read.and_then(|i| history.get(i)).map(|(_, row)| row.clone()).unwrap_or_default())
    }
    async fn pending_server_emission(&self, netuid: Netuid) -> Result<u64, ClientError> {
        self.read(|s, head| {
            if netuid == s.params.netuid {
                Ok(pending_at(s, head))
            } else {
                Err(ClientError::NoSubnet)
            }
        })
    }
    async fn drand_round(&self) -> Result<u64, ClientError> {
        self.read(|s, head| Ok(drand_round_at(s, head)))
    }
    async fn set_weights(&self, netuid: Netuid, row: &WeightRow) -> Result<Landed, ClientError> {
        let mut s = lock(&self.state);
        self.head_gate(&s)?;
        if netuid != s.params.netuid {
            return Err(ClientError::NoSubnet);
        }
        let uid = Self::signer_uid(&s, &self.signer)?;
        if s.params.commit_reveal {
            return Err(ClientError::Refused(Refusal::NotPermitted));
        }
        match Self::admit(&s, uid) {
            Err(ClientError::Refused(Refusal::TooFast)) if s.unclean_rate_limit => {
                return Err(ClientError::Unavailable);
            }
            other => other?,
        }
        if !registered(&s, &row.stored()) {
            let name = "SubtensorModule.UidVecContainInvalidOne".to_owned();
            return Err(ClientError::Refused(Refusal::Module(name)));
        }
        let (uids, weights) = row_lists(row);
        debug_assert_eq!(uids.len(), weights.len());
        let block = s.block;
        store_row(&mut s, uid, row.stored(), block);
        s.last_update.entry(uid).or_default().push(block);
        s.events.entry(block).or_default().push(Event::WeightsSet { uid });
        if s.lost_outcomes > 0 {
            s.lost_outcomes = s.lost_outcomes.saturating_sub(1);
            return Err(ClientError::Unavailable);
        }
        Ok(Landed { block: Block::new(block) })
    }
    async fn drand_round_at(&self, block: Block) -> Result<u64, ClientError> {
        self.read_at(block, |s| Ok(drand_round_at(s, block.get())))
    }

    async fn tip(&self) -> Result<Head, ClientError> {
        // The best block, under its own runtime: an upgrade is met here before it is finalized.
        // No read of the finalized head.
        let s = lock(&self.state);
        gate(&s, s.block)?;
        Ok(Head { block: Block::new(s.block), timestamp_ms: timestamp_of(s.block) })
    }

    async fn last_epoch_at(&self, netuid: Netuid, block: Block) -> Result<Block, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            let last = s.epochs.iter().rev().find(|e| **e <= block.get()).copied();
            Ok(Block::new(last.unwrap_or(0)))
        })
    }

    async fn timestamp_at(&self, block: Block) -> Result<u64, ClientError> {
        self.read_at(block, |_| Ok(timestamp_of(block.get())))
    }

    async fn commit_row(
        &self,
        netuid: Netuid,
        row: &WeightRow,
        round: u64,
    ) -> Result<Landed, ClientError> {
        let mut s = lock(&self.state);
        self.head_gate(&s)?;
        if netuid != s.params.netuid {
            return Err(ClientError::NoSubnet);
        }
        if !s.params.commit_reveal {
            return Err(ClientError::Refused(Refusal::Module("CommitRevealDisabled".into())));
        }
        let uid = Self::signer_uid(&s, &self.signer)?;
        Self::admit(&s, uid)?;
        // Under Null a later commit from the same hotkey replaces the pending one; under Yuma both
        // stay queued and both reveal (experiment P).
        if s.params.mode == ConsensusMode::Null {
            s.commits.retain(|c| c.uid != uid);
        }
        s.commits.push(Commit { uid, row: row.stored(), round, missed: 0 });
        let block = s.block;
        s.last_update.entry(uid).or_default().push(block);
        Ok(Landed { block: Block::new(block) })
    }

    async fn metagraph_at(&self, netuid: Netuid, block: Block) -> Result<Metagraph, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            Ok(metagraph_at(s, block.get()))
        })
    }

    async fn pending_server_emission_at(
        &self,
        netuid: Netuid,
        block: Block,
    ) -> Result<u64, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            Ok(pending_at(s, block.get()))
        })
    }

    async fn moving_price_at(&self, netuid: Netuid, block: Block) -> Result<u128, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            let at = s.moving_price.iter().rev().find(|(at, _)| *at <= block.get());
            Ok(at.map_or(0, |(_, bits)| *bits))
        })
    }

    async fn weights_at(
        &self,
        netuid: Netuid,
        uid: Uid,
        block: Block,
    ) -> Result<Vec<(Uid, u16)>, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            Ok(rows_by(s, uid, block.get()).last().map(|(_, row)| row.clone()).unwrap_or_default())
        })
    }

    async fn miner_emission_at(
        &self,
        netuid: Netuid,
        block: Block,
    ) -> Result<Option<Vec<u64>>, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            Ok(s.emissions.get(&block.get()).cloned())
        })
    }

    async fn hotkey_alpha_at(
        &self,
        netuid: Netuid,
        hotkey: &Hotkey,
        block: Block,
    ) -> Result<u64, ClientError> {
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            let history = s.alpha.get(hotkey).map_or(&[][..], Vec::as_slice);
            let at = history.iter().rev().find(|(b, _)| *b <= block.get());
            Ok(at.map_or(0, |(_, total)| *total))
        })
    }

    async fn last_update(&self, netuid: Netuid, uid: Uid) -> Result<Block, ClientError> {
        self.read(|s, head| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            Ok(Block::new(updated_by(s, uid, head).unwrap_or(0)))
        })
    }

    async fn last_update_at(
        &self,
        netuid: Netuid,
        uid: Uid,
        block: Block,
    ) -> Result<Block, ClientError> {
        // As the live client reads it: at `block` under its runtime, and from the node itself
        // (the tip is recent), never the archive.
        let s = lock(&self.state);
        held_by_node(&s, block.get())?;
        gate(&s, block.get())?;
        if netuid != s.params.netuid {
            return Err(ClientError::NoSubnet);
        }
        Ok(Block::new(updated_by(&s, uid, block.get()).unwrap_or(0)))
    }

    async fn revealed_row_at(
        &self,
        netuid: Netuid,
        who: &Hotkey,
        block: Block,
    ) -> Result<Option<Vec<(Uid, u16)>>, ClientError> {
        let who = *who;
        self.read_at(block, |s| {
            if netuid != s.params.netuid {
                return Err(ClientError::NoSubnet);
            }
            let uid = Self::signer_uid(s, &who)?;
            Ok(s.revealed.get(&(block.get(), uid)).cloned())
        })
    }
}
