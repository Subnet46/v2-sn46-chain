//! The subxt client for a real node (GRILL Q1), generated from the spec-498 metadata checked in
//! under `metadata/`. Rows are read and written for mechanism 0, whose storage index is the
//! netuid.

use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt};
use sn46_types::epoch::{ConsensusMode, WeightRow};
use sn46_types::ids::{Block, Coldkey, Hotkey, Netuid, Uid};
use subxt::backend::LegacyBackend;
use subxt::{OnlineClient, SubstrateConfig};
use subxt_signer::sr25519::Keypair;

use crate::{
    ChainChecks, ChainClient, ClientError, GAMMA_SPENDERS_MAX, GammaReads, Head, HeadWatch, Landed,
    Metagraph, NEURONS_MAX, Neuron, Refusal, Runtime, SubnetParams, row_lists,
};

#[subxt::subxt(runtime_metadata_path = "metadata/spec-498.scale")]
pub mod spec498 {}

use spec498::runtime_types::subtensor_runtime_common::{NetUid, NetUidStorageIndex};

/// Blocks behind the finalized head the main node is trusted to still hold state for (the finney
/// entrypoint keeps about 256): older reads go to the archive node when one is configured.
pub const RECENT_BLOCKS: u64 = 128;
/// Neurons read at once in a metagraph read: 256 UIDs x 3 reads take seconds instead of ~2.5 min
/// at the finney entrypoint's ~175 ms per request (same result, checked on finney 5 Dec). Each
/// read still spends the node's work budget for this client (`WORK_LIMIT_TEXT`).
const NEURON_READS_IN_FLIGHT: usize = 16;

/// The public finney nodes give a client a budget of RPC work and refuse past it with
/// "RPC work limit exceeded" (-32004; control, 5 Dec, once its watchdog read a whole metagraph
/// every check). Such a request is sent again after 1, 2, 4 and 8 s before it fails.
const WORK_LIMIT_TEXT: &str = "RPC work limit exceeded";
const WORK_LIMIT_RETRIES: u32 = 4;
const WORK_LIMIT_FIRST_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

/// The node's RPC client, its requests sent again while the node answers that our work budget is
/// spent. Subscriptions pass through.
struct WorkLimitRetry(subxt::rpcs::RpcClient);

impl subxt::rpcs::client::RpcClientT for WorkLimitRetry {
    fn request_raw<'a>(
        &'a self,
        method: &'a str,
        params: Option<Box<subxt::rpcs::client::RawValue>>,
    ) -> subxt::rpcs::client::RawRpcFuture<'a, Box<subxt::rpcs::client::RawValue>> {
        Box::pin(async move {
            let mut pause = WORK_LIMIT_FIRST_PAUSE;
            for _ in 0..WORK_LIMIT_RETRIES {
                match self.0.request_raw(method, params.clone()).await {
                    Err(e) if e.to_string().contains(WORK_LIMIT_TEXT) => {
                        tokio::time::sleep(pause).await;
                        pause = pause.saturating_mul(2);
                    }
                    done => return done,
                }
            }
            self.0.request_raw(method, params).await
        })
    }

    fn subscribe_raw<'a>(
        &'a self,
        sub: &'a str,
        params: Option<Box<subxt::rpcs::client::RawValue>>,
        unsub: &'a str,
    ) -> subxt::rpcs::client::RawRpcFuture<'a, subxt::rpcs::client::RawRpcSubscription> {
        self.0.subscribe_raw(sub, params, unsub)
    }
}

async fn connect_rpc(url: &str) -> Result<subxt::rpcs::RpcClient, ClientError> {
    let client = subxt::rpcs::RpcClient::from_insecure_url(url).await.map_err(unavailable)?;
    Ok(subxt::rpcs::RpcClient::new(WorkLimitRetry(client)))
}

/// The longest one public write may take, from its first storage read to its finalized outcome.
/// Finality on subtensor takes seconds; minutes without it mean the node or the chain is stuck.
pub const FINALIZE_WAIT: std::time::Duration = std::time::Duration::from_secs(180);

/// `future`, or `Unavailable` once `limit` has passed.
async fn with_deadline<T>(
    future: impl std::future::Future<Output = Result<T, ClientError>>,
    limit: std::time::Duration,
) -> Result<T, ClientError> {
    tokio::time::timeout(limit, future).await.unwrap_or(Err(ClientError::Unavailable))
}

/// The spec this client was generated for (finney since 4 Dec 2026).
pub const SPEC_VERSION: u32 = 498;

/// The specs a localnet may run under `chain_checks = "localnet"`: spec 497 (the DO test chain)
/// has the same index and shape for everything the client uses (`tests/metadata.rs`).
pub const LOCALNET_SPECS: [u32; 2] = [497, SPEC_VERSION];

/// A connection to one node, signing as one hotkey.
pub struct LiveChain {
    api: OnlineClient<SubstrateConfig>,
    /// An archive node for reads at blocks the node above may have pruned (`with_archive`).
    archive: Option<OnlineClient<SubstrateConfig>>,
    /// The same connection's legacy RPC, for the best header (`chain_getHeader`).
    rpc: subxt::rpcs::LegacyRpcMethods<subxt::config::RpcConfigFor<SubstrateConfig>>,
    signer: Keypair,
    checks: ChainChecks,
    /// When the finalized head last moved: a head stuck on one block is an outage.
    head_watch: std::sync::Mutex<HeadWatch>,
}

impl std::fmt::Debug for LiveChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the key: only whose it is.
        write!(f, "LiveChain(signer {:?})", self.signer.public_key().0)
    }
}

fn unavailable<E>(_: E) -> ClientError {
    ClientError::Unavailable
}

/// The node's legacy RPC only (`chain_getFinalizedHead`, `state_getStorage`,
/// `author_submitAndWatchExtrinsic`): never `chainHead_v1` and never `archive_v1`.
///
/// - `archive_v1`: the finney entrypoint lists it in `rpc_methods` and answers "Method not found".
/// - `chainHead_v1`: behind the entrypoint's load balancer a `chainHead_v1_follow` subscription
///   goes silent right after `initialized` (no `finalized`, no `stop`, no error) and every
///   `chainHead_v1_storage` on it answers "Unknown chainHead follow subscription". subxt then hands
///   out the last cached finalized block for ever and every read falls back to legacy at that
///   block, until the node prunes it 256 blocks later ("chain unavailable"): control's chain watch
///   re-read one block for up to 52 minutes, three times on 2 Dec
///   (`campaigns/switch-credits-20261202/STALL.md`).
fn backend(client: subxt::rpcs::RpcClient) -> LegacyBackend<SubstrateConfig> {
    LegacyBackend::builder().build(client)
}

impl LiveChain {
    /// Connect and check the runtime is the one this build was generated for (start-up check).
    pub async fn connect(url: &str, signer: Keypair) -> Result<Self, ClientError> {
        Self::connect_with(url, signer, ChainChecks::Strict).await
    }

    /// As `connect`, with the metadata checks `checks` names. `Localnet` is refused by a release
    /// build (`ChainChecks::allowed`).
    pub async fn connect_with(
        url: &str,
        signer: Keypair,
        checks: ChainChecks,
    ) -> Result<Self, ClientError> {
        if !checks.allowed() {
            return Err(ClientError::ChecksNotAllowed);
        }
        let client = connect_rpc(url).await?;
        let rpc = subxt::rpcs::LegacyRpcMethods::new(client.clone());
        let api = OnlineClient::<SubstrateConfig>::from_backend(Arc::new(backend(client)))
            .await
            .map_err(unavailable)?;
        let at = api.at_current_block().await.map_err(unavailable)?;
        let fits = match checks {
            ChainChecks::Strict => spec498::is_codegen_valid_for(at.metadata_ref()),
            ChainChecks::Localnet => LOCALNET_SPECS.contains(&at.spec_version()),
        };
        if !fits {
            return Err(ClientError::RuntimeMismatch { got: at.spec_version() });
        }
        // The head is known from the start: a client whose first read is historical (the auditor)
        // routes it by age too (Codex wave-1 review).
        let mut watch = HeadWatch::default();
        watch.observe(at.block_number(), std::time::Instant::now())?;
        let head_watch = std::sync::Mutex::new(watch);
        Ok(Self { api, archive: None, rpc, signer, checks, head_watch })
    }

    /// Reads at blocks more than `RECENT_BLOCKS` behind the finalized head go to the archive node
    /// at `url` (checked like the main node): the finney entrypoint serves state only about 256
    /// blocks back, and a restart or a slow settlement needs older state (release review P0-2).
    pub async fn with_archive(mut self, url: &str) -> Result<Self, ClientError> {
        let client = connect_rpc(url).await?;
        let api = OnlineClient::<SubstrateConfig>::from_backend(Arc::new(backend(client)))
            .await
            .map_err(unavailable)?;
        let at = api.at_current_block().await.map_err(unavailable)?;
        let fits = match self.checks {
            ChainChecks::Strict => spec498::is_codegen_valid_for(at.metadata_ref()),
            ChainChecks::Localnet => LOCALNET_SPECS.contains(&at.spec_version()),
        };
        if !fits {
            return Err(ClientError::RuntimeMismatch { got: at.spec_version() });
        }
        // Compatible metadata is not the same chain: block numbers must mean the same blocks.
        if api.genesis_hash() != self.api.genesis_hash() {
            return Err(ClientError::Decode("the archive node serves another chain"));
        }
        self.archive = Some(api);
        Ok(self)
    }

    /// The client for a read at `block`: the archive when there is one and `block` is old.
    fn reader(&self, block: u64) -> &OnlineClient<SubstrateConfig> {
        let head = self
            .head_watch
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .highest()
            .unwrap_or(0);
        match &self.archive {
            Some(archive) if block.saturating_add(RECENT_BLOCKS) < head => archive,
            _ => &self.api,
        }
    }

    /// The finalized block, refused as `Unavailable` once it has stayed one block for longer than
    /// `HEAD_STALL_LIMIT` (the caller reconnects).
    async fn at(&self) -> Result<AtBlock, ClientError> {
        let at = self.api.at_current_block().await.map_err(unavailable)?;
        let mut watch = self.head_watch.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        watch.observe(at.block_number(), std::time::Instant::now())?;
        Ok(at)
    }
}

type AtBlock = subxt::client::ClientAtBlock<
    SubstrateConfig,
    subxt::client::OnlineClientAtBlockImpl<SubstrateConfig>,
>;

/// The custom code in a refusal text from the transaction pool ("Custom error: 6"), if any.
pub fn custom_code(text: &str) -> Option<u8> {
    let at = text.find("Custom error: ")?;
    let rest = text.get(at.saturating_add("Custom error: ".len())..)?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

fn refused(text: &str) -> ClientError {
    custom_code(text)
        .map_or(ClientError::Unavailable, |code| ClientError::Refused(Refusal::from_custom(code)))
}

/// An included extrinsic that failed in dispatch is a refusal with the pallet error's name
/// (`SubtensorModule.UidVecContainInvalidOne`), never an outage (Codex pass 2). Only a failure to
/// fetch or read the block's events is `Unavailable`.
fn dispatch_refusal(error: &subxt::error::TransactionEventsError) -> ClientError {
    use subxt::error::{DispatchError, TransactionEventsError as E};
    match error {
        E::ExtrinsicFailed(DispatchError::Module(module)) => {
            let name = module.details().map_or_else(
                |_| format!("module {}.{}", module.pallet_index(), module.error_index()),
                |d| format!("{}.{}", d.pallet.name(), d.variant.name),
            );
            ClientError::Refused(Refusal::Module(name))
        }
        E::ExtrinsicFailed(other) => ClientError::Refused(Refusal::Module(format!("{other:?}"))),
        E::CannotDecodeDispatchError { .. } => {
            ClientError::Refused(Refusal::Module("undecodable dispatch error".into()))
        }
        _ => ClientError::Unavailable,
    }
}

fn netuid(n: Netuid) -> NetUid {
    NetUid(n.get())
}

/// Mechanism 0: its storage index is the netuid itself.
fn index(n: Netuid) -> NetUidStorageIndex {
    NetUidStorageIndex(n.get())
}

/// Reads one storage value. Under `Strict` the entry's metadata hash must equal the node's. Under
/// `Localnet` it is not compared: it covers the entry's default value, which test builds change
/// (the DO localnet's fast-block `Tempo` default); the value is still decoded against the node's
/// own type for the entry, so a changed shape fails either way.
async fn fetch<K, V, P>(
    checks: ChainChecks,
    at: &AtBlock,
    address: subxt::storage::StaticAddress<K, V, P>,
    keys: K,
) -> Result<V, ClientError>
where
    subxt::storage::StaticAddress<K, V, P>: subxt::storage::Address<KeyParts = K, Value = V>,
    V: subxt::ext::scale_decode::DecodeAsType,
{
    let address = match checks {
        ChainChecks::Strict => address,
        ChainChecks::Localnet => address.unvalidated(),
    };
    let entry = at.storage().entry(address).map_err(|_| ClientError::Decode("storage entry"))?;
    let value = entry.fetch(keys).await.map_err(unavailable)?;
    value.decode().map_err(|_| ClientError::Decode("storage value"))
}

impl LiveChain {
    async fn neurons(&self, at: &AtBlock, n: Netuid) -> Result<Vec<Neuron>, ClientError> {
        let api = spec498::storage().subtensor_module();
        let count = fetch(self.checks, at, api.subnetwork_n(), (netuid(n),)).await?;
        let permits = fetch(self.checks, at, api.validator_permit(), (netuid(n),)).await?;
        let last = count.min(u16::try_from(NEURONS_MAX).unwrap_or(u16::MAX));
        // NEURON_READS_IN_FLIGHT neurons at once, in UID order (`buffered` keeps the order); all
        // from the one block `at`, so the result is the same as one at a time.
        let neurons: Vec<Neuron> = futures_util::stream::iter(0..last)
            .map(|uid| {
                let (permits, api) = (&permits, &api);
                async move {
                    let hot = fetch(self.checks, at, api.keys(), (netuid(n), uid)).await?;
                    let cold = fetch(self.checks, at, api.owner(), (hot,)).await?;
                    let key = (hot, netuid(n));
                    let stake = fetch(self.checks, at, api.total_hotkey_alpha(), key).await?;
                    Ok::<_, ClientError>(Neuron {
                        uid: Uid::new(uid),
                        hotkey: Hotkey::from_public_key(hot.0),
                        coldkey: Coldkey::from_public_key(cold.0),
                        validator_permit: permits.get(usize::from(uid)).copied().unwrap_or(false),
                        stake_rao: stake.0,
                    })
                }
            })
            .buffered(NEURON_READS_IN_FLIGHT)
            .try_collect()
            .await?;
        debug_assert!(neurons.is_sorted_by(|a, b| a.uid < b.uid));
        Ok(neurons)
    }

    /// `SubnetOwnerHotkey` in one block's state; the all-zero default means unset.
    async fn owner_hotkey(&self, at: &AtBlock, n: Netuid) -> Result<Option<Hotkey>, ClientError> {
        let api = spec498::storage().subtensor_module();
        let hot = fetch(self.checks, at, api.subnet_owner_hotkey(), (netuid(n),)).await?;
        Ok((hot.0 != [0; 32]).then(|| Hotkey::from_public_key(hot.0)))
    }

    /// Sign, submit, wait for finality and read the outcome. Callers run it inside
    /// `with_deadline` together with their storage reads (Codex passes 4 and 5).
    async fn submit_unbounded<C: subxt::tx::Payload>(
        &self,
        call: &C,
    ) -> Result<Landed, ClientError> {
        let at = self.at().await?;
        let progress = at
            .transactions()
            .sign_and_submit_then_watch_default(call, &self.signer)
            .await
            .map_err(|e| refused(&e.to_string()))?;
        let in_block = progress.wait_for_finalized().await.map_err(|e| refused(&e.to_string()))?;
        let hash = in_block.block_hash();
        in_block.wait_for_success().await.map_err(|e| dispatch_refusal(&e))?;
        let block = self.api.at_block(hash).await.map_err(unavailable)?;
        Ok(Landed { block: Block::new(block.block_number()) })
    }

    /// The subnet's settings in one block's state.
    async fn params_in(&self, at: &AtBlock, n: Netuid) -> Result<SubnetParams, ClientError> {
        let api = spec498::storage().subtensor_module();
        // Storage maps answer defaults for a subnet that does not exist (Codex pass 4).
        if !fetch(self.checks, at, api.networks_added(), (netuid(n),)).await? {
            return Err(ClientError::NoSubnet);
        }
        let mode = match fetch(self.checks, at, api.subnet_epoch_consensus(), (netuid(n),)).await? {
            spec498::runtime_types::pallet_subtensor::pallet::EpochConsensus::Yuma => {
                ConsensusMode::Yuma
            }
            spec498::runtime_types::pallet_subtensor::pallet::EpochConsensus::Null => {
                ConsensusMode::Null
            }
        };
        Ok(SubnetParams {
            netuid: n,
            tempo: fetch(self.checks, at, api.tempo(), (netuid(n),)).await?,
            mode,
            commit_reveal: fetch(
                self.checks,
                at,
                api.commit_reveal_weights_enabled(),
                (netuid(n),),
            )
            .await?,
            weights_rate_limit: fetch(self.checks, at, api.weights_set_rate_limit(), (netuid(n),))
                .await?,
            activity_cutoff_blocks: crate::activity_cutoff_blocks(
                fetch(self.checks, at, api.activity_cutoff_factor_milli(), (netuid(n),))
                    .await?
                    .into(),
                fetch(self.checks, at, api.tempo(), (netuid(n),)).await?,
            ),
            last_epoch_block: Block::new(
                fetch(self.checks, at, api.last_mechansim_step_block(), (netuid(n),)).await?,
            ),
            reveal_period_epochs: fetch(self.checks, at, api.reveal_period_epochs(), (netuid(n),))
                .await?,
            version_key: fetch(self.checks, at, api.weights_version_key(), (netuid(n),)).await?,
        })
    }

    async fn commit_unbounded(
        &self,
        n: Netuid,
        row: &WeightRow,
        round: u64,
    ) -> Result<Landed, ClientError> {
        let at = self.at().await?;
        let api = spec498::storage().subtensor_module();
        let version = fetch(self.checks, &at, api.commit_reveal_weights_version(), ()).await?;
        let key = fetch(self.checks, &at, api.weights_version_key(), (netuid(n),)).await?;
        let plaintext = crate::reveal::payload(&self.hotkey(), row, key);
        let ciphertext = crate::reveal::encrypt(&plaintext, round)?;
        let commit =
            spec498::runtime_types::bounded_collections::bounded_vec::BoundedVec(ciphertext);
        let call = spec498::transactions().subtensor_module().commit_timelocked_weights(
            netuid(n),
            commit,
            round,
            version,
        );
        self.submit_unbounded(&call).await
    }

    /// The hotkey this client signs as.
    pub fn hotkey(&self) -> Hotkey {
        Hotkey::from_public_key(self.signer.public_key().0)
    }
}

impl ChainClient for LiveChain {
    async fn runtime(&self) -> Result<Runtime, ClientError> {
        let at = self.at().await?;
        let hash = at.metadata_ref().hasher().hash();
        Ok(Runtime { spec_version: at.spec_version(), metadata_hash: hash })
    }

    async fn head(&self) -> Result<Head, ClientError> {
        let at = self.at().await?;
        let now = fetch(self.checks, &at, spec498::storage().timestamp().now(), ()).await?;
        Ok(Head { block: Block::new(at.block_number()), timestamp_ms: now })
    }

    async fn subnet(&self, n: Netuid) -> Result<SubnetParams, ClientError> {
        let at = self.at().await?;
        self.params_in(&at, n).await
    }

    async fn subnet_at(&self, n: Netuid, block: Block) -> Result<SubnetParams, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        self.params_in(&at, n).await
    }

    async fn metagraph(&self, n: Netuid) -> Result<Metagraph, ClientError> {
        let at = self.at().await?;
        let api = spec498::storage().subtensor_module();
        let owner = fetch(self.checks, &at, api.subnet_owner(), (netuid(n),)).await?;
        let owner_hotkey = self.owner_hotkey(&at, n).await?;
        let neurons = self.neurons(&at, n).await?;
        Ok(Metagraph {
            netuid: n,
            block: Block::new(at.block_number()),
            owner_coldkey: Coldkey::from_public_key(owner.0),
            owner_hotkey,
            neurons,
        })
    }

    async fn weights(&self, n: Netuid, uid: Uid) -> Result<Vec<(Uid, u16)>, ClientError> {
        let at = self.at().await?;
        let api = spec498::storage().subtensor_module();
        let row = fetch(self.checks, &at, api.weights(), (index(n), uid.get())).await?;
        let mut row: Vec<(Uid, u16)> =
            row.into_iter().filter(|(_, w)| *w > 0).map(|(u, w)| (Uid::new(u), w)).collect();
        row.sort_unstable_by_key(|(u, _)| *u);
        Ok(row)
    }

    async fn pending_server_emission(&self, n: Netuid) -> Result<u64, ClientError> {
        let at = self.at().await?;
        let api = spec498::storage().subtensor_module();
        Ok(fetch(self.checks, &at, api.pending_server_emission(), (netuid(n),)).await?.0)
    }

    async fn drand_round(&self) -> Result<u64, ClientError> {
        let at = self.at().await?;
        fetch(self.checks, &at, spec498::storage().drand().last_stored_round(), ()).await
    }

    async fn set_weights(&self, n: Netuid, row: &WeightRow) -> Result<Landed, ClientError> {
        // The whole write inside one deadline, its storage reads included (Codex pass 5).
        let write = async {
            let params = self.subnet(n).await?;
            let (uids, weights) = row_lists(row);
            debug_assert_eq!(uids.len(), weights.len());
            let call = spec498::transactions().subtensor_module().set_weights(
                netuid(n),
                uids,
                weights,
                params.version_key,
            );
            self.submit_unbounded(&call).await
        };
        with_deadline(write, FINALIZE_WAIT).await
    }

    async fn drand_round_at(&self, block: Block) -> Result<u64, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        fetch(self.checks, &at, spec498::storage().drand().last_stored_round(), ()).await
    }

    async fn tip(&self) -> Result<Head, ClientError> {
        // The best header as the node reports it. Not the best-block stream's first item: on
        // chainHead_v1 that is a finalized block (Codex pass 4).
        let header = self.rpc.chain_get_header(None).await.map_err(unavailable)?;
        let number = header.ok_or(ClientError::Unavailable)?.number;
        let at = self.api.at_block(number).await.map_err(unavailable)?;
        let now = fetch(self.checks, &at, spec498::storage().timestamp().now(), ()).await?;
        Ok(Head { block: Block::new(at.block_number()), timestamp_ms: now })
    }

    async fn last_epoch_at(&self, n: Netuid, block: Block) -> Result<Block, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        Ok(Block::new(
            fetch(self.checks, &at, api.last_mechansim_step_block(), (netuid(n),)).await?,
        ))
    }

    async fn timestamp_at(&self, block: Block) -> Result<u64, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        fetch(self.checks, &at, spec498::storage().timestamp().now(), ()).await
    }

    async fn commit_row(
        &self,
        n: Netuid,
        row: &WeightRow,
        round: u64,
    ) -> Result<Landed, ClientError> {
        // The whole write inside one deadline, its storage reads included (Codex pass 5).
        with_deadline(self.commit_unbounded(n, row, round), FINALIZE_WAIT).await
    }

    async fn metagraph_at(&self, n: Netuid, block: Block) -> Result<Metagraph, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        let owner = fetch(self.checks, &at, api.subnet_owner(), (netuid(n),)).await?;
        let owner_hotkey = self.owner_hotkey(&at, n).await?;
        let neurons = self.neurons(&at, n).await?;
        Ok(Metagraph {
            netuid: n,
            block: Block::new(at.block_number()),
            owner_coldkey: Coldkey::from_public_key(owner.0),
            owner_hotkey,
            neurons,
        })
    }

    async fn pending_server_emission_at(
        &self,
        n: Netuid,
        block: Block,
    ) -> Result<u64, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        Ok(fetch(self.checks, &at, api.pending_server_emission(), (netuid(n),)).await?.0)
    }

    async fn weights_at(
        &self,
        n: Netuid,
        uid: Uid,
        block: Block,
    ) -> Result<Vec<(Uid, u16)>, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        let row = fetch(self.checks, &at, api.weights(), (index(n), uid.get())).await?;
        let mut row: Vec<(Uid, u16)> =
            row.into_iter().filter(|(_, w)| *w > 0).map(|(u, w)| (Uid::new(u), w)).collect();
        row.sort_unstable_by_key(|(u, _)| *u);
        Ok(row)
    }

    async fn miner_emission_at(
        &self,
        n: Netuid,
        block: Block,
    ) -> Result<Option<Vec<u64>>, ClientError> {
        use spec498::subtensor_module::events::IncentiveAlphaEmittedToMiners;
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let events = at.events().fetch().await.map_err(unavailable)?;
        let mut found = None;
        for event in events.find::<IncentiveAlphaEmittedToMiners>() {
            let event = event.map_err(|_| ClientError::Decode("miner emission event"))?;
            if event.netuid.0 != index(n).0 {
                continue;
            }
            if found.is_some() || event.emissions.len() > NEURONS_MAX {
                return Err(ClientError::Decode("miner emission event"));
            }
            found = Some(event.emissions.iter().map(|alpha| alpha.0).collect());
        }
        Ok(found)
    }

    async fn hotkey_alpha_at(
        &self,
        n: Netuid,
        hotkey: &Hotkey,
        block: Block,
    ) -> Result<u64, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        let account = subxt::utils::AccountId32(*hotkey.public_key());
        Ok(fetch(self.checks, &at, api.total_hotkey_alpha(), (account, netuid(n))).await?.0)
    }

    async fn last_update_at(
        &self,
        n: Netuid,
        uid: Uid,
        block: Block,
    ) -> Result<Block, ClientError> {
        // The tip only: recent, the main node holds it.
        let at = self.api.at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        let updates = fetch(self.checks, &at, api.last_update(), (index(n),)).await?;
        Ok(Block::new(updates.get(usize::from(uid.get())).copied().unwrap_or(0)))
    }

    async fn last_update(&self, n: Netuid, uid: Uid) -> Result<Block, ClientError> {
        let at = self.at().await?;
        let api = spec498::storage().subtensor_module();
        let updates = fetch(self.checks, &at, api.last_update(), (index(n),)).await?;
        Ok(Block::new(updates.get(usize::from(uid.get())).copied().unwrap_or(0)))
    }

    async fn revealed_row_at(
        &self,
        n: Netuid,
        who: &Hotkey,
        block: Block,
    ) -> Result<Option<Vec<(Uid, u16)>>, ClientError> {
        use spec498::subtensor_module::events::TimelockedWeightsRevealed;
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let events = at.events().fetch().await.map_err(unavailable)?;
        let ours = *who.public_key();
        let mut opened = false;
        for event in events.find::<TimelockedWeightsRevealed>() {
            let event = event.map_err(|_| ClientError::Decode("reveal event"))?;
            opened |= event.0.0 == n.get() && event.1.0 == ours;
        }
        if !opened {
            return Ok(None);
        }
        let graph = spec498::storage().subtensor_module();
        let uid =
            fetch(self.checks, &at, graph.uids(), (netuid(n), subxt::utils::AccountId32(ours)))
                .await?;
        let row = fetch(self.checks, &at, graph.weights(), (index(n), uid)).await?;
        let mut row: Vec<(Uid, u16)> =
            row.into_iter().filter(|(_, w)| *w > 0).map(|(u, w)| (Uid::new(u), w)).collect();
        row.sort_unstable_by_key(|(u, _)| *u);
        Ok(Some(row))
    }
}

impl GammaReads for LiveChain {
    async fn gamma_spent_at(
        &self,
        n: Netuid,
        service: &Hotkey,
        block: Block,
    ) -> Result<Vec<(Hotkey, u64)>, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let address = spec498::storage().subtensor_module().gamma_spent();
        let address = match self.checks {
            ChainChecks::Strict => address,
            ChainChecks::Localnet => address.unvalidated(),
        };
        let entry =
            at.storage().entry(address).map_err(|_| ClientError::Decode("storage entry"))?;
        let prefix = (netuid(n), subxt::utils::AccountId32(*service.public_key()));
        let mut entries = entry.iter(prefix).await.map_err(unavailable)?;
        let mut spent = Vec::new();
        while let Some(pair) = entries.next().await {
            let pair = pair.map_err(unavailable)?;
            if spent.len() >= GAMMA_SPENDERS_MAX {
                return Err(ClientError::Decode("more gamma spenders than GAMMA_SPENDERS_MAX"));
            }
            let key = pair.key().map_err(|_| ClientError::Decode("gamma key"))?;
            let spender = key
                .part(2)
                .and_then(|part| part.decode_as::<subxt::utils::AccountId32>().ok().flatten())
                .ok_or(ClientError::Decode("gamma spender"))?;
            let total = pair.value().decode().map_err(|_| ClientError::Decode("gamma total"))?;
            spent.push((Hotkey::from_public_key(spender.0), total.0));
        }
        spent.sort_unstable_by(|a, b| a.0.public_key().cmp(b.0.public_key()));
        Ok(spent)
    }

    async fn subnet_counter_at(&self, n: Netuid, block: Block) -> Result<u64, ClientError> {
        let at = self.reader(block.get()).at_block(block.get()).await.map_err(unavailable)?;
        let api = spec498::storage().subtensor_module();
        fetch(self.checks, &at, api.registered_subnet_counter(), (netuid(n),)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_wait_that_never_ends_is_cut_off_as_unavailable() {
        // Codex pass 3: a node that stays connected but stops finalizing must not hang a
        // submission for ever.
        let never = std::future::pending::<Result<u8, ClientError>>();
        let cut = with_deadline(never, std::time::Duration::from_millis(20)).await;
        assert_eq!(cut, Err(ClientError::Unavailable));
        let quick = with_deadline(async { Ok::<u8, ClientError>(7) }, FINALIZE_WAIT).await;
        assert_eq!(quick, Ok(7));
    }

    #[test]
    fn a_custom_code_is_read_from_the_pool_refusal() {
        let text = "Transaction is invalid: Invalid Transaction: Custom error: 6";
        assert_eq!(custom_code(text), Some(6));
        assert_eq!(custom_code("Custom error: 255 (x)"), Some(255));
        assert_eq!(custom_code("Custom error: "), None);
        assert_eq!(custom_code("Bad origin"), None);
        assert_eq!(refused(text), ClientError::Refused(Refusal::TooFast));
    }
}
