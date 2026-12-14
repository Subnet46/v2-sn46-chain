//! The subxt client for a real node (GRILL Q1), generated from the spec-501 metadata checked in
//! under `metadata/`; it serves any runtime that leaves the items it uses alone ([`USED`]). Rows
//! are read and written for mechanism 0, whose storage index is the netuid.

use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt};
use sn46_types::epoch::{ConsensusMode, WeightRow};
use sn46_types::ids::{Block, Coldkey, Hotkey, Netuid, Uid};
use subxt::backend::LegacyBackend;
use subxt::{OnlineClient, SubstrateConfig};
use subxt_signer::sr25519::Keypair;

use crate::{
    ChainChecks, ChainClient, ClientError, Head, HeadWatch, Landed, Metagraph, NEURONS_MAX, Neuron,
    Refusal, Runtime, SubnetParams, row_lists,
};

#[subxt::subxt(runtime_metadata_path = "metadata/spec-501.scale")]
pub mod spec501 {}

use spec501::runtime_types::subtensor_runtime_common::{NetUid, NetUidStorageIndex};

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

/// The longest one read may take: a few storage entries at one block. A node that answers slower
/// is treated as unavailable, so a tick never hangs on a read.
pub const READ_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
/// The longest one metagraph read may take: three entries per neuron. Seconds while the node
/// answers at once; minutes when it makes requests wait out its work limit (`WORK_LIMIT_TEXT`).
pub const METAGRAPH_WAIT: std::time::Duration = std::time::Duration::from_secs(300);

/// `future`, or `Unavailable` once `limit` has passed.
async fn with_deadline<T>(
    future: impl std::future::Future<Output = Result<T, ClientError>>,
    limit: std::time::Duration,
) -> Result<T, ClientError> {
    tokio::time::timeout(limit, future).await.unwrap_or(Err(ClientError::Unavailable))
}

/// The spec the compiled metadata came from (finney, 10 Dec 2026). A node on another spec is
/// served as long as everything in [`USED`] is unchanged ([`compatible`]).
pub const SPEC_VERSION: u32 = 501;

/// Specs a client remembers as fitting: the current one and the few an archive read goes back to.
const FITTED_MAX: usize = 4;

/// The metadata the client was generated from.
const COMPILED: &[u8] = include_bytes!("../metadata/spec-501.scale");

/// Every runtime item the client reads, writes or decodes: the only ones a runtime upgrade must
/// leave alone. A new read or call is added here with it (`tests/metadata.rs` checks the list).
/// What signing and submitting a write needs besides is checked by [`compatible`] itself.
#[derive(Debug)]
pub struct Used {
    pub calls: &'static [&'static str],
    /// `(pallet, event)`: `System.ExtrinsicFailed` is how subxt tells a failed call from a landed
    /// one (`wait_for_success`).
    pub events: &'static [(&'static str, &'static str)],
    /// `(pallet, entry)`.
    pub storage: &'static [(&'static str, &'static str)],
}

const SUBTENSOR: &str = "SubtensorModule";

pub const USED: Used = Used {
    calls: &["set_weights", "commit_timelocked_weights"],
    events: &[
        (SUBTENSOR, "IncentiveAlphaEmittedToMiners"),
        (SUBTENSOR, "TimelockedWeightsRevealed"),
        ("System", "ExtrinsicFailed"),
    ],
    storage: &[
        (SUBTENSOR, "ActivityCutoffFactorMilli"),
        (SUBTENSOR, "CommitRevealWeightsEnabled"),
        (SUBTENSOR, "CommitRevealWeightsVersion"),
        (SUBTENSOR, "Keys"),
        (SUBTENSOR, "LastMechansimStepBlock"),
        (SUBTENSOR, "LastUpdate"),
        (SUBTENSOR, "NetworksAdded"),
        (SUBTENSOR, "Owner"),
        (SUBTENSOR, "PendingServerEmission"),
        (SUBTENSOR, "RevealPeriodEpochs"),
        (SUBTENSOR, "SubnetEpochConsensus"),
        (SUBTENSOR, "SubnetMovingPrice"),
        (SUBTENSOR, "SubnetOwner"),
        (SUBTENSOR, "SubnetOwnerHotkey"),
        (SUBTENSOR, "SubnetworkN"),
        (SUBTENSOR, "Tempo"),
        (SUBTENSOR, "TotalHotkeyAlpha"),
        (SUBTENSOR, "Uids"),
        (SUBTENSOR, "ValidatorPermit"),
        (SUBTENSOR, "Weights"),
        (SUBTENSOR, "WeightsSetRateLimit"),
        (SUBTENSOR, "WeightsVersionKey"),
        ("Timestamp", "Now"),
        ("Drand", "LastStoredRound"),
    ],
};

static COMPILED_METADATA: std::sync::LazyLock<Option<subxt::Metadata>> =
    std::sync::LazyLock::new(|| subxt::Metadata::decode_from(COMPILED).ok());

/// Whether `node` serves everything in [`USED`] exactly as the compiled metadata describes it
/// (storage entries with their pallet's prefix, hashers, keys, value and default; call
/// arguments; event fields), and signs and submits a write as it does ([`writes_fit`]).
/// Anything else may change. `Err` names the first item that differs or is missing.
pub fn compatible(node: &subxt::Metadata) -> Result<(), &'static str> {
    let ours = COMPILED_METADATA.as_ref().ok_or("compiled metadata")?;
    for &(pallet, entry) in USED.storage {
        same(ours, node, pallet, |m| Some(m.pallet_by_name(pallet)?.storage()?.prefix()))?;
        same(ours, node, entry, |m| m.pallet_by_name(pallet)?.storage_hash(entry))?;
    }
    for &call in USED.calls {
        same(ours, node, call, |m| m.pallet_by_name(SUBTENSOR)?.call_hash(call))?;
    }
    for &(pallet, event) in USED.events {
        same(ours, node, event, |m| event_shape(m, pallet, event))?;
    }
    // Where subxt reads every block's events from, whatever the events (Codex review): only the
    // place, since its value holds every pallet's events and changes with any of them.
    same(ours, node, "System.Events", |m| {
        let storage = m.pallet_by_name("System")?.storage()?;
        let entry = storage.entry_by_name("Events")?;
        Some((storage.prefix(), entry.keys().count()))
    })?;
    writes_fit(ours, node)
}

/// `Ok` if `shape` is known on the compiled metadata and the same on the node's, else `item`.
fn same<'m, T: PartialEq>(
    ours: &'m subxt::Metadata,
    node: &'m subxt::Metadata,
    item: &'static str,
    shape: impl Fn(&'m subxt::Metadata) -> Option<T>,
) -> Result<(), &'static str> {
    let compiled = shape(ours);
    if compiled.is_some() && compiled == shape(node) { Ok(()) } else { Err(item) }
}

/// What a write needs beyond its call (Codex review): a v4 extrinsic, as subxt prefers it; the
/// transaction extensions it is signed with; the sr25519 signature and account address; the
/// nonce, which subxt reads through the runtime API. A change to any fails both writes.
fn writes_fit(ours: &subxt::Metadata, node: &subxt::Metadata) -> Result<(), &'static str> {
    same(ours, node, "extrinsic version 4", |m| {
        m.extrinsic().supported_versions().contains(&4).then_some(())
    })?;
    same(ours, node, "transaction extensions", signing_shape)?;
    same(ours, node, "signature", |m| signer_shape(m, "Sr25519", |i| i.signature_id))?;
    same(ours, node, "address", |m| signer_shape(m, "Id", |i| i.address_id))?;
    same(ours, node, "AccountNonceApi", |m| {
        Some(
            m.runtime_api_trait_by_name("AccountNonceApi")?.method_by_name("account_nonce")?.hash(),
        )
    })
}

/// A transaction extension: its name and the hashes of its explicit and implicit types.
type Signing<'m> = (&'m str, [u8; 32], [u8; 32]);

/// The transaction extensions a v4 write is signed with (version 0) that carry data: names and
/// both types, in order. One whose types are empty encodes to nothing, and subxt signs past it
/// whatever its name (finney 501 added `CheckPqBinding`).
fn signing_shape(m: &subxt::Metadata) -> Option<Vec<Signing<'_>>> {
    let types = m.types();
    let extensions = m.extrinsic().transaction_extensions_by_version(0)?;
    extensions
        .filter(|e| !empty(types, e.extra_ty(), 0) || !empty(types, e.additional_ty(), 0))
        .map(|e| {
            Some((e.identifier(), m.type_hash(e.extra_ty())?, m.type_hash(e.additional_ty())?))
        })
        .collect()
}

type SignatureIds = subxt::ext::frame_decode::extrinsics::ExtrinsicSignatureInfo<u32>;

/// The variant `name` of the extrinsic's signature or address type (`pick`): its index and field
/// types. Only the variant this client signs with must stay; other schemes may come and go.
fn signer_shape(
    m: &subxt::Metadata,
    name: &str,
    pick: impl Fn(&SignatureIds) -> u32,
) -> Option<(u8, Vec<[u8; 32]>)> {
    use subxt::ext::frame_decode::extrinsics::ExtrinsicTypeInfo;
    let ids = m.extrinsic_signature_info().ok()?;
    let scale_info::TypeDef::Variant(def) = &m.types().resolve(pick(&ids))?.type_def else {
        return None;
    };
    let variant = def.variants.iter().find(|v| v.name == name)?;
    let fields = variant.fields.iter().map(|f| m.type_hash(f.ty.id));
    Some((variant.index, fields.collect::<Option<_>>()?))
}

/// How deep a type is walked to see it encodes to zero bytes; deeper counts as data.
const EMPTY_DEPTH_MAX: u32 = 8;

/// Whether type `id` encodes to zero bytes, as subxt's extension encoder decides it.
fn empty(types: &scale_info::PortableRegistry, id: u32, depth: u32) -> bool {
    use scale_info::TypeDef;
    let Some(ty) = types.resolve(id) else { return false };
    let deeper = |id: u32| depth < EMPTY_DEPTH_MAX && empty(types, id, depth.saturating_add(1));
    match &ty.type_def {
        TypeDef::Composite(c) => c.fields.iter().all(|f| deeper(f.ty.id)),
        TypeDef::Tuple(t) => t.fields.iter().all(|f| deeper(f.id)),
        TypeDef::Array(a) => a.len == 0 || deeper(a.type_param.id),
        _ => false,
    }
}

/// An event's field names and types, as the decoder reads them; `None` if a type has no hash.
fn event_shape<'m>(
    m: &'m subxt::Metadata,
    pallet: &str,
    event: &str,
) -> Option<Vec<(Option<&'m str>, [u8; 32])>> {
    let pallet = m.pallet_by_name(pallet)?;
    let variant = pallet.event_variants()?.iter().find(|v| v.name == event)?;
    variant.fields.iter().map(|f| Some((f.name.as_deref(), m.type_hash(f.ty.id)?))).collect()
}

/// The start-up and re-check rule for `checks`: per item under `Strict`, the spec under
/// `Localnet` (whose storage defaults differ, so its items are only read unvalidated).
fn fits(checks: ChainChecks, spec: u32, node: &subxt::Metadata) -> Result<(), ClientError> {
    let item = match checks {
        ChainChecks::Strict => compatible(node).err(),
        ChainChecks::Localnet => (!LOCALNET_SPECS.contains(&spec)).then_some("spec"),
    };
    item.map_or(Ok(()), |item| Err(ClientError::RuntimeMismatch { got: spec, item }))
}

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
    /// The specs that passed [`fits`], at most `FITTED_MAX`, the oldest dropped first.
    fitted: std::sync::Mutex<Vec<u32>>,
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
        fits(checks, at.spec_version(), at.metadata_ref())?;
        // The head is known from the start: a client whose first read is historical (the auditor)
        // routes it by age too (Codex wave-1 review).
        let mut watch = HeadWatch::default();
        watch.observe(at.block_number(), std::time::Instant::now())?;
        let head_watch = std::sync::Mutex::new(watch);
        let fitted = std::sync::Mutex::new(vec![at.spec_version()]);
        Ok(Self { api, archive: None, rpc, signer, checks, head_watch, fitted })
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
        fits(self.checks, at.spec_version(), at.metadata_ref())?;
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
        drop(watch);
        self.fit(at)
    }

    /// The state at `block`, from the archive when it is old ([`LiveChain::reader`]).
    async fn at_block(&self, block: u64) -> Result<AtBlock, ClientError> {
        self.fit(self.reader(block).at_block(block).await.map_err(unavailable)?)
    }

    /// `at`, if its runtime [`fits`]: every read and write goes through here, so one made under a
    /// runtime that changed an item the client uses is refused, whichever item it touches and
    /// whatever block it reads (Codex plan review). A spec is checked once.
    fn fit(&self, at: AtBlock) -> Result<AtBlock, ClientError> {
        let spec = at.spec_version();
        let mut fitted = self.fitted.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !fitted.contains(&spec) {
            fits(self.checks, spec, at.metadata_ref())?;
            if fitted.len() >= FITTED_MAX {
                fitted.remove(0);
            }
            fitted.push(spec);
        }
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
        let api = spec501::storage().subtensor_module();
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
        let api = spec501::storage().subtensor_module();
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
        let api = spec501::storage().subtensor_module();
        // Storage maps answer defaults for a subnet that does not exist (Codex pass 4).
        if !fetch(self.checks, at, api.networks_added(), (netuid(n),)).await? {
            return Err(ClientError::NoSubnet);
        }
        let mode = match fetch(self.checks, at, api.subnet_epoch_consensus(), (netuid(n),)).await? {
            spec501::runtime_types::pallet_subtensor::pallet::EpochConsensus::Yuma => {
                ConsensusMode::Yuma
            }
            spec501::runtime_types::pallet_subtensor::pallet::EpochConsensus::Null => {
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
        let api = spec501::storage().subtensor_module();
        let version = fetch(self.checks, &at, api.commit_reveal_weights_version(), ()).await?;
        let key = fetch(self.checks, &at, api.weights_version_key(), (netuid(n),)).await?;
        let plaintext = crate::reveal::payload(&self.hotkey(), row, key);
        let ciphertext = crate::reveal::encrypt(&plaintext, round)?;
        let commit =
            spec501::runtime_types::bounded_collections::bounded_vec::BoundedVec(ciphertext);
        let call = spec501::transactions().subtensor_module().commit_timelocked_weights(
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
        let read = async {
            let at = self.at().await?;
            Ok(Runtime { spec_version: at.spec_version() })
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn head(&self) -> Result<Head, ClientError> {
        let read = async {
            let at = self.at().await?;
            let now = fetch(self.checks, &at, spec501::storage().timestamp().now(), ()).await?;
            Ok(Head { block: Block::new(at.block_number()), timestamp_ms: now })
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn subnet(&self, n: Netuid) -> Result<SubnetParams, ClientError> {
        let read = async {
            let at = self.at().await?;
            self.params_in(&at, n).await
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn subnet_at(&self, n: Netuid, block: Block) -> Result<SubnetParams, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            self.params_in(&at, n).await
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn metagraph(&self, n: Netuid) -> Result<Metagraph, ClientError> {
        let read = async {
            let at = self.at().await?;
            let api = spec501::storage().subtensor_module();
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
        };
        with_deadline(read, METAGRAPH_WAIT).await
    }

    async fn weights(&self, n: Netuid, uid: Uid) -> Result<Vec<(Uid, u16)>, ClientError> {
        let read = async {
            let at = self.at().await?;
            let api = spec501::storage().subtensor_module();
            let row = fetch(self.checks, &at, api.weights(), (index(n), uid.get())).await?;
            let mut row: Vec<(Uid, u16)> =
                row.into_iter().filter(|(_, w)| *w > 0).map(|(u, w)| (Uid::new(u), w)).collect();
            row.sort_unstable_by_key(|(u, _)| *u);
            Ok(row)
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn pending_server_emission(&self, n: Netuid) -> Result<u64, ClientError> {
        let read = async {
            let at = self.at().await?;
            let api = spec501::storage().subtensor_module();
            Ok(fetch(self.checks, &at, api.pending_server_emission(), (netuid(n),)).await?.0)
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn drand_round(&self) -> Result<u64, ClientError> {
        let read = async {
            let at = self.at().await?;
            fetch(self.checks, &at, spec501::storage().drand().last_stored_round(), ()).await
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn set_weights(&self, n: Netuid, row: &WeightRow) -> Result<Landed, ClientError> {
        // The whole write inside one deadline, its storage reads included (Codex pass 5).
        let write = async {
            let params = self.subnet(n).await?;
            let (uids, weights) = row_lists(row);
            debug_assert_eq!(uids.len(), weights.len());
            let call = spec501::transactions().subtensor_module().set_weights(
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
        let read = async {
            let at = self.at_block(block.get()).await?;
            fetch(self.checks, &at, spec501::storage().drand().last_stored_round(), ()).await
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn tip(&self) -> Result<Head, ClientError> {
        let read = async {
            // The best header as the node reports it. Not the best-block stream's first item: on
            // chainHead_v1 that is a finalized block (Codex pass 4).
            let header = self.rpc.chain_get_header(None).await.map_err(unavailable)?;
            let number = header.ok_or(ClientError::Unavailable)?.number;
            let at = self.fit(self.api.at_block(number).await.map_err(unavailable)?)?;
            let now = fetch(self.checks, &at, spec501::storage().timestamp().now(), ()).await?;
            Ok(Head { block: Block::new(at.block_number()), timestamp_ms: now })
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn last_epoch_at(&self, n: Netuid, block: Block) -> Result<Block, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            let api = spec501::storage().subtensor_module();
            Ok(Block::new(
                fetch(self.checks, &at, api.last_mechansim_step_block(), (netuid(n),)).await?,
            ))
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn timestamp_at(&self, block: Block) -> Result<u64, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            fetch(self.checks, &at, spec501::storage().timestamp().now(), ()).await
        };
        with_deadline(read, READ_WAIT).await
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
        let read = async {
            let at = self.at_block(block.get()).await?;
            let api = spec501::storage().subtensor_module();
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
        };
        with_deadline(read, METAGRAPH_WAIT).await
    }

    async fn pending_server_emission_at(
        &self,
        n: Netuid,
        block: Block,
    ) -> Result<u64, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            let api = spec501::storage().subtensor_module();
            Ok(fetch(self.checks, &at, api.pending_server_emission(), (netuid(n),)).await?.0)
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn moving_price_at(&self, n: Netuid, block: Block) -> Result<u128, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            let api = spec501::storage().subtensor_module();
            let price = fetch(self.checks, &at, api.subnet_moving_price(), (netuid(n),)).await?;
            u128::try_from(price.bits).map_err(|_| ClientError::Decode("negative moving price"))
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn weights_at(
        &self,
        n: Netuid,
        uid: Uid,
        block: Block,
    ) -> Result<Vec<(Uid, u16)>, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            let api = spec501::storage().subtensor_module();
            let row = fetch(self.checks, &at, api.weights(), (index(n), uid.get())).await?;
            let mut row: Vec<(Uid, u16)> =
                row.into_iter().filter(|(_, w)| *w > 0).map(|(u, w)| (Uid::new(u), w)).collect();
            row.sort_unstable_by_key(|(u, _)| *u);
            Ok(row)
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn miner_emission_at(
        &self,
        n: Netuid,
        block: Block,
    ) -> Result<Option<Vec<u64>>, ClientError> {
        let read = async {
            use spec501::subtensor_module::events::IncentiveAlphaEmittedToMiners;
            let at = self.at_block(block.get()).await?;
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
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn hotkey_alpha_at(
        &self,
        n: Netuid,
        hotkey: &Hotkey,
        block: Block,
    ) -> Result<u64, ClientError> {
        let read = async {
            let at = self.at_block(block.get()).await?;
            let api = spec501::storage().subtensor_module();
            let account = subxt::utils::AccountId32(*hotkey.public_key());
            Ok(fetch(self.checks, &at, api.total_hotkey_alpha(), (account, netuid(n))).await?.0)
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn last_update_at(
        &self,
        n: Netuid,
        uid: Uid,
        block: Block,
    ) -> Result<Block, ClientError> {
        let read = async {
            // The tip only: recent, the main node holds it.
            let at = self.fit(self.api.at_block(block.get()).await.map_err(unavailable)?)?;
            let api = spec501::storage().subtensor_module();
            let updates = fetch(self.checks, &at, api.last_update(), (index(n),)).await?;
            Ok(Block::new(updates.get(usize::from(uid.get())).copied().unwrap_or(0)))
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn last_update(&self, n: Netuid, uid: Uid) -> Result<Block, ClientError> {
        let read = async {
            let at = self.at().await?;
            let api = spec501::storage().subtensor_module();
            let updates = fetch(self.checks, &at, api.last_update(), (index(n),)).await?;
            Ok(Block::new(updates.get(usize::from(uid.get())).copied().unwrap_or(0)))
        };
        with_deadline(read, READ_WAIT).await
    }

    async fn revealed_row_at(
        &self,
        n: Netuid,
        who: &Hotkey,
        block: Block,
    ) -> Result<Option<Vec<(Uid, u16)>>, ClientError> {
        let read = async {
            use spec501::subtensor_module::events::TimelockedWeightsRevealed;
            let at = self.at_block(block.get()).await?;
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
            let graph = spec501::storage().subtensor_module();
            let uid =
                fetch(self.checks, &at, graph.uids(), (netuid(n), subxt::utils::AccountId32(ours)))
                    .await?;
            let row = fetch(self.checks, &at, graph.weights(), (index(n), uid)).await?;
            let mut row: Vec<(Uid, u16)> =
                row.into_iter().filter(|(_, w)| *w > 0).map(|(u, w)| (Uid::new(u), w)).collect();
            row.sort_unstable_by_key(|(u, _)| *u);
            Ok(Some(row))
        };
        with_deadline(read, READ_WAIT).await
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

    #[tokio::test(start_paused = true)]
    async fn a_read_past_its_deadline_is_an_outage() {
        // `Unavailable` is the one chain error the signer counts as an outage and reconnects on.
        for limit in [READ_WAIT, METAGRAPH_WAIT] {
            let asked = tokio::time::Instant::now();
            let never = std::future::pending::<Result<u8, ClientError>>();
            assert_eq!(with_deadline(never, limit).await, Err(ClientError::Unavailable));
            assert_eq!(asked.elapsed(), limit);
        }
        // A tick's worst case is a sum of these: a write outlasts a read, a metagraph a read.
        assert!(READ_WAIT < FINALIZE_WAIT && READ_WAIT < METAGRAPH_WAIT);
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
