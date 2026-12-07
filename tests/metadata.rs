//! The compiled metadata is finney's: the strict start-up check passes on it and refuses the
//! localnet build (faucet call, changed storage defaults) the first codegen came from. Every call
//! and storage entry the client uses has the same index and shape on both, so a localnet run under
//! `chain_checks = "localnet"` (spec only, storage read without its hash) still fits.

use sn46_chain::live::spec498;
use subxt::Metadata;

const FINNEY: &[u8] = include_bytes!("../metadata/spec-498.scale");
const LOCALNET: &[u8] = include_bytes!("fixtures/localnet-spec-497.scale");

const CALLS: [&str; 2] = ["set_weights", "commit_timelocked_weights"];
const SUBTENSOR_STORAGE: [&str; 23] = [
    "ActivityCutoffFactorMilli",
    "CommitRevealWeightsEnabled",
    "CommitRevealWeightsVersion",
    "GammaSpent",
    "Keys",
    "LastMechansimStepBlock",
    "LastUpdate",
    "NetworksAdded",
    "Owner",
    "PendingServerEmission",
    "RegisteredSubnetCounter",
    "RevealPeriodEpochs",
    "SubnetEpochConsensus",
    "SubnetOwner",
    "SubnetOwnerHotkey",
    "SubnetworkN",
    "Tempo",
    "TotalHotkeyAlpha",
    "Uids",
    "ValidatorPermit",
    "Weights",
    "WeightsSetRateLimit",
    "WeightsVersionKey",
];
const EVENTS: [&str; 2] = ["IncentiveAlphaEmittedToMiners", "TimelockedWeightsRevealed"];
const OTHER_STORAGE: [(&str, &str); 2] = [("Timestamp", "Now"), ("Drand", "LastStoredRound")];

fn decode(bytes: &[u8]) -> Metadata {
    Metadata::decode_from(bytes).unwrap()
}

#[test]
fn strict_checks_pass_on_the_finney_metadata() {
    assert!(spec498::is_codegen_valid_for(&decode(FINNEY)));
}

#[test]
fn strict_checks_refuse_the_localnet_metadata() {
    let localnet = decode(LOCALNET);
    assert!(!spec498::is_codegen_valid_for(&localnet));
    let module = localnet.pallet_by_name("SubtensorModule").unwrap();
    assert!(module.call_variant_by_name("faucet").is_some(), "the fixture is the localnet build");
}

/// The storage entry's hashers, key types and value type, without its default value.
fn shape(m: &Metadata, pallet: &str, entry: &str) -> (Vec<String>, [u8; 32]) {
    let e = m.pallet_by_name(pallet).unwrap().storage().unwrap().entry_by_name(entry).unwrap();
    let keys = e.keys().map(|k| format!("{:?} {:?}", k.hasher, m.type_hash(k.key_id))).collect();
    (keys, m.type_hash(e.value_ty()).unwrap())
}

#[test]
fn what_the_client_uses_has_the_same_index_and_shape_on_both() {
    let (finney, localnet) = (decode(FINNEY), decode(LOCALNET));
    let (f, l) = (
        finney.pallet_by_name("SubtensorModule").unwrap(),
        localnet.pallet_by_name("SubtensorModule").unwrap(),
    );
    assert_eq!(f.call_index(), l.call_index());
    for call in CALLS {
        let (fv, lv) =
            (f.call_variant_by_name(call).unwrap(), l.call_variant_by_name(call).unwrap());
        assert_eq!(fv.index, lv.index, "{call} index");
        assert_eq!(f.call_hash(call), l.call_hash(call), "{call} shape");
    }
    assert_eq!(f.event_index(), l.event_index());
    for event in EVENTS {
        // The variant's index and its fields' types, as the decoder reads them.
        let shape = |m: &Metadata, p: &subxt::metadata::PalletMetadata<'_>| {
            let v = p.event_variants().unwrap().iter().find(|v| v.name == event).unwrap();
            let fields: Vec<_> = v.fields.iter().map(|x| m.type_hash(x.ty.id)).collect();
            (v.index, fields)
        };
        assert_eq!(shape(&finney, &f), shape(&localnet, &l), "{event}");
    }
    let entries = SUBTENSOR_STORAGE.iter().map(|e| ("SubtensorModule", *e)).chain(OTHER_STORAGE);
    for (pallet, entry) in entries {
        assert_eq!(shape(&finney, pallet, entry), shape(&localnet, pallet, entry), "{entry}");
    }
}
