//! The strict check serves a runtime as long as every item the client uses ([`USED`]) is as the
//! compiled metadata (finney spec 501) describes it. Finney's own earlier specs 498 and 499 pass:
//! their upgrades changed nothing the client uses, and each needed a release only because the old
//! check compared the whole metadata. The localnet build is refused (changed storage defaults);
//! under `chain_checks = "localnet"` it still fits, since every call and entry the client uses has
//! the same index and shape on both (storage read without its hash).

use sn46_chain::live::{USED, compatible};
use subxt::Metadata;

const FINNEY: &[u8] = include_bytes!("../metadata/spec-501.scale");
const FINNEY_499: &[u8] = include_bytes!("fixtures/finney-spec-499.scale");
const FINNEY_498: &[u8] = include_bytes!("fixtures/finney-spec-498.scale");
const LOCALNET: &[u8] = include_bytes!("fixtures/localnet-spec-497.scale");

fn decode(bytes: &[u8]) -> Metadata {
    Metadata::decode_from(bytes).unwrap()
}

#[test]
fn the_compiled_runtime_and_finneys_earlier_ones_are_served() {
    assert_eq!(compatible(&decode(FINNEY)), Ok(()));
    assert_eq!(compatible(&decode(FINNEY_499)), Ok(()), "the 501 upgrade needed no release");
    assert_eq!(compatible(&decode(FINNEY_498)), Ok(()), "nor did 499");
}

#[test]
fn a_runtime_that_changed_a_used_item_is_refused_naming_it() {
    let localnet = decode(LOCALNET);
    let module = localnet.pallet_by_name("SubtensorModule").unwrap();
    assert!(module.call_variant_by_name("faucet").is_some(), "the fixture is the localnet build");
    let item = compatible(&localnet).unwrap_err();
    assert!(USED.storage.iter().any(|(_, entry)| *entry == item), "a storage default: {item}");
}

#[test]
fn a_runtime_without_a_used_item_is_refused_naming_it() {
    // Spec 501 without its commit call: the metadata of a runtime that dropped it.
    let mut bytes = FINNEY.to_vec();
    let name = b"commit_timelocked_weights";
    let at = bytes.windows(name.len()).position(|w| w == name).unwrap();
    bytes[at] = b'x';
    let item = compatible(&decode(&bytes)).unwrap_err();
    assert_eq!(item, "commit_timelocked_weights");
}

/// The storage entry's hashers, key types and value type, without its default value.
fn shape(m: &Metadata, pallet: &str, entry: &str) -> (Vec<String>, [u8; 32]) {
    let e = m.pallet_by_name(pallet).unwrap().storage().unwrap().entry_by_name(entry).unwrap();
    let keys = e.keys().map(|k| format!("{:?} {:?}", k.hasher, m.type_hash(k.key_id))).collect();
    (keys, m.type_hash(e.value_ty()).unwrap())
}

#[test]
fn what_the_client_uses_has_the_same_index_and_shape_on_finney_and_the_localnet() {
    let (finney, localnet) = (decode(FINNEY), decode(LOCALNET));
    let (f, l) = (
        finney.pallet_by_name("SubtensorModule").unwrap(),
        localnet.pallet_by_name("SubtensorModule").unwrap(),
    );
    assert_eq!(f.call_index(), l.call_index());
    for call in USED.calls {
        let (fv, lv) =
            (f.call_variant_by_name(call).unwrap(), l.call_variant_by_name(call).unwrap());
        assert_eq!(fv.index, lv.index, "{call} index");
        assert_eq!(f.call_hash(call), l.call_hash(call), "{call} shape");
    }
    assert_eq!(f.event_index(), l.event_index());
    for (_, event) in USED.events.iter().filter(|(pallet, _)| *pallet == "SubtensorModule") {
        // The variant's index and its fields' types, as the decoder reads them.
        let shape = |m: &Metadata, p: &subxt::metadata::PalletMetadata<'_>| {
            let v = p.event_variants().unwrap().iter().find(|v| v.name == *event).unwrap();
            let fields: Vec<_> = v.fields.iter().map(|x| m.type_hash(x.ty.id)).collect();
            (v.index, fields)
        };
        assert_eq!(shape(&finney, &f), shape(&localnet, &l), "{event}");
    }
    for (pallet, entry) in USED.storage {
        assert_eq!(shape(&finney, pallet, entry), shape(&localnet, pallet, entry), "{entry}");
    }
}

/// Spec 501 with every `name` renamed by its last letter.
fn renamed(name: &[u8]) -> Metadata {
    let mut bytes = FINNEY.to_vec();
    let mut at = 0;
    while let Some(found) = bytes[at..].windows(name.len()).position(|w| w == name) {
        bytes[at + found + name.len() - 1] ^= 1;
        at += found + name.len();
    }
    decode(&bytes)
}

#[test]
fn a_runtime_that_signs_or_submits_writes_differently_is_refused() {
    assert_eq!(compatible(&renamed(b"CheckNonce")), Err("transaction extensions"));
    assert_eq!(compatible(&renamed(b"AccountNonceApi")), Err("AccountNonceApi"));
    assert_eq!(compatible(&renamed(b"ExtrinsicFailed")), Err("ExtrinsicFailed"));
    assert_eq!(compatible(&renamed(b"\x18Events")), Err("System.Events"), "the entry's name");
}
