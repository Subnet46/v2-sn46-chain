`spec-501.scale`: runtime metadata V16 of node-subtensor spec 501, as subxt fetches it
(`state_call Metadata_metadata_at_version(16)`, the `OpaqueMetadata` bytes without the option and
length prefix), read-only from finney (`entrypoint-finney.opentensor.ai`, finalized block
`0x04fecbc1…00ad`, 9,694,040) on 10 Dec 2026 (sha256 `5be28afd…0153`). Finney moved from spec 499 to
501 at block 9,693,957 (10 Dec ~19:40 UTC); the spec-499 file it replaces is in git history.
Not `state_getMetadata`: that serves V14, whose hash differs, so the start-up check would refuse a
node running exactly this runtime.

The strict check (`live::compatible`) compares only what the client uses (`live::USED`: storage
entries with their defaults, call arguments, event fields) with this file, on every runtime a read
or write meets. A runtime upgrade that leaves those alone needs no new file and no release (finney
498 and 499 pass, `tests/metadata.rs`); refresh this file only when the check refuses a runtime,
naming the item that changed. It refuses the localnet build (changed storage defaults); localnet
nodes such as the DO test chain (still spec 497) run with `chain_checks = "localnet"`, which checks
the spec number only (`live::LOCALNET_SPECS`). `tests/metadata.rs` also checks that every call and
storage entry the client uses has the same index and shape in finney 501 and the localnet 497
fixture.
