`spec-497.scale`: runtime metadata V16 of node-subtensor spec 497, as subxt fetches it
(`state_call Metadata_metadata_at_version(16)`, the `OpaqueMetadata` bytes without the option and
length prefix), read-only from finney (`entrypoint-finney.opentensor.ai`, finalized block
`0xb081954c…ee50`) on 2 Dec 2026; testnet served the same bytes (sha256 `25f5507b…ef55`).
Not `state_getMetadata`: that serves V14, whose hash differs, so the start-up check would refuse a
node running exactly this runtime.

The strict start-up check (`spec497::is_codegen_valid_for`) passes on finney and testnet and refuses
a localnet build (it adds `SubtensorModule.faucet` and changes storage defaults); localnet nodes
such as the DO test chain run with `chain_checks = "localnet"`. `tests/metadata.rs` holds both
facts, against this file and the earlier localnet blob in `tests/fixtures/`.
