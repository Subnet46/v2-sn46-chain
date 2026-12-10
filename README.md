# sn46-chain

The chain as the validator's signer and watchdog use it: reads, weight rows and commit-reveal,
behind one trait with two implementations. Every call names a node by URL; nothing here picks a
network.

- `ChainClient`: the narrow set of reads (runtime, head, subnet parameters, metagraph, weights,
  pending emission, the miners' emission of an epoch, drand round, all also at a past block) and writes (`set_weights`, `commit_row`).
- `live::LiveChain`: the subxt client, generated from `metadata/spec-501.scale`. It serves any
  runtime that leaves the items it uses (`live::USED`) as they were; every read and write checks its
  block's runtime once per spec and refuses one that changed such an item, naming it.
- `fake::FakeChain`: an in-memory model of the rules observed on spec 497: the pool split by prefix
  floors and stake dividends paid to staked UIDs, the weights rate limit,
  who may write under null consensus, commit-reveal timing, and row expiry.
- `reveal`: commit-reveal v4: a row encrypted to a future drand round (`choose_round`, `encrypt`).
- Helpers: `next_boundary`, `blocks_to_boundary`, `activity_cutoff_blocks`, `row_lists`.

## Build and test

```sh
cargo test
SN46_LOCALNET_URL=ws://127.0.0.1:<port> SN46_LOCALNET_STATE=<state.json> cargo test   # live tests
```

The live tests run only against a local subtensor node (the URL must be `127.0.0.1` or
`localhost`) and its state file from the workspace's `scripts/v2-chain/localnet.sh`; without both
variables they print SKIPPED and pass. Full house checks:
`scripts/check-rust-quality.py --root <this clone>` from the v2 workspace.

Used by `sn46-validator`, `v2-sn46-epoch` and `sn46-control`. Decisions: ADR 0009 (payout
schedule), 0019 (only traits with two implementations).
