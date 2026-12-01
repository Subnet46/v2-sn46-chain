# sn46-chain

The chain as the signer and the watchdog use it: reads, weight rows, commit-reveal; a subxt client and an in-memory fake.

Split out of `sn46-validator` with its history (ADR 0023); the services pin it by git revision.

Checks: `../../scripts/check-rust-quality.py --root <this clone>` from the v2 workspace (fmt, house rules, clippy, tests, canary build, nested builds). House style: sn46-shared's `STYLE.md`.
