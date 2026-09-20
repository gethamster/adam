# adam

A Rust reimplementation of [eve](https://github.com/vercel/eve), the filesystem-first framework for durable AI agents.
Full feature parity, no TypeScript, one static binary, SQLite/Postgres durability, wire-compatible with `/eve/v1`.

Layout: `crates/*` (one crate per component), `xtask/` (repo tooling), `fixtures/` (goldens), `e2e/` (conformance agents).
