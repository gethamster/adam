//! Compile-checked Rust snippets backing `docs/`.
//!
//! Every module here mirrors one `docs/<dir>/` directory. Each fenced ```rust code block in the
//! corresponding `.md` page is a verbatim (or near-verbatim, trimmed for prose) copy of an item
//! defined in this crate, so a sample cannot silently rot: `cargo test -p docs-snippets` builds
//! this crate and runs its doctests, and CI treats a failure here as a docs bug.
//!
//! What lives here vs. what stays prose-only in the docs:
//! - Anything expressible as ordinary Rust (tool/agent/channel/skill/schedule/hook definitions,
//!   client SDK calls, connection/memory/sandbox/evals/catalog usage, protocol JSON shapes) is a
//!   real item in this crate.
//! - `adam::main!()` and `adam::extension!()` expand to `include!(concat!(env!("OUT_DIR"), ...))`
//!   and only compile inside a crate with a `build.rs` that ran `adam_build::agent()` /
//!   `adam_build::extension()` — they cannot be exercised from a plain library crate. Pages that
//!   show a full project layout (`getting-started`, `tutorial/*`, `concepts/project-structure`)
//!   instead point at the real, already-compiled `e2e/fixtures/hello` and
//!   `examples/weather-agent` crates, which are the actual compile gate for that shape.
//! - Shell sessions, TOML/JSON configuration, and cron expressions are not Rust and are left as
//!   plain fenced blocks (` ```bash `, ` ```toml `, ` ```json `) in the docs themselves.

// Snippets deliberately show the idioms the docs teach: reading env-driven configuration
// (`std::env::var`), building request structs field by field after `Default::default()`, and
// returning the framework's large error enums from examples. Those are documentation choices,
// not runtime seams, so the workspace's disallowed-methods/style lints are relaxed here only.
#![allow(
    clippy::disallowed_methods,
    clippy::field_reassign_with_default,
    clippy::result_large_err
)]
#![allow(dead_code, unused_variables, unused_imports, unused_mut)]

pub mod channels;
pub mod concepts;
pub mod connections;
pub mod evals;
pub mod guides;
pub mod memory;
pub mod patterns;
pub mod protocols;
pub mod reference;
pub mod root;
pub mod subagents;
pub mod tools;
pub mod tutorial;
