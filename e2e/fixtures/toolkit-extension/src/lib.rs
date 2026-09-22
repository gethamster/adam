//! `toolkit-extension`: port of eve's `e2e/fixtures/toolkit-extension` — the richest of eve's four
//! extension fixtures (4 tools, a code-authored dynamic skill, a packaged `SKILL.md` skill, a
//! `lib/` helper module, and package-level instructions split into an `instructions/` directory).
//!
//! `extension/extension.rs` is authored, real Rust (the crate's typed config and its `config()`
//! reader over the runtime-bound mount config — see that file's doc comment), but nothing in
//! `adam-discover`'s manifest wires it in automatically the way `tools/`/`skills/`/`lib/` files are (it exists only as a presence marker
//! `adam_extension::build_extension` checks for — see that file's own doc comment). It is declared
//! here, by hand, as an ordinary `#[path]` module so the rest of the crate can reach
//! `crate::extension::{Config, config}`.
#[path = "../extension/extension.rs"]
pub mod extension;

adam::extension!();
