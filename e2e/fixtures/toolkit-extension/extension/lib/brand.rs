//! Shared helper: proves an extension bundles its own `extension/lib/` modules into its tools.
//!
//! Port of eve's `extension/lib/brand.ts`. A plain, non-default-exporting helper module — eve's
//! `lib/*.ts` files carry no `defineX` wrapper, just ordinary exports other slot modules import.
//! `adam-discover` classifies `lib/**` as a directory of "module-only helper sources" that are
//! never expected to produce a framework contribution (see `crates/adam-discover/src/
//! lib_sources.rs`); this file is `mod`-declared into the generated module tree the same way a
//! tool or hook is (`adam-build`'s codegen), but — unlike those — is not required to define a
//! `pub fn __adam_default() -> adam::Export`, since nothing in the compiler ever reads an entry
//! from a discovery manifest's `lib` list (confirmed by grep: the only other reference is a
//! presence check in `adam-compiler`'s remote-subagent validation). It is simply compiled, ordinary
//! Rust that other modules in this crate `use`.

pub const PROVIDER: &str = "toolkit";

/// Prefixes a value with the provider name, e.g. `stamp("forecast-ok-9F4Q")`.
pub fn stamp(value: &str) -> String {
    format!("{PROVIDER}-{value}")
}
