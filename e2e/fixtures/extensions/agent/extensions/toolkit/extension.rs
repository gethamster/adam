//! Port of eve's `agent/extensions/toolkit/extension.ts`:
//!
//! ```ts
//! import toolkit from "toolkit-extension";
//!
//! export default toolkit({ apiKey: "sk-e2e-toolkit", tier: "pro" });
//! ```
//!
//! A directory mount (`extensions/toolkit/`) rather than a flat file, so the sibling
//! `tools/toolkit_ping.rs` in this same directory overrides the mounted extension's own
//! `toolkit_ping` tool (see `crates/adam-discover/src/discover_agent.rs`'s
//! `collect_extension_mounts`, `overrides_root`).
//!
//! `toolkit-extension`'s bound configuration is not yet threaded through automatically by
//! `adam::mount_with_config` (see `toolkit-extension/extension/extension.rs`'s module doc comment:
//! "adam's consumer side (`adam::mount!(toolkit_extension, Config { .. })`) does not yet call back
//! into a mounted extension crate to populate a hook like this automatically ... whatever boots
//! this extension ... calls `set_config` once, before any tool in this crate reads `config`").
//! This file is that boot site: it hand-expands what `adam::mount!(toolkit_extension, Config {
//! .. })` generates (see `crates/adam-macros/src/simple.rs::expand_mount`) so it can call
//! `toolkit_extension::extension::set_config` first.
pub fn __adam_default() -> ::adam::Export {
    toolkit_extension::extension::set_config(toolkit_extension::extension::Config {
        api_key: "sk-e2e-toolkit".to_string(),
        tier: "pro".to_string(),
    });
    ::adam::Export::Extension(::std::sync::Arc::new(::adam::__private::mount_with_config(
        &toolkit_extension::PACKAGE,
        toolkit_extension::extension::Config {
            api_key: "sk-e2e-toolkit".to_string(),
            tier: "pro".to_string(),
        },
    )))
}
