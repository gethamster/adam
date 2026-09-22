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
//! `collect_extension_mounts`, `overrides_root`). The runtime validates this config against
//! `toolkit-extension`'s declared schema and binds it for the extension's tools to read.

adam::mount!(
    toolkit_extension,
    toolkit_extension::extension::Config {
        api_key: "sk-e2e-toolkit".to_string(),
        tier: "pro".to_string(),
    }
);
