//! Runtime authored-module bundling probe (eve's `agent/tools/bundle_probe.ts`). Ports the same
//! three pinned behaviours as `agent/instructions.rs`, but at tool-execution time instead of
//! agent-config time, proving embedded assets and the shared `lib/` module resolve identically
//! from either module kind:
//!
//! - a binary authored asset (`authored-assets/runtime.bin`, eve: a bundler-rewritten `import`
//!   that resolves to a `data:` URL) — `include_bytes!` embeds the exact bytes at build time; this
//!   tool base64-encodes them into the same `data:application/octet-stream;base64,...` shape eve's
//!   bundler produces, so the eval can assert byte-for-byte parity with eve's fixture data;
//! - a raw-text authored asset (`authored-assets/runtime.txt`, eve: `?raw` import) via
//!   `include_str!`;
//! - the shared `lib/` module marker, imported the same way `instructions.rs` does.

use adam::prelude::*;

const RUNTIME_BINARY: &[u8] = include_bytes!("../../authored-assets/runtime.bin");
const RUNTIME_TEXT: &str = include_str!("../../authored-assets/runtime.txt");

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub binary_asset: String,
    pub raw_text: String,
    pub shared_module: String,
}

/// E2E bundling probe. Call only when the user sends AUTHORED-BUNDLING-PROBE.
#[adam::tool]
pub async fn bundle_probe() -> Result<Output, anyhow::Error> {
    use base64::Engine as _;
    let binary_asset = format!(
        "data:application/octet-stream;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(RUNTIME_BINARY)
    );
    Ok(Output {
        binary_asset,
        raw_text: RUNTIME_TEXT.to_string(),
        shared_module: crate::__adam_modules::lib::shared::SHARED_MODULE_MARKER.to_string(),
    })
}
