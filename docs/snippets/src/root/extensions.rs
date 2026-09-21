//! Snippets for `docs/extensions.md`.
//!
//! `adam::mount!(..)` and `adam::extension!()` cannot be exercised here: `mount!` needs a real
//! `<crate>::PACKAGE` static that only exists in an extension crate with its own `build.rs`
//! running `adam_build::extension()`, and `extension!()` itself expands to an
//! `include!(concat!(env!("OUT_DIR"), ...))` — the same two-macro OUT_DIR caveat that rules out
//! `adam::main!()` from this crate (see `docs/getting-started.md`). What *is* genuinely
//! compilable outside a full extension crate is the consumer-side config type an extension author
//! hands its consumers, and the JSON Schema `adam-extension.schema.json` a build reads to
//! populate `ExtensionPackage::config_schema` (the `defineExtension({ config: z.object(...) })`
//! equivalent) — both shown below.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The config an extension author's crate would expose to consumers, e.g.
/// `@acme/crm`'s `defineExtension({ config: z.object({ apiKey, baseUrl }) })` ported to adam:
/// a plain typed struct, validated the same way any tool's `Input` is.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
pub struct CrmConfig {
    pub api_key: String,
    #[serde(default = "default_base_url")]
    pub base_url: String,
}

fn default_base_url() -> String {
    "https://api.acme.example".to_string()
}

/// The JSON Schema a build reads from the extension crate root's `adam-extension.schema.json`
/// (see `adam_build`'s `read_optional(manifest_dir.join("adam-extension.schema.json"))`) to
/// populate the generated `PACKAGE.config_schema` a consumer's `mount!(crm, Config { .. })` call
/// is checked against.
pub fn crm_config_schema() -> schemars::Schema {
    schemars::schema_for!(CrmConfig)
}

#[cfg(test)]
mod tests {
    #[test]
    fn schema_names_both_fields() {
        let schema = super::crm_config_schema();
        let text = serde_json::to_string(&schema).unwrap();
        assert!(text.contains("api_key"));
        assert!(text.contains("base_url"));
    }
}
