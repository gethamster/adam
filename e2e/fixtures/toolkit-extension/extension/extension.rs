//! Extension package declaration (toolkit-extension).
//!
//! Port of eve's `extension/extension.ts`:
//!
//! ```ts
//! export default defineExtension({
//!   config: z.object({
//!     apiKey: z.string(),
//!     tier: z.string().default("free"),
//!   }),
//! });
//! ```
//!
//! This file's presence at the extension's source root is required — `adam extension build`
//! (`adam_extension::build_extension`) mirrors eve's `discoverFlatModuleSource({ slotName:
//! "extension" })` check and fails without it — but `adam-discover`'s manifest never wires it into
//! the generated module tree the way `tools/`/`skills/`/`lib/` files are (there is no
//! `defineExtension`-equivalent top-level macro yet); `crate::src::lib` declares it as a plain
//! `#[path]` module by hand so the rest of this crate can use it.
//!
//! A typed config is a plain `serde`/`schemars`-derived struct, with its JSON Schema written to
//! `adam-extension.schema.json` at the crate root (read by `adam_build` and stored on the
//! generated `ExtensionPackage::config_schema`, the compiled analogue of eve's
//! `defineExtension({ config: z.object(...) })`). The consuming agent's mount
//! (`adam::mount!(toolkit_extension, Config { .. })`) is validated against that schema and bound
//! by the runtime when it hydrates the compiled agent; [`config`] reads it back through this
//! crate's own `PACKAGE` — eve's `import extension from "../extension"; extension.config`.

use adam::prelude::*;

/// Mirrors eve's `defineExtension({ config: z.object({ apiKey: z.string(), tier: z.string()
/// .default("free") }) })`. `apiKey`/`tier` stay camelCase (`serde(rename_all = "camelCase")`) to
/// match eve's own zod schema property names on the wire.
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Config {
    pub api_key: String,
    #[serde(default = "default_tier")]
    pub tier: String,
}

fn default_tier() -> String {
    "free".to_string()
}

/// The configuration the consuming agent bound at its mount site (eve's `extension.config`).
///
/// Errors when no mount has bound one and the schema has required fields, as eve's
/// `extension.config` getter throws `Invalid extension config` in that case.
pub fn config() -> Result<std::sync::Arc<Config>, adam::ExtensionConfigError> {
    crate::PACKAGE.config::<Config>()
}

/// Re-exported for ergonomic access from tool modules (`crate::extension::brand::PROVIDER`).
/// `extension/lib/brand.rs` is generated into `crate::__adam_extension_modules::lib::brand` by
/// `adam-build`'s codegen (see that file's own doc comment for why it lands there rather than as a
/// sibling of this hand-declared `extension` module).
pub use crate::__adam_extension_modules::lib::brand;
