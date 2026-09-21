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
//! Per `docs/extensions.md` ("Add configuration and contributions"): a typed config is a plain
//! `serde`/`schemars`-derived struct, with its JSON Schema written to `adam-extension.schema.json`
//! at the crate root (read by `adam_build` and stored on the generated `ExtensionPackage`,
//! `adam-build`'s compiled analogue of eve's `defineExtension({ config: z.object(...) })`) — see
//! this crate root's `adam-extension.schema.json`. "Contributions read the validated configuration
//! through whatever handle your crate exposes for it ... adam has no `extension.config` runtime
//! singleton macro of its own; that plumbing is ordinary Rust." The `OnceLock` below is that
//! handle: it mirrors eve's `import extension from "../extension"; extension.config`, which reads
//! the config eve's mount machinery already bound by the time any tool executes. adam's consumer
//! side (`adam::mount!(toolkit_extension, Config { .. })`) does not yet call back into a mounted
//! extension crate to populate a hook like this automatically — wiring that is tracked as the same
//! documented gap `crates/adam-extension/src/config_access.rs`'s module doc comment describes for
//! `ctx.extension_config::<C>()` ("TODO(adam-runtime): call `config_access::set_extension_config`
//! ... once the session tier exists"). Until then, whatever boots this extension (a consuming
//! agent's startup wiring, or a test) calls [`set_config`] once, before any tool in this crate
//! reads [`config`].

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

/// The configuration a consuming agent bound this extension with. `OnceLock` because a mounted
/// extension's config is fixed for the process's lifetime once set — see the module doc comment.
static CONFIG: std::sync::OnceLock<Config> = std::sync::OnceLock::new();

/// Sets this extension's bound configuration. Idempotent: a second call is a silent no-op (the
/// first bound value wins), matching a `OnceLock`'s own semantics.
pub fn set_config(config: Config) {
    let _ = CONFIG.set(config);
}

/// Returns the bound configuration.
///
/// # Panics
///
/// Panics when [`set_config`] was never called — mirrors eve's `extension.config` always being
/// populated by mount time before any tool executes; nothing in this crate should read `config()`
/// before that has happened.
pub fn config() -> &'static Config {
    CONFIG.get().expect(
        "toolkit-extension: extension/extension.rs::set_config was not called before a tool read the config",
    )
}

/// Re-exported for ergonomic access from tool modules (`crate::extension::brand::PROVIDER`).
/// `extension/lib/brand.rs` is generated into `crate::__adam_extension_modules::lib::brand` by
/// `adam-build`'s codegen (see that file's own doc comment for why it lands there rather than as a
/// sibling of this hand-declared `extension` module).
pub use crate::__adam_extension_modules::lib::brand;
