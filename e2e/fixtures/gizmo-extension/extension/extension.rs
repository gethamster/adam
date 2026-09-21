//! Extension package declaration (gizmo-extension).
//!
//! Port of eve's `e2e/fixtures/gizmo-extension/extension/extension.ts`:
//!
//! ```ts
//! import { defineExtension } from "eve/extension";
//!
//! // No consumer config, so a bare defineExtension() — consumers mount it with a
//! // bare re-export.
//! export default defineExtension();
//! ```
//!
//! adam has no `defineExtension`-equivalent top-level macro yet (see the TODO below, carried over
//! from `adam-extension`'s `extension.rs.jinja` scaffold template) — this file's presence at the
//! extension's source root is still required, since `adam extension build`
//! (`adam-extension::build_extension`) mirrors eve's `discoverFlatModuleSource({ slotName:
//! "extension" })` check and fails without it. Package identity comes from this crate's
//! `Cargo.toml` `[package].name` ("gizmo-extension", matching eve's `package.json` `"name"`); eve's
//! bare, config-less `defineExtension()` has no mount-configuration schema, so — like the eve
//! source — nothing here declares one. Package-level authoring instructions live alongside this
//! file at `extension/instructions.md`, ported 1:1 from eve's.
//!
//! TODO(adam-definitions / adam-macros): once a package-level extension declaration macro exists,
//! replace this comment with a call to it, e.g. `adam::extension_package! { description: "..." }`.
