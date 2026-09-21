//! Extension package declaration (js-only-extension), port of eve's
//! `e2e/fixtures/js-only-extension/extension/extension.js`:
//!
//! ```js
//! import { defineExtension } from "eve/extension";
//!
//! export default defineExtension();
//! ```
//!
//! This file's presence at the extension's source root is required — `adam extension build`
//! mirrors eve's `discoverFlatModuleSource({ slotName: "extension" })` check and fails without it
//! — but nothing reads its contents yet: adam has no `defineExtension`-equivalent top-level macro
//! today. Package identity comes from this crate's `Cargo.toml` `[package].name`.
