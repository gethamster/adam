//! Producer-side extension packaging for adam: init scaffolding, capability-requirements
//! derivation, and `_manifest.json` distribution build (port of eve's `internal/nitro/host/
//! build-extension.ts`, `extension-capability-requirements.ts`, `extension-distribution.ts`,
//! `compiler/extension-compatibility.ts`'s producer half, and `cli/commands/extension-init.ts`/
//! `extension-build.ts`).
//!
//! The CONSUMER half of the extension contract (parsing `[package.metadata.adam.extension]` +
//! `_manifest.json`, resolving mounts) is already implemented in `adam-discover` — see this
//! crate's module doc comments for exactly which pieces are reused rather than re-implemented.
//!
//! Library entry points only — no CLI of its own. `adam-cli` already wraps [`init_extension`] and
//! [`build_extension()`] in `clap` subcommands: `adam extension init`/`adam extension build`
//! (`crates/adam-cli/src/extension_cmd.rs`).

#![forbid(unsafe_code)]

pub mod ast_scan;
pub mod build_extension;
pub mod capability_requirements;
pub mod config_access;
pub mod contract;
pub mod error;
pub mod init;
pub mod namespacing;

pub use build_extension::{BuildExtensionOutcome, build_extension, build_extension_with};
pub use capability_requirements::derive_extension_capability_requirements;
pub use config_access::{ExtensionConfigAccess, set_extension_config};
pub use contract::{
    ExtensionPackageRoots, read_extension_roots, validate_extension_roots, write_extension_roots,
};
pub use error::{BuildExtensionError, ContractError, InitError};
pub use init::{InitOptions, InitOutcome, init_extension};
pub use namespacing::{EXTENSION_SLUG, namespaced, split_namespaced};
