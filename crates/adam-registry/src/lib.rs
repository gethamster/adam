//! shadcn-style registry client for adam agent crates: install, search, list and view registry
//! items (port of eve's `cli/commands/registry*.ts`).
//!
//! Library entry points only — no CLI/TUI. A future `adam-cli` wraps [`add_item`], [`search()`],
//! [`list()`], [`show()`] and [`add_registry_mappings`] in `clap` subcommands.

#![forbid(unsafe_code)]

pub mod add;
pub mod address;
pub mod config;
pub mod dependency_edit;
pub mod embedded;
pub mod error;
pub mod io;
pub mod item;
pub mod list;
pub mod metadata;
pub mod presentation;
pub mod search;
pub mod show;
pub mod transaction;

pub use add::{
    ADD_SUGGESTION_LIMIT, AddOptions, AddOutcome, add_item, add_suggestion_query, add_suggestions,
    assert_compatible_adam_version,
};
pub use config::{RegistryConfig, RegistrySource, add_registry_mappings, read_registry_config};
pub use error::RegistryError;
pub use io::{Io, RealIo};
pub use item::{RegistryItem, RegistryItemFile};
pub use list::list;
pub use search::{RegistryCatalogError, RegistryCatalogItem, RegistryCatalogResult, search};
pub use show::show;
