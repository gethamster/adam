//! `adam integration setup <kind>` (`register-integration-commands.ts`) and `adam integration
//! list` (a read of `adam-catalog`; not part of eve's CLI surface, added because the setup
//! subcommand needs a way to discover `<kind>` values -- eve's equivalent lives in its docs
//! gallery, which adam has no CLI-reachable analog of yet).
//!
//! eve's hidden `integration connect <slug> <service>` is Vercel Connect-specific
//! (creation type/connection method/principal type for a Vercel-hosted OAuth broker) and has no
//! adam equivalent: adam's OAuth broker (`adam-oauth`, decision 11) is a different, self-hosted
//! design with no CLI-driven "connect" step yet. Not ported; see the crate's final report.

use std::path::Path;

use adam_catalog::catalog;

use crate::bridge::{IntegrationSetupOptions, SetupBridge};
use crate::project::resolve_project;
use crate::ui::{Row, Theme, render_section};

pub fn setup(
    root: &str,
    kind: &str,
    options: IntegrationSetupOptions,
    bridge: &dyn SetupBridge,
) -> anyhow::Result<i32> {
    let project = resolve_project(root)?;
    bridge.integration_setup(Path::new(&project.app_root), kind, &options)
}

pub fn list(json: bool) -> anyhow::Result<i32> {
    let entries = catalog().entries();
    if json {
        println!("{}", serde_json::to_string_pretty(entries)?);
        return Ok(0);
    }
    let theme = Theme::detect();
    let rows: Vec<Row> = entries
        .iter()
        .map(|entry| Row::new(&entry.slug, format!("{} — {}", entry.name, entry.tagline)))
        .collect();
    println!("{}", render_section(&theme, "Integrations", &rows));
    Ok(0)
}
