//! `adam integration setup <kind>` (`register-integration-commands.ts`) and `adam integration
//! list` (not part of eve's CLI surface, added because the setup subcommand needs a way to
//! discover `<kind>` values: it lists the built-in setup flows, whose kinds are what `setup`
//! accepts).
//!
//! eve's hidden `integration connect <slug> <service>` is Vercel Connect-specific
//! (creation type/connection method/principal type for a Vercel-hosted OAuth broker) and has no
//! adam equivalent: adam's OAuth broker (`adam-oauth`, decision 11) is a different, self-hosted
//! design with no CLI-driven "connect" step yet. Not ported; see the crate's final report.

use std::path::Path;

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

/// The built-in setup flows `adam integration setup <kind>` accepts, as `(kind, label, hint)`
/// in canonical picker order (`SETUP_INTEGRATIONS`). These are registry setup names such as
/// `file-memory` or `web`, not integration-catalog slugs.
pub fn setup_kinds() -> Vec<(&'static str, &'static str, Option<&'static str>)> {
    adam_setup::integrations::setup_integrations()
        .into_iter()
        .map(|integration| (integration.kind, integration.label, integration.hint))
        .collect()
}

pub fn list(json: bool) -> anyhow::Result<i32> {
    let kinds = setup_kinds();
    if json {
        let value: Vec<_> = kinds
            .iter()
            .map(|(kind, label, hint)| serde_json::json!({ "kind": kind, "label": label, "hint": hint }))
            .collect();
        println!("{}", serde_json::to_string_pretty(&value)?);
        return Ok(0);
    }
    let theme = Theme::detect();
    let rows: Vec<Row> = kinds
        .iter()
        .map(|(kind, label, hint)| {
            let text = match hint {
                Some(hint) => format!("{label} — {hint}"),
                None => (*label).to_string(),
            };
            Row::new(kind, text)
        })
        .collect();
    println!(
        "{}",
        render_section(&theme, "Integration setup flows", &rows)
    );
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_listed_kind_resolves_to_a_setup_flow() {
        let kinds = setup_kinds();
        assert!(kinds.iter().any(|(kind, ..)| *kind == "file-memory"));
        assert!(kinds.iter().any(|(kind, ..)| *kind == "slack"));
        for (kind, ..) in kinds {
            assert!(
                adam_setup::integrations::setup_integration(kind).is_ok(),
                "{kind}"
            );
        }
    }
}
