//! `adam integration setup <kind>` (`register-integration-commands.ts`) and `adam integration
//! list` (not part of eve's CLI surface, added because the setup subcommand needs a way to
//! discover `<kind>` values: it lists the built-in setup flows, whose kinds are what `setup`
//! accepts).
//!
//! `register-integration-commands.test.ts` has 4 runtime cases (`it.each(["app", "user"])`
//! expands to 2), all eve-only (recounted against current eve HEAD, correcting a previous
//! determination that mis-cited a stale title as ported):
//! - "hides the registry-owned command group": eve fully hides `integration`, `integration setup`
//!   and `integration connect` from `--help` (they are meant to run only as a side effect of a
//!   registry item's declared setup flow, never typed by a user). adam deliberately does the
//!   opposite by design: `adam integration setup <kind>` and `adam integration list` are
//!   documented, discoverable, first-class commands (see `docs/install-integrations.md`, the
//!   `help_integration*.snap` snapshots in `adam-cli/tests/snapshots/`, and the "Run a declared
//!   flow with `adam integration setup <kind>`" guidance printed by `adam add`/`adam init`), so
//!   there is no adam equivalent to eve's fully-hidden registry-only surface to port this onto.
//!   `main.rs`'s `integration_help_documents_setup_and_hides_connect` is kept as a regression test
//!   of that adam-specific design (setup documented, no `connect` subcommand exists), not as a
//!   port of this eve case.
//! - "accepts app", "accepts user", "rejects unsupported principal types" (all
//!   `parseConnectPrincipalType`): adapted along with `integration-connect.test.ts` below —
//!   `parseConnectPrincipalType` only feeds the Vercel Connect-specific `connect` subcommand, which
//!   adam does not have.
//!
//! eve's hidden `integration connect <slug> <service>` is Vercel Connect-specific
//! (creation type/connection method/principal type for a Vercel-hosted OAuth broker) and has no
//! adam equivalent: adam's OAuth broker (`adam-oauth`, decision 11) is a different, self-hosted
//! design with no CLI-driven "connect" step yet. `integration-connect.test.ts`'s 8 cases are
//! adapted, not ported (they all exercise `setupConnectionConnector`/`updateConnectionConnectorUid`
//! against a Vercel-hosted connector and an `ensureVercelProject`/`readProjectLink` project link):
//! - "provisions and patches an installed connection"
//! - "passes connector creation options to setup"
//! - "links an unlinked project before connector setup"
//! - "requires a linked project without starting interactive resolution"
//! - "keeps a cancelled project link as a clean setup cancellation"
//! - "emits a structured linked-project prerequisite non-interactively"
//! - "does not create an interactive prompter for a non-interactive command"
//! - "cleans up a newly-created connector when the installed file cannot be patched"
//!
//! `integration-setup.test.ts`'s 8 cases are ported: `AdamSetupBridge::integration_setup`
//! (`bridge.rs`) resolves a workspace member's shared project root, wires a headless
//! `beginExternalAction` (`adam_setup::integrations::shared::ui::headless_begin_external_action`)
//! and hands a driven run's terminal result to a parent registry-setup process
//! (`adam_setup::registry_setup::is_driven_by_parent_setup_process`) instead of printing it —
//! all three were real gaps this branch fixed, not just missing tests. See `bridge.rs`'s and
//! `adam-setup/src/api.rs`'s test modules and `adam-cli/tests/setup_answers.rs` for where each
//! case lives.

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
