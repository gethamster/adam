//! Regression goldens over eve's committed e2e fixture agents, discovered with the eve grammar.
//!
//! The eve checkout is not vendored (no TypeScript is carried into this repository); point
//! `ADAM_EVE_CLONE` at a clone of <https://github.com/vercel/eve> to run. Without it the test is
//! skipped. Snapshots normalize the clone root to `<eve>` so they are machine-independent.

use adam_discover::discover_agent::{DiscoverAgentInput, discover_agent};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project::resolve_discovery_project;
use adam_discover::{DiscoverContext, DiskProjectSource};

const FIXTURES: &[&str] = &[
    "agent-agent-tool-controls",
    "agent-authored-bundling",
    "agent-background-tools",
    "agent-basic-runtime",
    "agent-cancellation",
    "agent-channels",
    "agent-compaction-envelope",
    "agent-compaction-measured",
    "agent-compaction-regressions",
    "agent-dynamic-model-session",
    "agent-evaluate",
    "agent-memory",
    "agent-model",
    "agent-openapi-swagger",
    "agent-pending-approval-projection",
    "agent-prompt-cache",
    "agent-router",
    "agent-schedules",
    "agent-self-modification",
    "agent-session-limits",
    "agent-session-timeout",
    "agent-skills",
    "agent-subagents",
    "agent-subagents-hitl",
    "agent-task-reporting",
    "agent-tools",
    "agent-tools-hitl",
    "agent-tools-hitl-openai",
    "agent-tools-sandbox",
    "agent-workflow-stress",
    "agent-workflow-tools",
    "dist-extensions",
    "extensions",
];

#[test]
#[allow(clippy::disallowed_methods)]
fn discovers_every_eve_e2e_fixture_agent() {
    let Ok(clone) = std::env::var("ADAM_EVE_CLONE") else {
        eprintln!("ADAM_EVE_CLONE not set; skipping eve fixture goldens");
        return;
    };
    let clone = clone.trim_end_matches('/').to_string();
    let source = DiskProjectSource;
    let grammar = ModuleGrammar::eve();
    let cx = DiscoverContext::new(&source, &grammar);

    for fixture in FIXTURES {
        let app_root = format!("{clone}/e2e/fixtures/{fixture}");
        let project = resolve_discovery_project(cx, &app_root)
            .unwrap_or_else(|error| panic!("{fixture}: {error}"));
        let result = discover_agent(
            DiscoverAgentInput::new(&project.agent_root, &project.app_root)
                .source(&source)
                .grammar(&grammar),
        )
        .unwrap_or_else(|error| panic!("{fixture}: {error}"));
        let mut text = serde_json::to_string_pretty(&serde_json::json!({
            "diagnostics": result.diagnostics,
            "manifest": result.manifest,
        }))
        .unwrap();
        text = text.replace(&clone, "<eve>");
        insta::with_settings!({ snapshot_suffix => *fixture, prepend_module_to_snapshot => false }, {
            insta::assert_snapshot!("eve_fixture", text);
        });
    }
}
