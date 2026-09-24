//! Ports of eve `setup/flows/model-source-change.scenario.test.ts` against
//! adam's real starting-path discovery and file-editing machinery.
//!
//! `adam-setup`'s `ModelSourceChange` trait is deliberately mock-only (its
//! module doc: "not a dependency of this crate" — `adam-setup` never touches
//! a real filesystem or discovery pass for a model edit); the real
//! production implementations live here instead:
//! [`adam_discover::project::resolve_discovery_project`] resolves an
//! arbitrary starting path to an agent root across exactly eve's three
//! layouts (flat, nested from the app root, nested from the agent directory
//! itself), and [`StaticSourceChange`] (bound to a
//! [`adam_discover::discover_agent::discover_agent`]-produced manifest)
//! rewrites `agent.rs` on the real filesystem and reads it back — eve's
//! `changeAgentModel`/`changeAgentModelSettings`/`readAuthoredModelSelection`
//! sequence, adapted to adam's `openai-api`/`anthropic-api` helper-prefixed
//! slugs (the same convention `apply_model_selection_eve_ports.rs` already
//! ports).
//!
//! eve's second case ("applies catalog-validated selections while
//! preserving source guards") asserts a dynamic (non-static) model
//! expression is rejected without ever calling the Gateway catalog, and a
//! static one is accepted. `adam-source-change` has no HTTP client at all
//! (see its `Cargo.toml`), so "no catalog request" holds by construction for
//! both outcomes here — there is no seam to mock a catalog through in the
//! first place, unlike eve's mocked global `fetch`.

use adam_discover::discover_agent::{DiscoverAgentInput, discover_agent};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project::resolve_discovery_project;
use adam_discover::project_source::DiskProjectSource;
use adam_discover::{DiscoverContext, path};
use adam_source_change::{ApplyModelSettingsResult, ApplyResult, FieldPatch, StaticSourceChange};

const CARGO_TOML: &str =
    "[package]\nname = \"fixture-agent\"\nversion = \"0.1.0\"\n\n[dependencies]\nadam = \"0.1\"\n";
const AGENT_RS: &str =
    "use adam::prelude::*;\n\nadam::agent! {\n    model: \"openai/gpt-5.6-luna-fast\",\n}\n";

fn cx(grammar: &ModuleGrammar) -> DiscoverContext<'_> {
    // `DiskProjectSource` is a zero-sized unit struct; a `'static` reference
    // to it is trivially valid for the context's lifetime.
    DiscoverContext::new(&DiskProjectSource, grammar)
}

/// eve: "rewrites models and settings from a %s starting path" (flat,
/// nested, agent-directory).
#[test]
fn rewrites_models_and_settings_from_every_starting_path_layout() {
    for layout in ["flat", "nested", "agent-directory"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_str().expect("utf8 path").to_string();
        std::fs::write(dir.path().join("Cargo.toml"), CARGO_TOML).expect("write manifest");
        let agent_root_path = if layout == "flat" {
            dir.path().to_path_buf()
        } else {
            dir.path().join("agent")
        };
        std::fs::create_dir_all(&agent_root_path).expect("create agent root");
        let agent_file = agent_root_path.join("agent.rs");
        std::fs::write(&agent_file, AGENT_RS).expect("write agent.rs");
        let start_path = if layout == "agent-directory" {
            agent_root_path.to_str().expect("utf8 path").to_string()
        } else {
            root.clone()
        };

        let grammar = ModuleGrammar::rust();
        let resolved =
            resolve_discovery_project(cx(&grammar), &start_path).expect("resolve project");
        assert_eq!(
            path::resolve(&resolved.agent_root),
            path::resolve(agent_root_path.to_str().expect("utf8 path")),
            "{layout}"
        );

        let discovered = discover_agent(
            DiscoverAgentInput::new(&resolved.agent_root, &resolved.app_root).grammar(&grammar),
        )
        .expect("discover agent");
        let change = StaticSourceChange::from_manifest(&discovered.manifest);

        let applied = change
            .update_model_name("openai-api/gpt-5.6-luna-fast")
            .expect("update model name");
        assert!(matches!(applied, ApplyResult::Applied { .. }), "{layout}");
        let after_name = std::fs::read_to_string(&agent_file).expect("read");
        assert!(
            after_name.contains("model: adam::models::openai(\"gpt-5.6-luna-fast\")"),
            "{layout}: {after_name}"
        );

        let settings = change
            .update_model_settings(&adam_source_change::AgentModelSettingsPatch {
                model: FieldPatch::Set("anthropic-api/claude-sonnet-5".to_string()),
                reasoning: FieldPatch::Keep,
                gateway_service_tier: FieldPatch::Keep,
            })
            .expect("update model settings");
        assert!(
            matches!(settings, ApplyModelSettingsResult::Applied { .. }),
            "{layout}"
        );
        let after_settings = std::fs::read_to_string(&agent_file).expect("read");
        assert!(
            after_settings.contains("adam::models::anthropic(\"claude-sonnet-5\")"),
            "{layout}: {after_settings}"
        );
    }
}

/// eve: "applies catalog-validated selections while preserving source
/// guards (dynamic: %s)". `apply_model_selection_eve_ports.rs`'s
/// `bails_rather_than_rewriting_a_non_static_model` already covers the
/// dynamic-expression guard in isolation; this scenario additionally proves
/// the static half is accepted and, per the module doc, that neither
/// outcome ever has a catalog to call in the first place.
#[test]
fn applies_catalog_validated_selections_while_preserving_source_guards() {
    for dynamic in [false, true] {
        let source = if dynamic {
            "adam::agent! { model: get_model() }\n"
        } else {
            "adam::agent! { model: \"openai/gpt-5.6-luna-fast\" }\n"
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("agent.rs");
        std::fs::write(&file, source).expect("write agent.rs");
        let change = StaticSourceChange::new(dir.path(), Some("agent.rs".to_string()));

        let result = change
            .update_model_name("openai/catalog-validated-model")
            .expect("update model name");
        let edited = std::fs::read_to_string(&file).expect("read");
        if dynamic {
            assert!(matches!(result, ApplyResult::Bail { .. }), "{result:?}");
            assert_eq!(edited, source);
        } else {
            assert!(matches!(result, ApplyResult::Applied { .. }), "{result:?}");
            assert!(
                edited.contains("\"openai/catalog-validated-model\""),
                "{edited}"
            );
        }
    }
    // No HTTP client exists in this crate at all (see `Cargo.toml`), so
    // both outcomes above are reached with zero possibility of a network
    // call — unlike eve, which asserts a mocked `fetch` was never invoked.
}
