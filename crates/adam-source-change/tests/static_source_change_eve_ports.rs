//! Ports of eve's `source-change/static-source-change.integration.test.ts`, driving
//! `StaticSourceChange::from_manifest` against a real, `tempdir()`-scaffolded `agent.rs` instead
//! of eve's `agent.ts` (`adam::agent! { .. }` replaces eve's `defineAgent({ .. })`; the discovery
//! manifest is built directly with `create_agent_source_manifest`, exactly as eve's test builds
//! one with `createAgentSourceManifest` rather than running real discovery).

use std::fs;
use std::path::PathBuf;

use adam_definitions::agent::Reasoning;
use adam_discover::manifest::{
    AgentSourceManifest, CreateAgentSourceManifestInput, create_agent_source_manifest,
    create_module_source_ref,
};
use adam_source_change::{
    AgentModelSetting, AgentModelSettingsPatch, ApplyModelSettingsResult, ApplyResult, FieldPatch,
    StaticSourceChange,
};
use tempfile::{TempDir, tempdir};

const SCAFFOLD: &str = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";

/// Writes `source` to a scaffolded `<app_root>/agent/agent.rs` and builds a manifest whose
/// config module points at it, mirroring eve's `scaffoldAgent`.
fn scaffold_agent(source: &str) -> (TempDir, PathBuf, AgentSourceManifest) {
    let app_root = tempdir().expect("tempdir");
    let agent_root = app_root.path().join("agent");
    fs::create_dir_all(&agent_root).expect("create agent root");
    fs::write(agent_root.join("agent.rs"), source).expect("write agent.rs");
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: agent_root.to_string_lossy().into_owned(),
        app_root: app_root.path().to_string_lossy().into_owned(),
        config_module: Some(create_module_source_ref("agent.rs")),
        ..Default::default()
    });
    (app_root, agent_root, manifest)
}

// "rewrites the model in the on-disk agent.ts"
#[test]
fn rewrites_the_model_in_the_on_disk_agent_rs() {
    let (_app_root, agent_root, manifest) = scaffold_agent(SCAFFOLD);

    let result = StaticSourceChange::from_manifest(&manifest)
        .update_model_name("anthropic/claude-opus-4.6")
        .unwrap();

    assert!(matches!(result, ApplyResult::Applied { .. }), "{result:?}");
    let written = fs::read_to_string(agent_root.join("agent.rs")).unwrap();
    assert!(
        written.contains("model: \"anthropic/claude-opus-4.6\""),
        "{written}"
    );
    assert!(written.contains("adam::agent!"), "{written}");
}

// "bails with a source location when the value is not a literal"
#[test]
fn bails_with_a_source_location_when_the_value_is_not_a_literal() {
    let (_app_root, _agent_root, manifest) =
        scaffold_agent("adam::agent! {\n    model: pick(),\n}\n");

    let result = StaticSourceChange::from_manifest(&manifest)
        .update_model_name("c/d")
        .unwrap();

    let ApplyResult::Bail { at, .. } = result else {
        panic!("expected bail, got {result:?}");
    };
    assert_eq!(at.logical_path, "agent.rs");
}

// "bails when the agent has no config module"
#[test]
fn bails_when_the_agent_has_no_config_module() {
    let app_root = tempdir().unwrap();
    let manifest = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_root: app_root.path().join("agent").to_string_lossy().into_owned(),
        app_root: app_root.path().to_string_lossy().into_owned(),
        ..Default::default()
    });

    let result = StaticSourceChange::from_manifest(&manifest)
        .update_model_name("c/d")
        .unwrap();

    assert!(matches!(result, ApplyResult::Bail { .. }), "{result:?}");
}

// "atomically applies model, reasoning, and Fast mode settings"
#[test]
fn atomically_applies_model_reasoning_and_fast_mode_settings() {
    let (_app_root, agent_root, manifest) = scaffold_agent(SCAFFOLD);

    let result = StaticSourceChange::from_manifest(&manifest)
        .update_model_settings(&AgentModelSettingsPatch {
            model: FieldPatch::Set("openai/gpt-5.5".into()),
            reasoning: FieldPatch::Set(Reasoning::High),
            gateway_service_tier: FieldPatch::Set("priority".into()),
        })
        .unwrap();

    assert_eq!(
        result,
        ApplyModelSettingsResult::Applied {
            changed: vec![
                AgentModelSetting::Model,
                AgentModelSetting::Reasoning,
                AgentModelSetting::FastMode
            ]
        }
    );
    let written = fs::read_to_string(agent_root.join("agent.rs")).unwrap();
    assert!(written.contains("model: \"openai/gpt-5.5\""), "{written}");
    assert!(written.contains("reasoning: \"high\""), "{written}");
    assert!(written.contains("service_tier: \"priority\""), "{written}");
}
