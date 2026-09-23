//! Ports of eve's `source-change/apply-agent-model-settings.test.ts` against `adam::agent! { .. }`
//! sources (`modelOptions.providerOptions.gateway.serviceTier` is
//! `model_options.provider_options.gateway.service_tier`).

use adam_definitions::agent::Reasoning;
use adam_source_change::{
    AgentModelSetting, AgentModelSettingsEdit, AgentModelSettingsPatch, FieldPatch,
    apply_agent_model_settings_to_source, check_agent_config_source,
};

const SCAFFOLD: &str =
    "use adam::prelude::*;\n\nadam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";

fn applied(edit: AgentModelSettingsEdit) -> (Vec<AgentModelSetting>, String) {
    match edit {
        AgentModelSettingsEdit::Applied {
            changed,
            next_source,
        } => (changed, next_source),
        AgentModelSettingsEdit::Bail { reason, .. } => panic!("expected applied: {reason}"),
    }
}

fn bail_reason(edit: AgentModelSettingsEdit) -> String {
    match edit {
        AgentModelSettingsEdit::Bail { reason, .. } => reason,
        AgentModelSettingsEdit::Applied { next_source, .. } => {
            panic!("expected bail, got {next_source}")
        }
    }
}

fn tier_only(tier: FieldPatch<String>) -> AgentModelSettingsPatch {
    AgentModelSettingsPatch {
        model: FieldPatch::Keep,
        reasoning: FieldPatch::Keep,
        gateway_service_tier: tier,
    }
}

// "applies model, reasoning, and Fast mode in one in-memory edit"
#[test]
fn applies_model_reasoning_and_fast_mode_in_one_in_memory_edit() {
    let (changed, next) = applied(apply_agent_model_settings_to_source(
        SCAFFOLD,
        &AgentModelSettingsPatch {
            model: FieldPatch::Set("openai/gpt-5.5".into()),
            reasoning: FieldPatch::Set(Reasoning::High),
            gateway_service_tier: FieldPatch::Set("priority".into()),
        },
    ));
    assert_eq!(
        changed,
        vec![
            AgentModelSetting::Model,
            AgentModelSetting::Reasoning,
            AgentModelSetting::FastMode
        ]
    );
    assert!(next.contains("model: \"openai/gpt-5.5\""), "{next}");
    assert!(next.contains("reasoning: \"high\""), "{next}");
    assert!(
        next.contains(
            "model_options: { provider_options: { gateway: { service_tier: \"priority\" } } }"
        ),
        "{next}"
    );
}

// "preserves sibling Gateway and provider options"
#[test]
fn preserves_sibling_gateway_and_provider_options() {
    let source = "adam::agent! {
    model: \"a/b\",
    model_options: {
        provider_options: {
            gateway: { byok: \"anthropic\", caching: \"auto\" },
            anthropic: { thinking: { type: \"adaptive\" } },
        },
    },
}
";
    let (_, next) = applied(apply_agent_model_settings_to_source(
        source,
        &tier_only(FieldPatch::Set("priority".into())),
    ));
    assert!(next.contains("byok: \"anthropic\""), "{next}");
    assert!(next.contains("caching: \"auto\""), "{next}");
    assert!(
        next.contains("anthropic: { thinking: { type: \"adaptive\" } }"),
        "{next}"
    );
    assert!(next.contains("service_tier: \"priority\""), "{next}");
    assert!(check_agent_config_source(&next).is_none());
}

// "removes provider-default reasoning and only the priority tier"
#[test]
fn removes_provider_default_reasoning_and_only_the_priority_tier() {
    let source = "adam::agent! {
    model: \"a/b\",
    reasoning: \"high\",
    model_options: {
        provider_options: {
            gateway: { byok: \"anthropic\", service_tier: \"priority\" },
        },
    },
}
";
    let (_, next) = applied(apply_agent_model_settings_to_source(
        source,
        &AgentModelSettingsPatch {
            model: FieldPatch::Keep,
            reasoning: FieldPatch::Remove,
            gateway_service_tier: FieldPatch::Remove,
        },
    ));
    assert!(!next.contains("reasoning:"), "{next}");
    assert!(!next.contains("service_tier:"), "{next}");
    assert!(next.contains("byok: \"anthropic\""), "{next}");
}

// "prunes wrappers emptied by disabling Fast mode"
#[test]
fn prunes_wrappers_emptied_by_disabling_fast_mode() {
    let source = "adam::agent! {
    model: \"a/b\",
    model_options: { provider_options: { gateway: { service_tier: \"priority\" } } },
}
";
    let (_, next) = applied(apply_agent_model_settings_to_source(
        source,
        &tier_only(FieldPatch::Remove),
    ));
    assert!(!next.contains("model_options"), "{next}");
    assert!(next.contains("model: \"a/b\""), "{next}");
}

// "refuses to overwrite a custom service tier"
#[test]
fn refuses_to_overwrite_a_custom_service_tier() {
    let source = "adam::agent! {
    model: \"a/b\",
    model_options: { provider_options: { gateway: { service_tier: \"flex\" } } },
}
";
    let reason = bail_reason(apply_agent_model_settings_to_source(
        source,
        &tier_only(FieldPatch::Remove),
    ));
    assert!(reason.contains("custom"), "{reason}");
}

// "bails without returning a partial edit for unsafe nested source"
#[test]
fn bails_without_returning_a_partial_edit_for_unsafe_nested_source() {
    let source = "adam::agent! {
    model: \"a/b\",
    model_options: model_options(),
}
";
    bail_reason(apply_agent_model_settings_to_source(
        source,
        &AgentModelSettingsPatch {
            model: FieldPatch::Set("c/d".into()),
            reasoning: FieldPatch::Set(Reasoning::High),
            gateway_service_tier: FieldPatch::Set("priority".into()),
        },
    ));
}

// "refuses explicit settings when a spread can override their value": `adam::agent!` has no
// spread syntax, so a `..shared` tail is unparseable and the editor bails without an edit.
#[test]
fn refuses_explicit_settings_when_a_spread_can_override_their_value() {
    let source = "adam::agent! {
    model: \"a/b\",
    reasoning: \"low\",
    ..shared_settings
}
";
    bail_reason(apply_agent_model_settings_to_source(
        source,
        &AgentModelSettingsPatch {
            model: FieldPatch::Keep,
            reasoning: FieldPatch::Set(Reasoning::High),
            gateway_service_tier: FieldPatch::Keep,
        },
    ));
}

// "empties the braces when removing a sole property with a trailing comma"
#[test]
fn empties_the_braces_when_removing_a_sole_property_with_a_trailing_comma() {
    for source in [
        "adam::agent! { reasoning: \"high\", }\n",
        "adam::agent! {\n    reasoning: \"high\",\n}\n",
    ] {
        let (_, next) = applied(apply_agent_model_settings_to_source(
            source,
            &AgentModelSettingsPatch {
                model: FieldPatch::Keep,
                reasoning: FieldPatch::Remove,
                gateway_service_tier: FieldPatch::Keep,
            },
        ));
        assert!(!next.contains(','), "{next}");
        assert_eq!(check_agent_config_source(&next), None, "{next}");
    }
}

// "prunes a sole modelOptions chain without stranding its trailing comma"
#[test]
fn prunes_a_sole_model_options_chain_without_stranding_its_trailing_comma() {
    let source = "adam::agent! {
    model_options: {
        provider_options: {
            gateway: { service_tier: \"priority\" },
        },
    },
}
";
    let (_, next) = applied(apply_agent_model_settings_to_source(
        source,
        &tier_only(FieldPatch::Remove),
    ));
    assert!(!next.contains("model_options"), "{next}");
    assert_eq!(check_agent_config_source(&next), None, "{next}");
}

// "accepts a sound config and names the failure for a broken one"
#[test]
fn accepts_a_sound_config_and_names_the_failure_for_a_broken_one() {
    assert_eq!(
        check_agent_config_source("adam::agent! { model: \"a/b\" }"),
        None
    );
    let broken = check_agent_config_source("adam::agent! { , }").expect("broken config");
    assert!(broken.contains("parse"), "{broken}");
    let absent = check_agent_config_source("pub const X: u32 = 1;").expect("no macro");
    assert!(absent.contains("adam::agent!"), "{absent}");
}
