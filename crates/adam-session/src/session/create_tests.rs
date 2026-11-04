//! Port of eve's `execution/session.test.ts`: compaction config, session creation, durable
//! projection/hydration and refresh from the current turn agent.
//!
//! Adaptations: adam's `model_reference` also carries the turn's reasoning level (the harness
//! reads `model_reference.reasoning` before `agent.reasoning`), so the model assertions compare
//! the reference's model rather than the whole reference. `mint_subagent_continuation_token`
//! takes the caller's suffix so retries address the same child hook; uniqueness follows from
//! the suffix.

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_definitions::agent::{ModelRouting, Reasoning};
use adam_harness::types::{CompactionConfig, SessionLimits};
use adam_protocol::{JsonObject, ModelMessage};
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::skills::{AvailableSkillDescription, format_available_skills_section};
use adam_runtime::turn::PreparedRuntimeTool;
use adam_runtime::workspace::WorkspaceRuntimeSpec;
use serde_json::json;

use crate::durable_session_store::{DurableSession, DurableSessionAgent};
use crate::session::{
    AuthoredSessionLimits, CompactionConfigInput, CreateSessionInput,
    DEFAULT_ROOT_MAX_INPUT_TOKENS_PER_SESSION, create_compaction_config, create_session,
    hydrate_durable_session, mint_subagent_continuation_token, project_to_durable_session,
    refresh_session_from_turn_agent,
};

fn model(id: &str, context_window_tokens: Option<u64>) -> CompiledRuntimeModelReference {
    CompiledRuntimeModelReference {
        id: id.into(),
        routing: ModelRouting::Gateway {
            target: "test".into(),
            byok: None,
        },
        context_window_tokens,
        max_output_tokens: None,
        provider_options: None,
        prompt_cache_ttl: None,
        source: None,
    }
}

fn object(value: serde_json::Value) -> JsonObject {
    value.as_object().cloned().expect("an object")
}

fn tool(name: &str, description: &str, input_schema: serde_json::Value) -> PreparedRuntimeTool {
    serde_json::from_value(json!({
        "kind": "authored-tool",
        "name": name,
        "description": description,
        "inputSchema": input_schema,
        "logicalPath": format!("tools/{name}"),
        "owner": { "kind": "application" },
        "sourceId": format!("src-{name}"),
    }))
    .expect("a prepared tool")
}

fn add_schema() -> serde_json::Value {
    json!({ "properties": { "a": { "type": "number" }, "b": { "type": "number" } }, "type": "object" })
}

/// eve's `createTestTurnAgent()`.
fn test_turn_agent() -> RuntimeTurnAgent {
    RuntimeTurnAgent {
        available_skills: Vec::new(),
        id: "test-agent".into(),
        instructions: vec!["You are a helpful assistant.".into(), "Be concise.".into()],
        initial_messages: Vec::new(),
        compaction_model: Some(model("summary-model", None)),
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: vec![tool("add", "Adds two numbers", add_schema())],
        workspace_spec: WorkspaceRuntimeSpec::default(),
        model: RuntimeTurnAgentModel::Static(model("test-model", None)),
    }
}

fn with_model(id: &str, context_window_tokens: Option<u64>) -> RuntimeTurnAgent {
    RuntimeTurnAgent {
        model: RuntimeTurnAgentModel::Static(model(id, context_window_tokens)),
        ..test_turn_agent()
    }
}

fn root_input() -> CreateSessionInput {
    CreateSessionInput {
        continuation_token: "root-token".into(),
        session_id: "sess-root".into(),
        ..Default::default()
    }
}

fn child_input() -> CreateSessionInput {
    CreateSessionInput {
        continuation_token: "subagent-token".into(),
        root_session_id: Some("sess-root".into()),
        session_id: "sess-child".into(),
        ..Default::default()
    }
}

fn compaction(threshold: u64, threshold_percent: f64) -> CompactionConfig {
    CompactionConfig {
        last_known_input_tokens: None,
        last_known_prompt_message_count: None,
        recent_window_size: 10,
        threshold,
        threshold_percent: Some(threshold_percent),
    }
}

fn uncapped() -> SessionLimits {
    SessionLimits {
        max_input_tokens_per_session: None,
        max_output_tokens_per_session: None,
        max_token_cost_usd_per_session: None,
    }
}

fn static_model_id(session: &adam_harness::types::HarnessSession) -> Option<String> {
    session
        .agent
        .model_reference
        .as_ref()
        .map(|reference| reference.model.id.clone())
}

// --- createCompactionConfig -------------------------------------------------------------------

#[test]
fn derives_the_threshold_from_the_model_context_window() {
    assert_eq!(
        create_compaction_config(CompactionConfigInput {
            context_window_tokens: Some(200_000),
            ..Default::default()
        }),
        compaction(180_000, 0.9)
    );
}

#[test]
fn uses_the_authored_threshold_percent_when_provided() {
    assert_eq!(
        create_compaction_config(CompactionConfigInput {
            context_window_tokens: Some(200_000),
            threshold_percent: Some(0.5),
            ..Default::default()
        }),
        compaction(100_000, 0.5)
    );
}

#[test]
fn falls_back_to_the_static_threshold_when_the_model_has_no_context_window() {
    assert_eq!(
        create_compaction_config(CompactionConfigInput::default()),
        compaction(100_000, 0.9)
    );
}

// --- createSession ----------------------------------------------------------------------------

#[test]
fn creates_a_session_with_correct_agent_configuration() {
    let output_schema =
        object(json!({ "properties": { "title": { "type": "string" } }, "type": "object" }));
    let session = create_session(
        &CreateSessionInput {
            output_schema: Some(output_schema.clone()),
            ..root_input()
        },
        &RuntimeTurnAgent {
            output_schema: Some(output_schema.clone()),
            reasoning: Some(Reasoning::High),
            ..test_turn_agent()
        },
    )
    .unwrap();

    assert_eq!(
        session
            .agent
            .compaction_model_reference
            .as_ref()
            .map(|reference| reference.model.clone()),
        Some(model("summary-model", None))
    );
    assert_eq!(static_model_id(&session).as_deref(), Some("test-model"));
    assert_eq!(session.agent.reasoning, Some(Reasoning::High));
    assert_eq!(session.output_schema, Some(output_schema));
    assert_eq!(
        session.agent.system,
        "You are a helpful assistant.\n\nBe concise."
    );
    assert_eq!(session.agent.tools.len(), 1);
    assert_eq!(session.agent.tools[0].name, "add");
    assert_eq!(session.agent.tools[0].description, "Adds two numbers");
    assert_eq!(
        session.agent.tools[0].input_schema,
        Some(object(add_schema()))
    );
    assert_eq!(
        serde_json::to_value(&session.agent.tools[0]).unwrap(),
        json!({ "description": "Adds two numbers", "inputSchema": add_schema(), "name": "add" })
    );
}

#[test]
fn renders_canonical_symbolic_paths_for_static_skills() {
    // `compose_runtime_base_prompt` renders the skill list into `instructions`; the session
    // carries it through unchanged.
    let skills = vec![AvailableSkillDescription {
        description: "Research topics.".into(),
        name: "research".into(),
        has_files: None,
    }];
    let section = format_available_skills_section(&skills, None).expect("a skills section");
    let session = create_session(
        &root_input(),
        &RuntimeTurnAgent {
            available_skills: skills,
            instructions: vec![section],
            ..test_turn_agent()
        },
    )
    .unwrap();

    let system = &session.agent.system;
    assert!(
        system.contains("`$HOME/.agents/skills/<skill>/`"),
        "{system}"
    );
    assert!(
        system.contains("`/workspace/skills/<skill>/` as the fallback"),
        "{system}"
    );
    assert!(
        system.contains(
            "- research: Research topics. (path: $HOME/.agents/skills/research/SKILL.md)"
        ),
        "{system}"
    );
}

#[test]
fn starts_with_empty_history_and_stores_the_continuation_token_verbatim() {
    let session = create_session(&root_input(), &test_turn_agent()).unwrap();
    assert!(session.history.is_empty());
    assert_eq!(session.continuation_token, "root-token");
}

#[test]
fn copies_static_user_instructions_only_when_creating_a_fresh_session() {
    let pinned = vec![ModelMessage::user_text("Pinned tenant policy.")];
    let mut initial_messages = pinned.clone();
    let session = create_session(
        &root_input(),
        &RuntimeTurnAgent {
            initial_messages: initial_messages.clone(),
            ..test_turn_agent()
        },
    )
    .unwrap();
    initial_messages[0] = ModelMessage::user_text("mutated");
    assert_eq!(session.history, pinned);

    let refreshed = refresh_session_from_turn_agent(
        &session,
        &RuntimeTurnAgent {
            initial_messages: vec![ModelMessage::user_text("New deployment policy.")],
            ..test_turn_agent()
        },
        None,
    )
    .unwrap();
    assert_eq!(refreshed.history, pinned);

    let hydrated = hydrate_durable_session(
        &project_to_durable_session(&refreshed),
        &RuntimeTurnAgent {
            initial_messages: vec![ModelMessage::user_text("Another deployment policy.")],
            ..test_turn_agent()
        },
        None,
    )
    .unwrap();
    assert_eq!(hydrated.history, pinned);
}

#[test]
fn defaults_description_and_input_schema_when_null() {
    let session = create_session(
        &root_input(),
        &RuntimeTurnAgent {
            tools: vec![tool("noop", "", serde_json::Value::Null)],
            ..test_turn_agent()
        },
    )
    .unwrap();

    let noop = &session.agent.tools[0];
    assert_eq!(noop.name, "noop");
    assert_eq!(noop.description, "");
    assert_eq!(noop.input_schema, None);
}

#[test]
fn sets_default_compaction_config_when_no_overrides_are_provided() {
    let session = create_session(&root_input(), &test_turn_agent()).unwrap();
    assert_eq!(session.compaction, compaction(100_000, 0.9));
}

#[test]
fn honors_compaction_overrides_threshold_percent() {
    let session = create_session(
        &CreateSessionInput {
            compaction_threshold_percent: Some(0.5),
            ..root_input()
        },
        &with_model("test-model", Some(200_000)),
    )
    .unwrap();
    assert_eq!(session.compaction, compaction(100_000, 0.5));
}

#[test]
fn copies_the_compaction_model_into_the_refreshed_session() {
    let session = create_session(&root_input(), &test_turn_agent()).unwrap();
    let refreshed = refresh_session_from_turn_agent(
        &session,
        &RuntimeTurnAgent {
            compaction_model: Some(model("updated-summary-model", None)),
            ..test_turn_agent()
        },
        None,
    )
    .unwrap();
    assert_eq!(
        refreshed
            .agent
            .compaction_model_reference
            .map(|reference| reference.model.id),
        Some("updated-summary-model".to_string())
    );
}

#[test]
fn defaults_root_sessions_to_the_root_input_token_budget() {
    let session = create_session(&root_input(), &test_turn_agent()).unwrap();
    assert_eq!(
        session
            .limits
            .and_then(|limits| limits.max_input_tokens_per_session),
        Some(DEFAULT_ROOT_MAX_INPUT_TOKENS_PER_SESSION)
    );
}

#[test]
fn keeps_the_default_cap_when_remote_lineage_has_no_inherited_budget() {
    let session = create_session(&child_input(), &test_turn_agent()).unwrap();
    assert_eq!(
        session
            .limits
            .and_then(|limits| limits.max_input_tokens_per_session),
        Some(DEFAULT_ROOT_MAX_INPUT_TOKENS_PER_SESSION)
    );
}

fn input_uncapped() -> AuthoredSessionLimits {
    AuthoredSessionLimits {
        max_input_tokens_per_session: Some(None),
        ..Default::default()
    }
}

#[test]
fn uncaps_a_root_session_when_the_authored_limit_is_false() {
    let session = create_session(
        &CreateSessionInput {
            limits: input_uncapped(),
            ..root_input()
        },
        &test_turn_agent(),
    )
    .unwrap();
    assert_eq!(session.limits, Some(uncapped()));
}

#[test]
fn uncaps_a_delegated_subagent_session_when_the_authored_limit_is_false() {
    let session = create_session(
        &CreateSessionInput {
            limits: input_uncapped(),
            ..child_input()
        },
        &test_turn_agent(),
    )
    .unwrap();
    assert_eq!(session.limits, Some(uncapped()));
}

fn durable(
    session_id: &str,
    continuation_token: &str,
    root_session_id: Option<&str>,
) -> DurableSession {
    DurableSession {
        session_id: session_id.into(),
        root_session_id: root_session_id.map(str::to_string),
        continuation_token: continuation_token.into(),
        agent: DurableSessionAgent {
            system: "You are a helpful assistant.".into(),
        },
        ..Default::default()
    }
}

#[test]
fn treats_a_durable_session_without_stored_limits_as_uncapped_on_hydration() {
    let hydrated = hydrate_durable_session(
        &durable("sess-root", "root-token", None),
        &test_turn_agent(),
        None,
    )
    .unwrap();
    assert_eq!(hydrated.limits, None);
}

#[test]
fn rehydrates_persisted_limits_verbatim_without_re_applying_defaults() {
    let hydrated = hydrate_durable_session(
        &DurableSession {
            limits: Some(uncapped()),
            ..durable("sess-child", "subagent-token", Some("sess-root"))
        },
        &test_turn_agent(),
        None,
    )
    .unwrap();
    // An uncapped session (resolved limits `{}`) must stay uncapped across rehydration instead
    // of picking up the root default again.
    assert_eq!(hydrated.limits, Some(uncapped()));
}

#[test]
fn persists_run_output_schema_through_durable_session_projection_and_hydration() {
    let agent_output_schema = object(json!({
        "properties": { "ignored": { "type": "string" } },
        "required": ["ignored"],
        "type": "object",
    }));
    let run_output_schema = object(json!({
        "properties": { "title": { "type": "string" } },
        "required": ["title"],
        "type": "object",
    }));
    let agent = RuntimeTurnAgent {
        output_schema: Some(agent_output_schema),
        ..test_turn_agent()
    };
    let session = create_session(
        &CreateSessionInput {
            output_schema: Some(run_output_schema.clone()),
            ..root_input()
        },
        &agent,
    )
    .unwrap();

    let durable = project_to_durable_session(&session);
    let hydrated = hydrate_durable_session(&durable, &agent, None).unwrap();

    assert_eq!(durable.output_schema, Some(run_output_schema.clone()));
    assert_eq!(hydrated.output_schema, Some(run_output_schema));
}

#[test]
fn persists_delegated_root_lineage_through_durable_session_projection_and_hydration() {
    let session = create_session(&child_input(), &test_turn_agent()).unwrap();

    let durable = project_to_durable_session(&session);
    let hydrated = hydrate_durable_session(&durable, &test_turn_agent(), None).unwrap();

    assert_eq!(durable.root_session_id.as_deref(), Some("sess-root"));
    assert_eq!(hydrated.root_session_id.as_deref(), Some("sess-root"));
}

#[test]
fn persists_session_token_limits_through_durable_session_projection_and_hydration() {
    let session = create_session(
        &CreateSessionInput {
            limits: AuthoredSessionLimits {
                max_input_tokens_per_session: Some(Some(200_000)),
                max_output_tokens_per_session: Some(Some(20_000)),
                max_token_cost_usd_per_session: Some(Some(1.5)),
            },
            ..root_input()
        },
        &test_turn_agent(),
    )
    .unwrap();

    let durable = project_to_durable_session(&session);
    let hydrated = hydrate_durable_session(&durable, &test_turn_agent(), None).unwrap();

    let expected = SessionLimits {
        max_input_tokens_per_session: Some(200_000),
        max_output_tokens_per_session: Some(20_000),
        max_token_cost_usd_per_session: Some(1.5),
    };
    assert_eq!(durable.limits, Some(expected));
    assert_eq!(hydrated.limits, Some(expected));
}

#[test]
fn restores_current_reasoning_configuration_when_hydrating_a_durable_session() {
    let session = create_session(
        &root_input(),
        &RuntimeTurnAgent {
            reasoning: Some(Reasoning::Low),
            ..test_turn_agent()
        },
    )
    .unwrap();

    let durable = project_to_durable_session(&session);
    let hydrated = hydrate_durable_session(
        &durable,
        &RuntimeTurnAgent {
            reasoning: Some(Reasoning::High),
            ..test_turn_agent()
        },
        None,
    )
    .unwrap();

    assert_eq!(
        durable.agent,
        DurableSessionAgent {
            system: session.agent.system.clone()
        }
    );
    assert_eq!(hydrated.agent.reasoning, Some(Reasoning::High));
}

// --- mintSubagentContinuationToken ------------------------------------------------------------

#[test]
fn prefixes_the_token_with_subagent() {
    assert!(mint_subagent_continuation_token("call_1").starts_with("subagent:"));
}

#[test]
fn returns_a_unique_token_on_each_call() {
    assert_ne!(
        mint_subagent_continuation_token("call_1"),
        mint_subagent_continuation_token("call_2")
    );
}

// --- refreshSessionFromTurnAgent --------------------------------------------------------------

#[test]
fn refreshes_the_current_agent_configuration_while_preserving_history() {
    let mut session = create_session(&root_input(), &test_turn_agent()).unwrap();
    session.history = vec![ModelMessage::user_text("previous message")];
    let echo_schema = json!({ "properties": { "text": { "type": "string" } }, "type": "object" });

    let refreshed = refresh_session_from_turn_agent(
        &session,
        &RuntimeTurnAgent {
            instructions: vec!["Completely different system prompt.".into()],
            tools: vec![tool("echo", "Echoes text", echo_schema.clone())],
            ..with_model("updated-model", Some(200_000))
        },
        None,
    )
    .unwrap();

    assert_eq!(
        refreshed.history,
        vec![ModelMessage::user_text("previous message")]
    );
    assert_eq!(
        refreshed
            .agent
            .compaction_model_reference
            .as_ref()
            .map(|reference| reference.model.id.as_str()),
        Some("summary-model")
    );
    assert_eq!(
        refreshed
            .agent
            .model_reference
            .as_ref()
            .map(|reference| reference.model.clone()),
        Some(model("updated-model", Some(200_000)))
    );
    assert_eq!(
        refreshed.agent.system,
        "Completely different system prompt."
    );
    assert_eq!(
        serde_json::to_value(&refreshed.agent.tools).unwrap(),
        json!([{ "description": "Echoes text", "inputSchema": echo_schema, "name": "echo" }])
    );
    assert_eq!(refreshed.compaction.threshold, 180_000);
}

#[test]
fn preserves_last_known_compaction_counters_when_refreshing_compaction() {
    let mut session =
        create_session(&root_input(), &with_model("initial-model", Some(100_000))).unwrap();
    session.compaction.last_known_input_tokens = Some(321);
    session.compaction.last_known_prompt_message_count = Some(7);

    let refreshed = refresh_session_from_turn_agent(
        &session,
        &with_model("updated-model", Some(200_000)),
        Some(0.5),
    )
    .unwrap();

    assert_eq!(
        refreshed.compaction,
        CompactionConfig {
            last_known_input_tokens: Some(321),
            last_known_prompt_message_count: Some(7),
            ..compaction(100_000, 0.5)
        }
    );
}

#[test]
fn refreshes_the_system_prompt_when_turn_agent_instructions_differ() {
    let session = create_session(
        &root_input(),
        &RuntimeTurnAgent {
            instructions: vec!["Original session-start prompt.".into()],
            ..test_turn_agent()
        },
    )
    .unwrap();

    let refreshed = refresh_session_from_turn_agent(
        &session,
        &RuntimeTurnAgent {
            instructions: vec!["Updated prompt from the current deployment.".into()],
            ..with_model("updated-model", Some(200_000))
        },
        None,
    )
    .unwrap();

    assert_eq!(
        refreshed
            .agent
            .model_reference
            .as_ref()
            .map(|reference| reference.model.clone()),
        Some(model("updated-model", Some(200_000)))
    );
    assert_eq!(
        refreshed.agent.system,
        "Updated prompt from the current deployment."
    );
}
