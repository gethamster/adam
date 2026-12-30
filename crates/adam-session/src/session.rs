//! Creating, projecting and rehydrating one harness session (`execution/session.ts`).
//!
//! The durable checkpoint drops everything that is rebuilt from the current deployment's turn
//! agent (model reference, tool metadata, compaction thresholds); this module is the one place
//! that bridges the two shapes.

// `execution/session/*`: the workflow body that owns one session, its state cursor, input
// admission and the durable turn step.
pub mod accepted_deployment;
pub mod admission;
pub(crate) mod cancelled_publication;
pub mod checkpoint_store;
#[path = "compaction_identity.rs"]
pub(crate) mod compaction_identity;
pub(crate) mod continuation;
pub(crate) mod delivery_publication;
#[doc(hidden)]
pub mod delivery_receipts;
pub(crate) mod delivery_settlement;
#[doc(hidden)]
pub mod delivery_state;
pub(crate) mod end_sandbox_step;
pub mod entry;
pub mod entry_input;
pub mod event_sink;
mod external_turn_auth;
pub mod finalization;
mod held_caller;
pub(crate) mod held_request_admission;
pub mod history_store;
pub mod hook_tokens;
pub mod input_queue;
pub mod instrumentation;
pub(crate) mod interrupted_turn;
pub(crate) mod native_step_effect;
pub(crate) mod nested_question_answers;
pub(crate) mod nested_workflow_authorizations;
pub mod next_input;
pub mod pending_turn_state;
pub mod program;
pub mod prompt_reconciliation;
pub(crate) mod provider_call_ids;
pub mod route_selected_delivery;
mod speaker_order;
pub mod state_cursor;
pub(crate) mod task_authorizations;
pub(crate) mod task_interactions;
pub mod timeout;
pub mod timeout_control;
pub mod timeout_steps;
pub mod timeout_workflow;
pub mod turn;
mod turn_outcome_current;
pub mod turn_principal;
pub mod turn_step;
pub(crate) mod turn_step_checkpoint;
pub(crate) mod turn_step_codec;
pub(crate) mod turn_step_progress;
pub mod turn_step_result;
pub mod turn_step_types;
pub(crate) mod workflow_authorizations;

#[cfg(feature = "test-seams")]
pub use delivery_publication::save_for_test;
#[cfg(feature = "test-seams")]
pub use turn_step_codec::read_saved_result_for_test;

use adam_context::keys::RuntimeModelReference;
use adam_harness::messages::validate_harness_model_messages;
use adam_harness::types::{CompactionConfig, HarnessSession, SessionAgent, SessionToolDefinition};
use adam_protocol::JsonObject;
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};

use crate::durable_session_store::{DurableCompaction, DurableSession, DurableSessionAgent};
use crate::error::{SessionError, SessionResult};

const DEFAULT_COMPACTION_RECENT_WINDOW_SIZE: usize = 10;
const DEFAULT_COMPACTION_THRESHOLD_PERCENT: f64 = 0.9;
const FALLBACK_COMPACTION_THRESHOLD: u64 = 100_000;
/// Default input-token budget for a root session.
pub const DEFAULT_ROOT_MAX_INPUT_TOKENS_PER_SESSION: u64 = 40_000_000;

/// Retired runtime cap input retained for decoding older native hosts.
/// Any declared axis requires migration to authored `limits.session_usage`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AuthoredSessionLimits {
    pub max_input_tokens_per_session: Option<Option<u64>>,
    pub max_output_tokens_per_session: Option<Option<u64>>,
    pub max_token_cost_usd_per_session: Option<Option<f64>>,
}

impl AuthoredSessionLimits {
    pub fn validate(&self) -> SessionResult<()> {
        if self.max_input_tokens_per_session.is_some()
            || self.max_output_tokens_per_session.is_some()
            || self.max_token_cost_usd_per_session.is_some()
        {
            return Err(SessionError::message(
                "Numeric session usage caps are retired; migrate to authored limits.session_usage and rebuild the agent.",
            ));
        }
        Ok(())
    }

    /// Reads the runtime-supplied limits carried on a `RunInput` (`number | false`).
    pub fn from_run_limits(limits: Option<&adam_protocol::RunSessionLimits>) -> Self {
        fn axis<T: Copy>(limit: Option<adam_protocol::Limit<T>>) -> Option<Option<T>> {
            limit.map(|limit| limit.value())
        }
        match limits {
            None => Self::default(),
            Some(limits) => Self {
                max_input_tokens_per_session: axis(limits.max_input_tokens_per_session),
                max_output_tokens_per_session: axis(limits.max_output_tokens_per_session),
                max_token_cost_usd_per_session: axis(limits.max_token_cost_usd_per_session),
            },
        }
    }
}

/// Inputs to [`create_compaction_config`].
#[derive(Clone, Copy, Debug, Default)]
pub struct CompactionConfigInput {
    pub context_window_tokens: Option<u64>,
    pub last_known_input_tokens: Option<u64>,
    pub last_known_prompt_message_count: Option<usize>,
    pub threshold_percent: Option<f64>,
}

/// Creates the durable compaction configuration used by one harness session.
pub fn create_compaction_config(input: CompactionConfigInput) -> CompactionConfig {
    let threshold_percent = input
        .threshold_percent
        .unwrap_or(DEFAULT_COMPACTION_THRESHOLD_PERCENT);
    let threshold = match input.context_window_tokens {
        None => FALLBACK_COMPACTION_THRESHOLD,
        Some(window) => (((window as f64) * threshold_percent).floor() as u64).max(1),
    };
    let mut config = CompactionConfig {
        last_known_input_tokens: None,
        last_known_prompt_message_count: None,
        recent_window_size: DEFAULT_COMPACTION_RECENT_WINDOW_SIZE,
        threshold,
        threshold_percent: Some(threshold_percent),
    };
    if input.last_known_input_tokens.is_some() {
        config.last_known_input_tokens = input.last_known_input_tokens;
        config.last_known_prompt_message_count = input.last_known_prompt_message_count;
    }
    config
}

/// Input to [`create_session`].
#[derive(Clone, Debug, Default)]
pub struct CreateSessionInput {
    pub continuation_token: String,
    pub compaction_threshold_percent: Option<f64>,
    /// Root session id for a delegated subagent child; `None` for top-level sessions.
    pub root_session_id: Option<String>,
    pub session_id: String,
    pub limits: AuthoredSessionLimits,
    pub output_schema: Option<JsonObject>,
    pub task_id: Option<String>,
}

/// Creates a fresh [`HarnessSession`] from the current turn agent.
pub fn create_session(
    input: &CreateSessionInput,
    turn_agent: &RuntimeTurnAgent,
) -> SessionResult<HarnessSession> {
    input.limits.validate()?;
    let tools = create_session_tool_definitions(turn_agent);
    Ok(HarnessSession {
        agent: create_session_agent(turn_agent, create_session_system_prompt(turn_agent), tools)?,
        compaction: create_compaction_config(CompactionConfigInput {
            context_window_tokens: context_window_tokens(turn_agent),
            threshold_percent: input.compaction_threshold_percent,
            ..Default::default()
        }),
        continuation_token: input.continuation_token.clone(),
        history: turn_agent.initial_messages.clone().into(),
        limits: None,
        output_schema: input.output_schema.clone(),
        root_session_id: input.root_session_id.clone(),
        session_id: input.session_id.clone(),
        sandbox_state: None,
        state: None,
        task_id: input.task_id.clone(),
    })
}

/// Refreshes a session with the latest turn agent: system prompt, model/tool metadata and
/// compaction thresholds, while preserving conversation history and state.
pub fn refresh_session_from_turn_agent(
    session: &HarnessSession,
    turn_agent: &RuntimeTurnAgent,
    compaction_threshold_percent: Option<f64>,
) -> SessionResult<HarnessSession> {
    Ok(HarnessSession {
        agent: create_session_agent(
            turn_agent,
            create_session_system_prompt(turn_agent),
            create_session_tool_definitions(turn_agent),
        )?,
        compaction: create_compaction_config(CompactionConfigInput {
            context_window_tokens: context_window_tokens(turn_agent),
            last_known_input_tokens: session.compaction.last_known_input_tokens,
            last_known_prompt_message_count: session.compaction.last_known_prompt_message_count,
            threshold_percent: compaction_threshold_percent,
        }),
        ..session.clone()
    })
}

/// Projects a [`HarnessSession`] onto its durable checkpoint shape.
pub fn project_to_durable_session(session: &HarnessSession) -> DurableSession {
    let compaction = if session.compaction.last_known_input_tokens.is_some()
        || session.compaction.last_known_prompt_message_count.is_some()
    {
        Some(DurableCompaction {
            last_known_input_tokens: session.compaction.last_known_input_tokens,
            last_known_prompt_message_count: session.compaction.last_known_prompt_message_count,
        })
    } else {
        None
    };
    DurableSession {
        session_id: session.session_id.clone(),
        root_session_id: session.root_session_id.clone(),
        continuation_token: session.continuation_token.clone(),
        history: session.history.clone(),
        // Policy is reconstructed from the deployment, never persisted as a ceiling.
        limits: None,
        output_schema: session.output_schema.clone(),
        state: session.state.clone(),
        sandbox_state: session.sandbox_state.clone(),
        task_id: session.task_id.clone(),
        agent: DurableSessionAgent {
            system: session.agent.system.clone(),
        },
        compaction,
    }
}

/// Rehydrates a [`HarnessSession`] from a durable checkpoint plus the current turn agent.
pub fn hydrate_durable_session(
    durable: &DurableSession,
    turn_agent: &RuntimeTurnAgent,
    compaction_threshold_percent: Option<f64>,
) -> SessionResult<HarnessSession> {
    let tools = create_session_tool_definitions(turn_agent);
    Ok(HarnessSession {
        agent: create_session_agent(turn_agent, durable.agent.system.clone(), tools)?,
        compaction: create_compaction_config(CompactionConfigInput {
            context_window_tokens: context_window_tokens(turn_agent),
            last_known_input_tokens: durable
                .compaction
                .as_ref()
                .and_then(|c| c.last_known_input_tokens),
            last_known_prompt_message_count: durable
                .compaction
                .as_ref()
                .and_then(|c| c.last_known_prompt_message_count),
            threshold_percent: compaction_threshold_percent,
        }),
        continuation_token: durable.continuation_token.clone(),
        history: validate_harness_model_messages(durable.history.clone())?,
        // Retired numeric checkpoint limits never become policy authority.
        limits: None,
        output_schema: durable.output_schema.clone(),
        root_session_id: durable.root_session_id.clone(),
        session_id: durable.session_id.clone(),
        sandbox_state: durable.sandbox_state.clone(),
        state: durable.state.clone(),
        task_id: durable.task_id.clone(),
    })
}

/// Mints a continuation token for a delegated subagent session. Deterministic when `suffix` is
/// supplied so retries address the same child hook.
pub fn mint_subagent_continuation_token(suffix: &str) -> String {
    format!("subagent:{suffix}")
}

fn context_window_tokens(turn_agent: &RuntimeTurnAgent) -> Option<u64> {
    match &turn_agent.model {
        RuntimeTurnAgentModel::Static(reference) => reference.context_window_tokens,
        _ => None,
    }
}

fn create_session_agent(
    turn_agent: &RuntimeTurnAgent,
    system: String,
    tools: Vec<SessionToolDefinition>,
) -> SessionResult<SessionAgent> {
    let compaction_model_reference =
        turn_agent
            .compaction_model
            .clone()
            .map(|model| RuntimeModelReference {
                model,
                reasoning: None,
            });
    let base = SessionAgent {
        compaction_model_reference,
        reasoning: turn_agent.reasoning,
        system,
        tools,
        model_reference: None,
        dynamic_model: None,
    };
    match &turn_agent.model {
        RuntimeTurnAgentModel::Static(model) => Ok(SessionAgent {
            model_reference: Some(RuntimeModelReference {
                model: model.clone(),
                reasoning: turn_agent.reasoning,
            }),
            ..base
        }),
        RuntimeTurnAgentModel::Dynamic(_) => Ok(SessionAgent {
            dynamic_model: Some(true),
            ..base
        }),
        RuntimeTurnAgentModel::ConfigResolver => Err(SessionError::message(
            "Cannot create a session before dynamic subagent config is selected.",
        )),
    }
}

/// Joins the composed base prompt. `compose_runtime_base_prompt` already ends with the
/// available-skills section, so it is not appended again here.
fn create_session_system_prompt(turn_agent: &RuntimeTurnAgent) -> String {
    turn_agent.instructions.join("\n\n")
}

fn create_session_tool_definitions(turn_agent: &RuntimeTurnAgent) -> Vec<SessionToolDefinition> {
    turn_agent
        .tools
        .iter()
        .map(|tool| SessionToolDefinition {
            description: tool.description.clone(),
            input_schema: tool.input_schema.clone(),
            name: tool.name.clone(),
            output_schema: tool.output_schema.clone(),
            extra: JsonObject::new(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_compiler::manifest::CompiledRuntimeModelReference;
    use adam_definitions::agent::ModelRouting;
    use adam_runtime::workspace::WorkspaceRuntimeSpec;

    fn model(context_window_tokens: Option<u64>) -> CompiledRuntimeModelReference {
        CompiledRuntimeModelReference {
            id: "anthropic/claude".into(),
            routing: ModelRouting::Gateway {
                target: "anthropic".into(),
                byok: None,
            },
            context_window_tokens,
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }
    }

    pub(crate) fn turn_agent() -> RuntimeTurnAgent {
        RuntimeTurnAgent {
            available_skills: Vec::new(),
            id: "agent".into(),
            instructions: vec!["You are a test agent.".into()],
            initial_messages: Vec::new(),
            compaction_model: None,
            node_id: None,
            output_schema: None,
            reasoning: None,
            tools: Vec::new(),
            workspace_spec: WorkspaceRuntimeSpec::default(),
            model: RuntimeTurnAgentModel::Static(model(Some(200_000))),
        }
    }

    #[test]
    fn creates_a_session_from_the_turn_agent() {
        let session = create_session(
            &CreateSessionInput {
                continuation_token: "http:1".into(),
                session_id: "sess_1".into(),
                ..Default::default()
            },
            &turn_agent(),
        )
        .unwrap();
        assert_eq!(session.agent.system, "You are a test agent.");
        assert_eq!(session.compaction.threshold, 180_000);
        assert!(
            session.limits.is_none(),
            "live usage policies are not serialized numeric caps"
        );
        assert!(session.agent.model_reference.is_some());
    }

    #[test]
    fn uses_the_fallback_threshold_without_a_context_window() {
        let mut agent = turn_agent();
        agent.model = RuntimeTurnAgentModel::Static(model(None));
        let session = create_session(
            &CreateSessionInput {
                session_id: "sess_1".into(),
                ..Default::default()
            },
            &agent,
        )
        .unwrap();
        assert_eq!(session.compaction.threshold, FALLBACK_COMPACTION_THRESHOLD);
    }

    #[test]
    fn a_retired_explicit_uncapped_axis_requires_migration() {
        let error = create_session(
            &CreateSessionInput {
                session_id: "sess_1".into(),
                limits: AuthoredSessionLimits {
                    max_input_tokens_per_session: Some(None),
                    ..Default::default()
                },
                ..Default::default()
            },
            &turn_agent(),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Numeric session usage caps are retired")
        );
        assert!(
            error
                .to_string()
                .contains("limits.session_usage and rebuild")
        );
    }

    #[test]
    fn round_trips_through_the_durable_projection() {
        let session = create_session(
            &CreateSessionInput {
                continuation_token: "http:1".into(),
                session_id: "sess_1".into(),
                ..Default::default()
            },
            &turn_agent(),
        )
        .unwrap();
        let durable = project_to_durable_session(&session);
        assert_eq!(durable.agent.system, session.agent.system);
        assert!(durable.compaction.is_none());
        let hydrated = hydrate_durable_session(&durable, &turn_agent(), None).unwrap();
        assert_eq!(hydrated, session);
    }

    /// A turn agent built the way `create_resolved_runtime_turn_agent` builds one: the composed
    /// base prompt already carries the skill list, and `available_skills` mirrors it.
    fn turn_agent_with_skill() -> RuntimeTurnAgent {
        use adam_compiler::manifest::CompiledSkillSourceKind;
        use adam_compiler::source_graph::AgentSourceOwner;
        use adam_runtime::prompt::{ComposeRuntimeBasePromptInput, compose_runtime_base_prompt};
        use adam_runtime::skills::AvailableSkillDescription;
        use adam_runtime::types::ResolvedSkillDefinition;

        let skill = ResolvedSkillDefinition {
            name: "triage".into(),
            description: "Sort incoming issues.".into(),
            markdown: "Triage steps.".into(),
            license: None,
            metadata: None,
            owner: AgentSourceOwner::Application,
            logical_path: "skills/triage/SKILL.md".into(),
            source_id: "skills/triage/SKILL.md".into(),
            source_kind: CompiledSkillSourceKind::Markdown,
            skill_id: None,
            skill_file_path: None,
            root_path: None,
        };
        RuntimeTurnAgent {
            available_skills: vec![AvailableSkillDescription {
                description: skill.description.clone(),
                name: skill.name.clone(),
                has_files: None,
            }],
            instructions: compose_runtime_base_prompt(ComposeRuntimeBasePromptInput {
                skills: std::slice::from_ref(&skill),
                ..Default::default()
            }),
            ..turn_agent()
        }
    }

    #[test]
    fn the_available_skills_section_appears_once() {
        let session = create_session(
            &CreateSessionInput {
                session_id: "sess_1".into(),
                ..Default::default()
            },
            &turn_agent_with_skill(),
        )
        .unwrap();
        assert_eq!(
            session.agent.system.matches("Available skills").count(),
            1,
            "{}",
            session.agent.system
        );
        assert_eq!(session.agent.system.matches("- triage: ").count(), 1);
    }

    #[test]
    fn a_config_resolver_agent_cannot_create_a_session() {
        let mut agent = turn_agent();
        agent.model = RuntimeTurnAgentModel::ConfigResolver;
        assert!(create_session(&CreateSessionInput::default(), &agent).is_err());
    }
}

#[cfg(test)]
mod create_tests;
