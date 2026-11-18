//! Agent configuration (`shared/agent-definition.ts`, `public/definitions/agent.ts`,
//! `shared/default-agent-model.ts`, `shared/model-helper.ts`, `shared/chatgpt-model.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{JsonObject, Limit};
use serde::{Deserialize, Serialize};

use crate::dynamic::DynamicDefinition;

/// Model used when an agent does not declare one, baked in by `adam init`.
pub const DEFAULT_AGENT_MODEL_ID: &str = "openai/gpt-5.6-luna-fast";

/// Environment variable naming the model connection to use (`EVE_MODEL_CONNECTION`).
pub const MODEL_CONNECTION_ENV: &str = "EVE_MODEL_CONNECTION";

/// Provider-agnostic reasoning effort forwarded to the model call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Reasoning {
    ProviderDefault,
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

impl Reasoning {
    pub fn as_str(self) -> &'static str {
        match self {
            Reasoning::ProviderDefault => "provider-default",
            Reasoning::None => "none",
            Reasoning::Minimal => "minimal",
            Reasoning::Low => "low",
            Reasoning::Medium => "medium",
            Reasoning::High => "high",
            Reasoning::Xhigh => "xhigh",
            Reasoning::Max => "max",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "provider-default" => Some(Self::ProviderDefault),
            "none" => Some(Self::None),
            "minimal" => Some(Self::Minimal),
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            "xhigh" => Some(Self::Xhigh),
            "max" => Some(Self::Max),
            _ => None,
        }
    }
}

/// Optional overrides forwarded to the model call.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_options: Option<BTreeMap<String, JsonObject>>,
    /// How long Anthropic keeps this agent's cached prompt prefix. Unset means the provider
    /// default (five minutes). Only the Anthropic-direct cache path reads it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_ttl: Option<PromptCacheTtl>,
}

/// Lifetime of an Anthropic prompt-cache entry (`cache_control.ttl`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PromptCacheTtl {
    /// Five minutes, the provider default. Cache writes cost 1.25x base input.
    #[default]
    #[serde(rename = "5m")]
    FiveMinutes,
    /// One hour, for agents whose turns arrive minutes apart. Cache writes cost 2x base input.
    #[serde(rename = "1h")]
    OneHour,
}

impl PromptCacheTtl {
    /// The wire value Anthropic accepts in `cache_control.ttl`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FiveMinutes => "5m",
            Self::OneHour => "1h",
        }
    }

    /// Parses the authored value (`"5m"` or `"1h"`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "5m" => Some(Self::FiveMinutes),
            "1h" => Some(Self::OneHour),
            _ => None,
        }
    }
}

/// How an agent's model is reached at runtime, decided at compile time from the authored value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ModelRouting {
    /// Routed through an OpenAI-compatible gateway (a bare model id string).
    Gateway {
        /// Upstream provider slug carried in the model id (best effort).
        target: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        byok: Option<String>,
    },
    /// A direct provider instance that talks to the provider's own endpoint.
    External { provider: String },
}

/// A concrete model handle: a gateway model id string, or a direct provider instance produced by a
/// helper such as `adam::models::anthropic("claude-sonnet-5")`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StaticModel {
    Id(String),
    Instance(ModelInstance),
}

impl From<&str> for StaticModel {
    fn from(value: &str) -> Self {
        StaticModel::Id(value.to_string())
    }
}
impl From<String> for StaticModel {
    fn from(value: String) -> Self {
        StaticModel::Id(value)
    }
}

impl StaticModel {
    /// The gateway-style `provider/model` id the runtime resolves.
    pub fn id(&self) -> String {
        match self {
            StaticModel::Id(id) => id.clone(),
            StaticModel::Instance(instance) => {
                format!("{}/{}", instance.provider, instance.model_id)
            }
        }
    }
    pub fn routing(&self) -> ModelRouting {
        match self {
            StaticModel::Id(id) => ModelRouting::Gateway {
                target: id.split('/').next().unwrap_or("").to_string(),
                byok: None,
            },
            StaticModel::Instance(instance) => ModelRouting::External {
                provider: instance.provider.clone(),
            },
        }
    }
}

/// A direct provider model instance (the `LanguageModel` equivalent), fully serializable.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelInstance {
    /// Provider name (`anthropic`, `openai`, `google`, `codex`, `ollama`, ...).
    pub provider: String,
    pub model_id: String,
    /// Optional base URL override for the provider endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Environment variable that holds the API key (never the key itself).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    /// Which wire API to use for OpenAI-compatible providers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<ModelApi>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_options: Option<BTreeMap<String, JsonObject>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModelApi {
    Responses,
    Completions,
    ChatCompletions,
    Messages,
    Gemini,
}

/// One concrete model selection returned by a dynamic model resolver.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelSelection {
    pub model: StaticModel,
    /// Override the agent reasoning effort for this selection; omitted values inherit it.
    pub reasoning: Option<Reasoning>,
    pub model_context_window_tokens: Option<u64>,
    pub model_options: Option<ModelOptions>,
}

impl From<StaticModel> for ModelSelection {
    fn from(model: StaticModel) -> Self {
        Self {
            model,
            reasoning: None,
            model_context_window_tokens: None,
            model_options: None,
        }
    }
}

/// Return value of a dynamic model resolver.
pub type DynamicModelResult = ModelSelection;

/// The model handle assigned to an agent's `model` field.
#[derive(Clone)]
pub enum AgentModel {
    Static(StaticModel),
    Dynamic(Arc<DynamicDefinition<DynamicModelResult>>),
}

impl std::fmt::Debug for AgentModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AgentModel::Static(m) => f.debug_tuple("Static").field(m).finish(),
            AgentModel::Dynamic(d) => f.debug_tuple("Dynamic").field(&d.event_names()).finish(),
        }
    }
}

impl From<&str> for AgentModel {
    fn from(value: &str) -> Self {
        AgentModel::Static(StaticModel::Id(value.to_string()))
    }
}
impl From<String> for AgentModel {
    fn from(value: String) -> Self {
        AgentModel::Static(StaticModel::Id(value))
    }
}
impl From<StaticModel> for AgentModel {
    fn from(value: StaticModel) -> Self {
        AgentModel::Static(value)
    }
}
impl From<ModelInstance> for AgentModel {
    fn from(value: ModelInstance) -> Self {
        AgentModel::Static(StaticModel::Instance(value))
    }
}
impl From<Arc<DynamicDefinition<DynamicModelResult>>> for AgentModel {
    fn from(value: Arc<DynamicDefinition<DynamicModelResult>>) -> Self {
        AgentModel::Dynamic(value)
    }
}
impl From<DynamicDefinition<DynamicModelResult>> for AgentModel {
    fn from(value: DynamicDefinition<DynamicModelResult>) -> Self {
        AgentModel::Dynamic(Arc::new(value))
    }
}
impl From<ModelInstance> for StaticModel {
    fn from(value: ModelInstance) -> Self {
        StaticModel::Instance(value)
    }
}

/// Conversation compaction configuration.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Compaction {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_context_window_tokens: Option<u64>,
    /// Optional model used only for generating compaction summaries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<StaticModel>,
    /// Fraction of the primary model context window that triggers compaction (default 0.9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_percent: Option<f64>,
}

/// Framework-owned runtime limits for this agent's runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Limits {
    /// Idle window in milliseconds; `false` disables. Default 30 days.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_timeout_ms: Option<Limit<u64>>,
    /// Default 40,000,000 for root sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_tokens_per_session: Option<Limit<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens_per_session: Option<Limit<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_token_cost_usd_per_session: Option<Limit<f64>>,
}

pub const DEFAULT_SESSION_TIMEOUT_MS: u64 = 2_592_000_000;
pub const DEFAULT_MAX_INPUT_TOKENS_PER_SESSION: u64 = 40_000_000;
pub const DEFAULT_COMPACTION_THRESHOLD_PERCENT: f64 = 0.9;

/// Accepted values for `experimental.workflow.retention`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WorkflowRetention {
    /// Delete run payloads and stream chunks as soon as the run completes or fails.
    Zero,
    /// The durable backend decides.
    #[default]
    Default,
}

impl Serialize for WorkflowRetention {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            WorkflowRetention::Zero => s.serialize_u8(0),
            WorkflowRetention::Default => s.serialize_str("default"),
        }
    }
}

impl<'de> Deserialize<'de> for WorkflowRetention {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(d)?;
        match value {
            serde_json::Value::Number(n) if n.as_u64() == Some(0) => Ok(WorkflowRetention::Zero),
            serde_json::Value::String(s) if s == "default" => Ok(WorkflowRetention::Default),
            other => Err(serde::de::Error::custom(format!(
                "invalid workflow retention {other}"
            ))),
        }
    }
}

/// Advanced durable-runtime configuration.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowConfig {
    /// Maximum turn-model calls per durable step (default 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_calls_per_step: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<WorkflowRetention>,
    /// Durable backend selector (`sqlite`, `postgres`, or a custom name).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub world: Option<String>,
}

pub const DEFAULT_MODEL_CALLS_PER_STEP: u32 = 1;

/// Experimental, opt-in agent capabilities.
///
/// eve removed the `tasks` and `subagentPersistentSessions` flags (delegated work always runs as
/// tasks), so neither is accepted here (`Unknown key "tasks"`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Experimental {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<WorkflowConfig>,
}

/// Advanced hosted-build controls. Kept for manifest shape parity; adam links everything statically.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_dependencies: Option<Vec<String>>,
}

/// Public agent configuration authored in `agent.rs`. Identity is path-derived: there is no `name`.
#[derive(Clone)]
pub struct AgentDefinition {
    /// Request policy applied to all executable tools and inherited by local subagents.
    /// The strictest agent and entry decision wins; entry responder rules remain in force.
    /// Set this to `Some(Approval::always().request_policy().clone())` to gate every action.
    pub approval: Option<crate::approval::ApprovalPolicy>,
    /// Required for subagents: the parent sees it as the lowered subagent tool's description.
    pub description: Option<String>,
    pub build: Option<BuildConfig>,
    pub compaction: Option<Compaction>,
    /// Whether adam adds its optional default tools. Defaults to `true`.
    pub default_tools: Option<bool>,
    pub experimental: Option<Experimental>,
    pub model: AgentModel,
    /// Only valid with a static model.
    pub model_context_window_tokens: Option<u64>,
    /// Only valid with a static model.
    pub model_options: Option<ModelOptions>,
    pub reasoning: Option<Reasoning>,
    pub limits: Option<Limits>,
    /// Whether the agent is exposed to its parent model as a tool. Defaults to `true`.
    pub tool: Option<bool>,
    /// Structured return type used in task mode.
    pub output_schema: Option<JsonObject>,
}

impl std::fmt::Debug for AgentDefinition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentDefinition")
            .field("has_approval", &self.approval.is_some())
            .field("description", &self.description)
            .field("build", &self.build)
            .field("compaction", &self.compaction)
            .field("default_tools", &self.default_tools)
            .field("experimental", &self.experimental)
            .field("model", &self.model)
            .field(
                "model_context_window_tokens",
                &self.model_context_window_tokens,
            )
            .field("model_options", &self.model_options)
            .field("reasoning", &self.reasoning)
            .field("limits", &self.limits)
            .field("tool", &self.tool)
            .field("output_schema", &self.output_schema)
            .finish()
    }
}

impl AgentDefinition {
    pub fn new(model: impl Into<AgentModel>) -> Self {
        Self {
            approval: None,
            description: None,
            build: None,
            compaction: None,
            default_tools: None,
            experimental: None,
            model: model.into(),
            model_context_window_tokens: None,
            model_options: None,
            reasoning: None,
            limits: None,
            tool: None,
            output_schema: None,
        }
    }

    /// Validates the constraints eve's type system enforces at authoring time.
    pub fn validate(&self) -> Result<(), AgentDefinitionError> {
        if matches!(self.model, AgentModel::Dynamic(_)) {
            if self.model_context_window_tokens.is_some() {
                return Err(AgentDefinitionError::DynamicModelMetadata(
                    "modelContextWindowTokens",
                ));
            }
            if self.model_options.is_some() {
                return Err(AgentDefinitionError::DynamicModelMetadata("modelOptions"));
            }
        }
        if let Some(threshold) = self.compaction.as_ref().and_then(|c| c.threshold_percent)
            && !(threshold > 0.0 && threshold <= 1.0)
        {
            return Err(AgentDefinitionError::InvalidCompactionThreshold(threshold));
        }
        if let Some(calls) = self
            .experimental
            .as_ref()
            .and_then(|e| e.workflow.as_ref())
            .and_then(|w| w.model_calls_per_step)
            && calls == 0
        {
            return Err(AgentDefinitionError::InvalidModelCallsPerStep);
        }
        if let Some(world) = self
            .experimental
            .as_ref()
            .and_then(|e| e.workflow.as_ref())
            .and_then(|w| w.world.as_deref())
            && world.trim().is_empty()
        {
            return Err(AgentDefinitionError::EmptyWorkflowWorld);
        }
        if let Some(limits) = &self.limits {
            let positive_integers = [
                ("sessionTimeoutMs", limits.session_timeout_ms),
                (
                    "maxInputTokensPerSession",
                    limits.max_input_tokens_per_session,
                ),
                (
                    "maxOutputTokensPerSession",
                    limits.max_output_tokens_per_session,
                ),
            ];
            for (key, limit) in positive_integers {
                if limit.and_then(|l| l.value()) == Some(0) {
                    return Err(AgentDefinitionError::InvalidLimit(key));
                }
            }
            if let Some(cost) = limits
                .max_token_cost_usd_per_session
                .and_then(|l| l.value())
                && !(cost.is_finite() && cost > 0.0)
            {
                return Err(AgentDefinitionError::InvalidLimit(
                    "maxTokenCostUsdPerSession",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum AgentDefinitionError {
    #[error("`{0}` cannot be set alongside a dynamic model; return it from the resolver instead.")]
    DynamicModelMetadata(&'static str),
    #[error("compaction.thresholdPercent must be in (0, 1], got {0}")]
    InvalidCompactionThreshold(f64),
    #[error("experimental.workflow.modelCallsPerStep must be at least 1")]
    InvalidModelCallsPerStep,
    #[error("\"experimental.workflow.world\" must be a non-empty package name.")]
    EmptyWorkflowWorld,
    /// Session limits are positive (finite, for the USD cost) numbers or `false`.
    #[error("\"limits.{0}\" must be a positive number or false.")]
    InvalidLimit(&'static str),
}

/// Well-known model helpers and their id prefixes (`shared/model-helper.ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ModelHelper {
    Chatgpt,
    Openai,
    Anthropic,
    Openrouter,
    Tuara,
}

pub struct ModelHelperInfo {
    pub module: &'static str,
    pub prefix: &'static str,
    pub default_model: &'static str,
    pub provider: &'static str,
}

impl ModelHelper {
    pub const ALL: [ModelHelper; 5] = [
        ModelHelper::Chatgpt,
        ModelHelper::Openai,
        ModelHelper::Anthropic,
        ModelHelper::Openrouter,
        ModelHelper::Tuara,
    ];

    pub fn info(self) -> ModelHelperInfo {
        match self {
            ModelHelper::Chatgpt => ModelHelperInfo {
                module: "adam::models::openai",
                prefix: "chatgpt/",
                default_model: "gpt-5.6-luna-fast",
                provider: "codex",
            },
            ModelHelper::Openai => ModelHelperInfo {
                module: "adam::models::openai",
                prefix: "openai-api/",
                default_model: "gpt-5.6-luna-fast",
                provider: "openai",
            },
            ModelHelper::Openrouter => ModelHelperInfo {
                module: "adam::models::openrouter",
                prefix: "openrouter/",
                default_model: "openai/gpt-oss-120b",
                provider: "openrouter",
            },
            ModelHelper::Tuara => ModelHelperInfo {
                module: "adam::models::tuara",
                prefix: "tuara/",
                default_model: "openai/gpt-oss-120b",
                provider: "tuara",
            },
            ModelHelper::Anthropic => ModelHelperInfo {
                module: "adam::models::anthropic",
                prefix: "anthropic-api/",
                default_model: "claude-sonnet-5",
                provider: "anthropic",
            },
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            ModelHelper::Chatgpt => "chatgpt",
            ModelHelper::Openai => "openai",
            ModelHelper::Anthropic => "anthropic",
            ModelHelper::Openrouter => "openrouter",
            ModelHelper::Tuara => "tuara",
        }
    }
}

/// Parses a `<helper-prefix><model>` selection string (`parseModelHelper`).
pub fn parse_model_helper(selection: &str) -> Option<(ModelHelper, &str)> {
    for helper in ModelHelper::ALL {
        let prefix = helper.info().prefix;
        if let Some(id) = selection.strip_prefix(prefix)
            && !id.is_empty()
            && id == id.trim()
            && (!matches!(helper, ModelHelper::Openrouter | ModelHelper::Tuara)
                || !id.chars().any(char::is_whitespace))
            && (!id.contains('/') || matches!(helper, ModelHelper::Openrouter | ModelHelper::Tuara))
            && id
                .split('/')
                .all(|part| !part.is_empty() && part == part.trim())
        {
            return Some((helper, id));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dynamic::DynamicEvent;

    // --- `internal/authored-definition/core.test.ts` (`normalizeAgentDefinition`) ---

    fn dynamic_model() -> AgentModel {
        let mut events: BTreeMap<DynamicEvent, crate::dynamic::DynamicResolver<ModelSelection>> =
            BTreeMap::new();
        events.insert(
            DynamicEvent::SessionStarted,
            Arc::new(|_event, _ctx| {
                Box::pin(async {
                    Ok(ModelSelection::from(StaticModel::from(
                        "openai/gpt-5.5-mini",
                    )))
                })
            }),
        );
        AgentModel::Dynamic(Arc::new(DynamicDefinition::new(events)))
    }

    /// eve: "accepts dynamic model definitions".
    #[test]
    fn accepts_dynamic_model_definitions() {
        let definition = AgentDefinition::new(dynamic_model());
        assert_eq!(definition.validate(), Ok(()));
        let AgentModel::Dynamic(dynamic) = &definition.model else {
            panic!("expected a dynamic model");
        };
        assert!(dynamic.handler(DynamicEvent::SessionStarted).is_some());
    }

    /// eve: "rejects definition-level model metadata for dynamic models".
    #[test]
    fn rejects_definition_level_model_metadata_for_dynamic_models() {
        let mut definition = AgentDefinition::new(dynamic_model());
        definition.model_context_window_tokens = Some(128_000);
        let error = definition.validate().unwrap_err();
        assert_eq!(
            error,
            AgentDefinitionError::DynamicModelMetadata("modelContextWindowTokens")
        );
        assert!(error.to_string().contains("dynamic model"), "{error}");
    }

    /// eve: "rejects a dynamic compaction model". `Compaction::model` is a [`StaticModel`], so a
    /// dynamic definition cannot be assigned there at all; the serialized form also refuses one.
    #[test]
    fn rejects_a_dynamic_compaction_model() {
        let dynamic = serde_json::json!({
            "model": { "kind": "eve:dynamic", "events": ["session.started"] }
        });
        assert!(serde_json::from_value::<Compaction>(dynamic).is_err());
    }

    /// eve: "accepts positive agent limits".
    #[test]
    fn accepts_positive_agent_limits() {
        let mut definition = AgentDefinition::new("openai/gpt-5.5");
        definition.limits = Some(Limits {
            max_input_tokens_per_session: Some(Limit::Value(200_000)),
            max_output_tokens_per_session: Some(Limit::Value(20_000)),
            max_token_cost_usd_per_session: Some(Limit::Value(1.5)),
            session_timeout_ms: Some(Limit::Value(86_400_000)),
        });
        assert_eq!(definition.validate(), Ok(()));
        assert_eq!(
            serde_json::to_value(definition.limits).unwrap(),
            serde_json::json!({
                "maxInputTokensPerSession": 200_000,
                "maxOutputTokensPerSession": 20_000,
                "maxTokenCostUsdPerSession": 1.5,
                "sessionTimeoutMs": 86_400_000,
            })
        );
    }

    /// eve: "accepts false to uncap session token limits".
    #[test]
    fn accepts_false_to_uncap_session_token_limits() {
        let off = Some(Limit::Off(adam_protocol::False));
        let mut definition = AgentDefinition::new("openai/gpt-5.5");
        definition.limits = Some(Limits {
            max_input_tokens_per_session: off,
            max_output_tokens_per_session: off,
            max_token_cost_usd_per_session: Some(Limit::Off(adam_protocol::False)),
            session_timeout_ms: off,
        });
        assert_eq!(definition.validate(), Ok(()));
        assert_eq!(
            serde_json::to_value(definition.limits).unwrap(),
            serde_json::json!({
                "maxInputTokensPerSession": false,
                "maxOutputTokensPerSession": false,
                "maxTokenCostUsdPerSession": false,
                "sessionTimeoutMs": false,
            })
        );
    }

    /// eve: "rejects invalid session runtime limit %s=%j". The representable invalid values are
    /// zero for every limit and a non-positive or non-finite USD cost; fractional, negative and
    /// string token counts are type errors for `u64`.
    #[test]
    fn rejects_invalid_session_runtime_limit() {
        let cases: [(&str, Limits); 6] = [
            (
                "maxInputTokensPerSession",
                Limits {
                    max_input_tokens_per_session: Some(Limit::Value(0)),
                    ..Limits::default()
                },
            ),
            (
                "maxOutputTokensPerSession",
                Limits {
                    max_output_tokens_per_session: Some(Limit::Value(0)),
                    ..Limits::default()
                },
            ),
            (
                "sessionTimeoutMs",
                Limits {
                    session_timeout_ms: Some(Limit::Value(0)),
                    ..Limits::default()
                },
            ),
            (
                "maxTokenCostUsdPerSession",
                Limits {
                    max_token_cost_usd_per_session: Some(Limit::Value(0.0)),
                    ..Limits::default()
                },
            ),
            (
                "maxTokenCostUsdPerSession",
                Limits {
                    max_token_cost_usd_per_session: Some(Limit::Value(-0.01)),
                    ..Limits::default()
                },
            ),
            (
                "maxTokenCostUsdPerSession",
                Limits {
                    max_token_cost_usd_per_session: Some(Limit::Value(f64::INFINITY)),
                    ..Limits::default()
                },
            ),
        ];
        for (key, limits) in cases {
            let mut definition = AgentDefinition::new("openai/gpt-5.5");
            definition.limits = Some(limits);
            assert_eq!(
                definition.validate(),
                Err(AgentDefinitionError::InvalidLimit(key)),
                "{key}"
            );
        }
        for invalid in [
            serde_json::json!({ "maxInputTokensPerSession": 1.5 }),
            serde_json::json!({ "maxOutputTokensPerSession": -1 }),
            serde_json::json!({ "sessionTimeoutMs": "30d" }),
            serde_json::json!({ "maxTokenCostUsdPerSession": "1.50" }),
        ] {
            assert!(
                serde_json::from_value::<Limits>(invalid.clone()).is_err(),
                "{invalid}"
            );
        }
    }

    /// eve: "accepts a workflow world package name" / "accepts a positive model-call batch size".
    #[test]
    fn accepts_a_workflow_world_package_name_and_a_positive_model_call_batch_size() {
        let mut definition = AgentDefinition::new("openai/gpt-5.5");
        definition.experimental = Some(Experimental {
            workflow: Some(WorkflowConfig {
                model_calls_per_step: Some(4),
                retention: None,
                world: Some("@workflow/world-postgres".into()),
            }),
        });
        assert_eq!(definition.validate(), Ok(()));
    }

    /// eve: "rejects invalid model-call batch size %j".
    #[test]
    fn rejects_invalid_model_call_batch_size() {
        let mut definition = AgentDefinition::new("openai/gpt-5.5");
        definition.experimental = Some(Experimental {
            workflow: Some(WorkflowConfig {
                model_calls_per_step: Some(0),
                ..WorkflowConfig::default()
            }),
        });
        assert_eq!(
            definition.validate(),
            Err(AgentDefinitionError::InvalidModelCallsPerStep)
        );
    }

    /// eve: "rejects empty workflow world package names".
    #[test]
    fn rejects_empty_workflow_world_package_names() {
        let mut definition = AgentDefinition::new("openai/gpt-5.5");
        definition.experimental = Some(Experimental {
            workflow: Some(WorkflowConfig {
                world: Some(" ".into()),
                ..WorkflowConfig::default()
            }),
        });
        let error = definition.validate().unwrap_err();
        assert_eq!(
            error.to_string(),
            "\"experimental.workflow.world\" must be a non-empty package name."
        );
    }

    /// eve: "accepts workflow retention %j" / "rejects invalid workflow retention %j".
    #[test]
    fn accepts_and_rejects_workflow_retention_values() {
        for value in [serde_json::json!(0), serde_json::json!("default")] {
            assert!(
                serde_json::from_value::<WorkflowRetention>(value.clone()).is_ok(),
                "{value}"
            );
        }
        for value in [
            serde_json::json!("none"),
            serde_json::json!("0"),
            serde_json::json!(1),
            serde_json::json!(true),
            serde_json::Value::Null,
        ] {
            assert!(
                serde_json::from_value::<WorkflowRetention>(value.clone()).is_err(),
                "{value}"
            );
        }
    }

    /// eve: "rejects the removed subagentPersistentSessions flag" / "rejects the removed tasks
    /// flag".
    #[test]
    fn rejects_the_removed_experimental_flags() {
        for value in [
            serde_json::json!({ "subagentPersistentSessions": true }),
            serde_json::json!({ "subagentPersistentSessions": false }),
            serde_json::json!({ "tasks": true }),
            serde_json::json!({ "tasks": false }),
            serde_json::json!({ "tasks": "yes" }),
        ] {
            let error = serde_json::from_value::<Experimental>(value.clone()).unwrap_err();
            assert!(
                error.to_string().contains("unknown field"),
                "{value}: {error}"
            );
        }
    }

    #[test]
    fn parses_model_helpers() {
        assert_eq!(
            parse_model_helper("anthropic-api/claude-sonnet-5"),
            Some((ModelHelper::Anthropic, "claude-sonnet-5"))
        );
        assert_eq!(
            parse_model_helper("chatgpt/gpt-5.6"),
            Some((ModelHelper::Chatgpt, "gpt-5.6"))
        );
        assert_eq!(parse_model_helper("openai/gpt-5.6"), None);
        assert_eq!(parse_model_helper("anthropic-api/a/b"), None);
        assert_eq!(parse_model_helper("anthropic-api/ "), None);
    }

    /// eve `shared/chatgpt-model.test.ts`: "parses only a bare OpenAI id after the setup
    /// prefix". `parseChatGptModelSelection` is a `chatgpt`-only specialization of
    #[test]
    fn parses_namespaced_router_models_without_loosening_native_helpers() {
        for (prefix, helper) in [
            ("openrouter", ModelHelper::Openrouter),
            ("tuara", ModelHelper::Tuara),
        ] {
            assert_eq!(
                parse_model_helper(&format!("{prefix}/openai/gpt-oss-120b")),
                Some((helper, "openai/gpt-oss-120b"))
            );
            for invalid in [
                format!("{prefix}//model"),
                format!("{prefix}/openai/"),
                format!("{prefix}/ openai/model"),
            ] {
                assert_eq!(parse_model_helper(&invalid), None);
            }
        }
        assert_eq!(parse_model_helper("openai-api/openai/gpt-oss-120b"), None);
    }

    /// `parseModelHelper`, ported here as `parse_model_helper` filtered to
    /// `ModelHelper::Chatgpt`.
    #[test]
    fn parses_only_a_bare_openai_id_after_the_setup_prefix() {
        assert_eq!(
            parse_model_helper("chatgpt/gpt-5.6-sol"),
            Some((ModelHelper::Chatgpt, "gpt-5.6-sol"))
        );
        assert_eq!(parse_model_helper("chatgpt/not/a-bare-slug"), None);
        assert_eq!(parse_model_helper("chatgpt/"), None);
    }

    #[test]
    fn routing_derives_from_the_model_shape() {
        assert_eq!(
            StaticModel::from("anthropic/claude-opus-5").routing(),
            ModelRouting::Gateway {
                target: "anthropic".into(),
                byok: None
            }
        );
        let instance = StaticModel::Instance(ModelInstance {
            provider: "anthropic".into(),
            model_id: "claude-opus-5".into(),
            base_url: None,
            api_key_env: None,
            api: None,
            provider_options: None,
        });
        assert_eq!(
            instance.routing(),
            ModelRouting::External {
                provider: "anthropic".into()
            }
        );
        assert_eq!(instance.id(), "anthropic/claude-opus-5");
        assert_eq!(
            serde_json::to_value(WorkflowRetention::Zero).unwrap(),
            serde_json::json!(0)
        );
        assert_eq!(
            serde_json::from_value::<WorkflowRetention>(serde_json::json!("default")).unwrap(),
            WorkflowRetention::Default
        );
    }
}
