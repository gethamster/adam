//! Conversation classification (`shared/conversation-context.ts`, `shared/instrumentation-channel-kind.ts`).

use serde::{Deserialize, Serialize};

use crate::channel_audience::{ChannelAudience, normalize_channel_audience};
use crate::instrumentation::ForwardedTraceAssertion;
use crate::json::read_non_empty_string;
use crate::run_mode::RunMode;

/// Channel kind as seen by instrumentation: `http`, `schedule`, `subagent`, `channel:<name>`, or
/// `unknown`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InstrumentationChannelKind(String);

const FRAMEWORK_CHANNEL_KINDS: [&str; 3] = ["http", "schedule", "subagent"];

impl InstrumentationChannelKind {
    pub const UNKNOWN: &'static str = "unknown";

    pub fn unknown() -> Self {
        Self(Self::UNKNOWN.to_string())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn is_valid(kind: &str) -> bool {
        kind.starts_with("channel:") || FRAMEWORK_CHANNEL_KINDS.contains(&kind)
    }
    /// Normalizes an untrusted kind string, mapping anything unrecognized to `unknown`.
    pub fn normalize(raw_kind: Option<&str>) -> Self {
        match raw_kind {
            Some(kind) if Self::is_valid(kind) => Self(kind.to_string()),
            _ => Self::unknown(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConversationEnvironment {
    Development,
    Preview,
    Production,
}

impl ConversationEnvironment {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "development" => Some(Self::Development),
            "preview" => Some(Self::Preview),
            "production" => Some(Self::Production),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConversationChannel {
    pub kind: InstrumentationChannelKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationContext {
    pub channel: ConversationChannel,
    pub audience: ChannelAudience,
    pub mode: RunMode,
    pub environment: ConversationEnvironment,
    pub principal_type: String,
}

/// Safe projection for durable sessions created before `eve.conversation` existed.
pub fn unknown_conversation_context() -> ConversationContext {
    ConversationContext {
        audience: ChannelAudience::Unknown,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::unknown(),
            name: None,
        },
        environment: ConversationEnvironment::Production,
        mode: RunMode::Conversation,
        principal_type: "anonymous".to_string(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AudiencePrincipal {
    pub principal_type: String,
    pub authenticator: String,
    pub attributes: crate::session::AuthAttributes,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AudienceCaller {
    Anonymous,
    Principal { principal: AudienceCallerPrincipal },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AudienceCallerPrincipal {
    pub kind: String,
    pub authenticator: String,
    pub attributes: crate::session::AuthAttributes,
}

#[derive(Clone, Debug, Default)]
pub struct ConversationContextFallback {
    pub channel_kind: Option<String>,
    pub environment: Option<ConversationEnvironment>,
    pub forwarded_trace_policy: Option<ForwardedTraceAssertion>,
    pub mode: Option<RunMode>,
    pub principal_type: Option<String>,
}

/// Reconstructs a durable conversation when its key predates the key itself.
pub fn resolve_conversation_context(
    stored: Option<&ConversationContext>,
    fallback: &ConversationContextFallback,
    forwarded_overrides_stored: bool,
) -> ConversationContext {
    if let Some(stored) = stored {
        return match (&fallback.forwarded_trace_policy, forwarded_overrides_stored) {
            (Some(policy), true) => ConversationContext {
                audience: policy.origin_audience,
                ..stored.clone()
            },
            _ => stored.clone(),
        };
    }
    ConversationContext {
        audience: fallback
            .forwarded_trace_policy
            .map(|p| p.origin_audience)
            .unwrap_or(ChannelAudience::Unknown),
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(fallback.channel_kind.as_deref()),
            name: None,
        },
        environment: fallback
            .environment
            .unwrap_or(ConversationEnvironment::Production),
        mode: fallback.mode.unwrap_or(RunMode::Conversation),
        principal_type: fallback
            .principal_type
            .clone()
            .unwrap_or_else(|| "anonymous".to_string()),
    }
}

/// Validates an untrusted persisted value into a conversation context.
pub fn normalize_conversation_context(value: &serde_json::Value) -> Option<ConversationContext> {
    let object = value.as_object()?;
    let channel =
        object
            .get("channel")
            .and_then(|c| c.as_object())
            .map(|c| ConversationChannel {
                kind: InstrumentationChannelKind::normalize(
                    c.get("kind").and_then(serde_json::Value::as_str),
                ),
                name: read_non_empty_string(c.get("name")).map(str::to_string),
            })?;
    let mode = match object.get("mode").and_then(serde_json::Value::as_str)? {
        "conversation" => RunMode::Conversation,
        "task" => RunMode::Task,
        _ => return None,
    };
    let environment = ConversationEnvironment::parse(
        object
            .get("environment")
            .and_then(serde_json::Value::as_str)?,
    )?;
    let principal_type = read_non_empty_string(object.get("principalType"))?.to_string();
    Some(ConversationContext {
        audience: normalize_channel_audience(object.get("audience")),
        channel,
        environment,
        mode,
        principal_type,
    })
}
