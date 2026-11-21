//! Authored creator-owned schedule collections and their execution callbacks.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{AuthAttributes, JsonObject, JsonValue, SessionAuth, SessionAuthContext};
use serde::{Deserialize, Serialize};

use crate::approval::Approval;
use crate::channel::ChannelExport;
use crate::schedule::ProactiveTarget;
use crate::schedule_provider::{ScheduleOccurrenceIdentity, ScheduleProvider, ScheduleTiming};
use crate::{BoxError, BoxFuture, CancelToken};

/// Operation whose current scope must be resolved before any backend record access.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleOperation {
    Create,
    Get,
    List,
    Update,
    Enable,
    Disable,
    Invoke,
    Delete,
}

impl ScheduleOperation {
    pub const ALL: [Self; 8] = [
        Self::Create,
        Self::Get,
        Self::List,
        Self::Update,
        Self::Enable,
        Self::Disable,
        Self::Invoke,
        Self::Delete,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Get => "get",
            Self::List => "list",
            Self::Update => "update",
            Self::Enable => "enable",
            Self::Disable => "disable",
            Self::Invoke => "invoke",
            Self::Delete => "delete",
        }
    }
}

/// Authored exposure; deferred configuration is explicitly unsupported by the native catalog.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScheduleToolExposure {
    #[default]
    Direct,
    Disabled,
    Deferred,
}

impl Serialize for ScheduleToolExposure {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Direct => s.serialize_bool(true),
            Self::Disabled => s.serialize_bool(false),
            Self::Deferred => s.serialize_str("deferred"),
        }
    }
}
impl<'de> Deserialize<'de> for ScheduleToolExposure {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match JsonValue::deserialize(d)? {
            JsonValue::Bool(true) => Ok(Self::Direct),
            JsonValue::Bool(false) => Ok(Self::Disabled),
            JsonValue::String(s) if s == "deferred" => Ok(Self::Deferred),
            _ => Err(serde::de::Error::custom(
                "Expected true, false, or deferred schedule tool exposure.",
            )),
        }
    }
}

/// Credential-free identity captured when a payload is created or replaced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchedulePrincipalReference {
    #[serde(rename = "type")]
    pub principal_type: String,
    pub authenticator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    pub principal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

/// One authorized storage scope, encoded without ambiguity when deriving its namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScheduleScope {
    Key(String),
    Tuple(Vec<String>),
}

/// Current caller observations supplied to a scope or preparation callback.
#[derive(Clone, Debug)]
pub struct ScheduleScopeContext {
    pub application: String,
    pub collection: String,
    /// Declared named scope selected from the current compiled root.
    pub scope_name: Option<String>,
    pub operation: ScheduleOperation,
    pub name: Option<String>,
    pub session_id: String,
    pub auth: SessionAuth,
    pub channel_kind: Option<String>,
    pub continuation_token: Option<String>,
    pub channel_metadata: JsonObject,
    pub occurrence: Option<ScheduleOccurrenceIdentity>,
}

pub type ScheduleScopeFn = Arc<
    dyn Fn(ScheduleScopeContext) -> BoxFuture<'static, Result<Option<ScheduleScope>, BoxError>>
        + Send
        + Sync,
>;

/// Timing and caller supplied when payload preparation is repeated around approval.
#[derive(Clone, Debug)]
pub struct SchedulePreparePayloadContext {
    pub caller: ScheduleScopeContext,
    pub expression: ScheduleTiming,
}
pub type SchedulePreparePayloadFn = Arc<
    dyn Fn(
            JsonValue,
            SchedulePreparePayloadContext,
        ) -> BoxFuture<'static, Result<JsonValue, BoxError>>
        + Send
        + Sync,
>;

/// Handle bound to one verified delivered record; it accepts no replacement namespace.
pub trait ScheduleHandle: Send + Sync {
    fn disable(&self) -> BoxFuture<'_, Result<(), BoxError>>;
    fn delete(&self) -> BoxFuture<'_, Result<bool, BoxError>>;
}

/// Current revalidation input for a stored creator.
#[derive(Clone)]
pub struct ScheduleAuthContext {
    pub principal: SchedulePrincipalReference,
    pub payload: JsonValue,
    pub occurrence: ScheduleOccurrenceIdentity,
    pub schedule: Arc<dyn ScheduleHandle>,
}

/// Fresh attributes may only decorate the captured principal; denial is permanent.
#[derive(Clone, Debug)]
pub enum ScheduleAuthResult {
    Attributes(AuthAttributes),
    Identity(SessionAuthContext),
    Denied,
}
pub type ScheduleAuthFn = Arc<
    dyn Fn(ScheduleAuthContext) -> BoxFuture<'static, Result<ScheduleAuthResult, BoxError>>
        + Send
        + Sync,
>;
pub type DynamicSchedulesToFn = Arc<
    dyn Fn(&dyn ChannelExport, JsonValue) -> Result<Box<dyn ProactiveTarget>, BoxError>
        + Send
        + Sync,
>;
pub type ScheduleWaitUntilFn = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Work dispatched only after the actual service delivery and current creator are validated.
#[derive(Clone)]
pub struct DynamicSchedulesRunArgs {
    pub payload: JsonValue,
    pub occurrence: ScheduleOccurrenceIdentity,
    pub auth: SessionAuthContext,
    pub schedule: Arc<dyn ScheduleHandle>,
    pub to: DynamicSchedulesToFn,
    pub wait_until: ScheduleWaitUntilFn,
}
pub type DynamicSchedulesRunFn =
    Arc<dyn Fn(DynamicSchedulesRunArgs) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// Occurrence completion notification; event delivery does not imply effect exactly-once.
#[derive(Clone, Debug)]
pub struct ScheduleOccurrenceEvent {
    pub occurrence: ScheduleOccurrenceIdentity,
    pub reason: Option<String>,
}
pub type ScheduleOccurrenceEventFn =
    Arc<dyn Fn(ScheduleOccurrenceEvent) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// One declared ownership domain of a schedule collection.
/// Provider, creator authentication, schema and events remain the root definition's.
#[derive(Clone)]
pub struct ScheduleNamedScope {
    pub resolve: ScheduleScopeFn,
    pub id: Option<String>,
    pub description: Option<String>,
    pub prepare_payload: Option<SchedulePreparePayloadFn>,
    pub run: Option<DynamicSchedulesRunFn>,
    pub approval: BTreeMap<ScheduleOperation, Approval>,
}

impl ScheduleNamedScope {
    pub fn new(resolve: ScheduleScopeFn) -> Self {
        Self {
            resolve,
            id: None,
            description: None,
            prepare_payload: None,
            run: None,
            approval: BTreeMap::new(),
        }
    }
}

/// Authored declaration exported from a registered schedules module.
#[derive(Clone)]
pub struct DynamicSchedulesDefinition {
    declaration_identity: Arc<()>,
    pub id: Option<String>,
    pub description: Option<String>,
    pub input_schema: JsonObject,
    pub provider: Arc<dyn ScheduleProvider>,
    pub scope: Option<ScheduleScopeFn>,
    /// Declared named scopes, mutually exclusive with `scope`.
    pub scopes: Option<BTreeMap<String, ScheduleNamedScope>>,
    pub prepare_payload: Option<SchedulePreparePayloadFn>,
    pub auth: ScheduleAuthFn,
    pub run: DynamicSchedulesRunFn,
    pub tool: ScheduleToolExposure,
    pub approval: BTreeMap<ScheduleOperation, Approval>,
    pub on_dispatched: Option<ScheduleOccurrenceEventFn>,
    pub on_failed: Option<ScheduleOccurrenceEventFn>,
}

impl DynamicSchedulesDefinition {
    /// Declares a directly exposed collection; callbacks remain bound to its compiled source.
    pub fn new(
        input_schema: JsonObject,
        provider: Arc<dyn ScheduleProvider>,
        auth: ScheduleAuthFn,
        run: DynamicSchedulesRunFn,
    ) -> Self {
        Self {
            declaration_identity: Arc::new(()),
            id: None,
            description: None,
            input_schema,
            provider,
            scope: None,
            scopes: None,
            prepare_payload: None,
            auth,
            run,
            tool: ScheduleToolExposure::Direct,
            approval: BTreeMap::new(),
            on_dispatched: None,
            on_failed: None,
        }
    }
    /// Native clones retain the authored declaration's identity through callback scoping.
    /// This selects a deployed binding; its current scope still decides each operation.
    pub fn same_declaration(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.declaration_identity, &other.declaration_identity)
    }

    /// Rejects unsupported exposure before compilation or any provider operation.
    pub fn validate(&self) -> Result<(), BoxError> {
        if self.tool == ScheduleToolExposure::Deferred {
            return Err("Deferred schedule management tools require the native shared tool catalog, which is not supported.".into());
        }
        if self.tool == ScheduleToolExposure::Disabled && !self.approval.is_empty() {
            return Err(
                "Disabled schedule management tools cannot declare model approval policies.".into(),
            );
        }
        if let Some(scopes) = &self.scopes {
            if self.scope.is_some() {
                return Err("Set schedule scope or scopes, not both.".into());
            }
            if scopes.is_empty() {
                return Err("Schedule scopes must declare at least one scope.".into());
            }
            for (name, scope) in scopes {
                if name.is_empty()
                    || name.len() > 64
                    || name == "__proto__"
                    || !name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
                {
                    return Err("Invalid declared schedule scope name.".into());
                }
                if scope
                    .description
                    .as_ref()
                    .is_some_and(|text| text.trim().is_empty())
                {
                    return Err("A schedule scope description must not be empty.".into());
                }
                if scope
                    .id
                    .as_deref()
                    .is_some_and(|id| !valid_collection_id(id))
                {
                    return Err("Invalid named schedule collection ID.".into());
                }
                if self.tool == ScheduleToolExposure::Disabled && !scope.approval.is_empty() {
                    return Err("Disabled schedule management tools cannot declare named approval policies.".into());
                }
            }
        }
        if self.provider.kind().trim().is_empty() {
            return Err("Schedule provider kind must not be empty.".into());
        }
        if self
            .id
            .as_deref()
            .is_some_and(|id| !valid_collection_id(id))
        {
            return Err("Invalid dynamic schedule collection ID.".into());
        }
        Ok(())
    }
}

fn valid_collection_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id.split('/').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        })
}

/// A permanent message or creator refusal; generic callback/service errors remain retryable.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct PermanentScheduleError(pub String);

/// Cancellation carried by code-driven collection clients.
pub type ScheduleAbort = CancelToken;
