//! Native standalone authored-tool invocation. These values are never serialized authority.
use std::sync::Arc;

use crate::compiled_channel::Channel;
use crate::resolved::ResolvedChannelDefinition;
use crate::{BoxError, BoxFuture};
use adam_definitions::context::CancelToken;
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext, ToolResultOutput};

/// Exact compiled route ownership retained by the host, not selected from MCP arguments.
#[derive(Clone)]
pub struct AuthoredToolRouteOwner {
    pub source_id: String,
    pub logical_path: String,
    pub channel_name: String,
    pub definition: Channel,
}
impl AuthoredToolRouteOwner {
    pub fn from_route(route: &ResolvedChannelDefinition) -> Option<Self> {
        Some(Self {
            source_id: route.source_id.clone(),
            logical_path: route.logical_path.clone(),
            channel_name: route.name.clone(),
            definition: route.definition.clone()?,
        })
    }
    pub fn matches(&self, route: &ResolvedChannelDefinition) -> bool {
        self.source_id == route.source_id
            && self.logical_path == route.logical_path
            && self.channel_name == route.name
            && route
                .definition
                .as_ref()
                .is_some_and(|definition| Arc::ptr_eq(definition, &self.definition))
    }
}

/// One eligible static compiled authored schema; contains no executable callback.
#[derive(Clone, Debug, PartialEq)]
pub struct AuthoredToolDescription {
    pub name: String,
    pub description: String,
    pub input_schema: JsonObject,
    pub output_schema: Option<JsonObject>,
    pub requires_approval: bool,
}

/// Caller identity and cancellation for one standalone call. No conversation is created.
#[derive(Clone)]
pub struct InvokeToolOptions {
    pub auth: SessionAuthContext,
    /// Absent defaults to current; explicit null remains anonymous/absent.
    pub initiator: Option<Option<SessionAuthContext>>,
    pub abort: CancelToken,
    /// Parsed W3C correlation only; never audience, identity or content-capture authority.
    pub trace_parent: Option<adam_protocol::traceparent::TraceparentContext>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InvokeToolRejection {
    ApprovalRequired,
    AuthorizationRequired { connections: Vec<String> },
    Denied { reason: String },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvokeToolFailureCode {
    InvalidInput,
    Internal,
}

/// Model-facing output uses the existing normalized tool result vocabulary.
#[derive(Clone, Debug, PartialEq)]
pub enum InvokeToolResult {
    Completed {
        output: JsonValue,
        model_output: ToolResultOutput,
    },
    Rejected(InvokeToolRejection),
    Failed {
        code: InvokeToolFailureCode,
        message: String,
        error_id: Option<String>,
    },
}

/// The host binds both operations to one actual resolved route. MCP only supplies arguments
/// and already-verified principals; neither public JSON nor a tool name chooses an owner.
#[derive(Clone)]
pub struct RouteAuthoredTools {
    describe: Arc<
        dyn Fn() -> BoxFuture<'static, Result<Vec<AuthoredToolDescription>, BoxError>>
            + Send
            + Sync,
    >,
    invoke: Arc<
        dyn Fn(
                String,
                JsonValue,
                InvokeToolOptions,
            ) -> BoxFuture<'static, Result<InvokeToolResult, BoxError>>
            + Send
            + Sync,
    >,
}
impl RouteAuthoredTools {
    pub fn new<D, DF, I, IF>(describe: D, invoke: I) -> Self
    where
        D: Fn() -> DF + Send + Sync + 'static,
        DF: Future<Output = Result<Vec<AuthoredToolDescription>, BoxError>> + Send + 'static,
        I: Fn(String, JsonValue, InvokeToolOptions) -> IF + Send + Sync + 'static,
        IF: Future<Output = Result<InvokeToolResult, BoxError>> + Send + 'static,
    {
        Self {
            describe: Arc::new(move || Box::pin(describe())),
            invoke: Arc::new(move |name, input, options| Box::pin(invoke(name, input, options))),
        }
    }
    pub fn describe(&self) -> BoxFuture<'static, Result<Vec<AuthoredToolDescription>, BoxError>> {
        (self.describe)()
    }
    pub fn invoke(
        &self,
        name: String,
        input: JsonValue,
        options: InvokeToolOptions,
    ) -> BoxFuture<'static, Result<InvokeToolResult, BoxError>> {
        (self.invoke)(name, input, options)
    }
}
