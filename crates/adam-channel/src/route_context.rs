//! Typed side-channel values on requests, responses and route args
//! (`internal/nitro/routes/channel-route-context.ts`).
//!
//! eve stores host-provided extras as hidden properties on the `RouteHandlerArgs` object. adam
//! keeps them in a typed map so the same values travel without string keys.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use adam_protocol::{ChannelDeliveryMetadata, RunSessionLimits, SessionAuthContext};

use crate::BoxFuture;
use crate::channel_address::namespace_continuation_token;
use crate::http::ChannelResponse;
use crate::runtime::{RunHandle, RunInput};
use crate::{BoxError, RunInputMessage};

/// A clonable map of `Arc<T>` values keyed by type.
#[derive(Clone, Default)]
pub struct TypeMap {
    entries: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for TypeMap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypeMap")
            .field("len", &self.entries.len())
            .finish()
    }
}

impl TypeMap {
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) -> &mut Self {
        self.entries.insert(TypeId::of::<T>(), Arc::new(value));
        self
    }

    pub fn insert_arc<T: Send + Sync + 'static>(&mut self, value: Arc<T>) -> &mut Self {
        self.entries.insert(TypeId::of::<T>(), value);
        self
    }

    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.entries
            .get(&TypeId::of::<T>())
            .and_then(|value| value.downcast_ref::<T>())
    }

    pub fn get_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.entries
            .get(&TypeId::of::<T>())
            .and_then(|value| value.clone().downcast::<T>().ok())
    }

    pub fn contains<T: Send + Sync + 'static>(&self) -> bool {
        self.entries.contains_key(&TypeId::of::<T>())
    }

    pub fn remove<T: Send + Sync + 'static>(&mut self) -> bool {
        self.entries.remove(&TypeId::of::<T>()).is_some()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Registered channel name of the route being served (`__eveRouteChannelName`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteChannelName(pub String);

/// Renders the `GET /eve/v1/info` body for the agent that owns the route
/// (`__eveAgentInfoRouteResponse`).
pub struct AgentInfoRouteResponse(
    pub Arc<dyn Fn() -> BoxFuture<'static, Result<ChannelResponse, BoxError>> + Send + Sync>,
);

impl AgentInfoRouteResponse {
    pub fn new<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<ChannelResponse, BoxError>> + Send + 'static,
    {
        Self(Arc::new(move || Box::pin(f())))
    }
    pub fn respond(&self) -> BoxFuture<'static, Result<ChannelResponse, BoxError>> {
        (self.0)()
    }
}

/// Metadata for the home page route (`__eveHomeRouteMetadata`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HomeRouteMetadata {
    pub agent_name: String,
}

/// Input for [`RouteSessionCreator`]: `RunInput` minus the fields the dispatcher fills
/// (`adapter`, `channelName`, `requestId`).
#[derive(Clone, Debug)]
pub struct RouteSessionInput {
    pub idempotency_key: Option<String>,
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
    pub task_id: Option<String>,
    pub delivery: Option<ChannelDeliveryMetadata>,
    pub auth: Option<SessionAuthContext>,
    pub audience_auth: Option<Option<SessionAuthContext>>,
    pub capabilities: Option<adam_protocol::SessionCapabilities>,
    pub title: Option<String>,
    pub callback: Option<adam_protocol::SessionCallback>,
    pub activity_observer: Option<adam_protocol::ActivityObserverConfig>,
    pub continuation_token: Option<String>,
    pub continuation_conflict_command: Option<adam_protocol::SendCommand>,
    pub initiator_auth: Option<Option<SessionAuthContext>>,
    pub input: RunInputMessage,
    pub mode: adam_protocol::RunMode,
    pub conversation_id: Option<String>,
    pub parent: Option<adam_protocol::SessionParent>,
    pub parent_trace_context: Option<adam_protocol::SessionTraceContext>,
    pub limits: Option<RunSessionLimits>,
    pub external_invocation: Option<crate::runtime::ExternalInvocation>,
    pub inherited_conversation: Option<adam_protocol::ConversationContext>,
}

impl Default for RouteSessionInput {
    fn default() -> Self {
        Self {
            idempotency_key: None,
            task_delivery_policy: None,
            task_id: None,
            delivery: None,
            auth: None,
            audience_auth: None,
            capabilities: None,
            title: None,
            callback: None,
            activity_observer: None,
            continuation_token: None,
            continuation_conflict_command: None,
            initiator_auth: None,
            input: RunInputMessage::default(),
            mode: adam_protocol::RunMode::Conversation,
            conversation_id: None,
            parent: None,
            parent_trace_context: None,
            limits: None,
            external_invocation: None,
            inherited_conversation: None,
        }
    }
}

impl RouteSessionInput {
    /// Completes the input with the dispatcher-owned fields.
    pub fn into_run_input(
        self,
        adapter: crate::adapter::ChannelAdapter,
        channel_name: Option<String>,
        request_id: Option<String>,
    ) -> RunInput {
        // `continuation_token` arrives channel-local (an eve-channel `operationId` hash, a
        // proactive channel's own address, …); the dispatcher prepends the channel name here so
        // it lands in the durable store under the exact same physical token `resolveSession`'s
        // pre-check (`namespace_continuation_token` in `channel_address.rs`) looks up.
        let continuation_token = match (&channel_name, self.continuation_token) {
            (Some(channel_name), Some(token)) => {
                Some(namespace_continuation_token(channel_name, &token))
            }
            (_, token) => token,
        };
        // Dynamic resolvers gated on `ctx.channel.metadata` (e.g. `session.started` tools
        // narrowed to one channel `topic`, as `agent/tools/dynamic-callback-identity.rs` does in
        // the `agent-tools` fixture) need this projected here, at session creation, since
        // `session.started` resolvers run once and their result is cached for the session's
        // whole lifetime — a later turn computing it correctly would be too late.
        let channel_metadata = Some(
            crate::instrumentation::build_channel_instrumentation_projection(
                crate::instrumentation::ChannelInstrumentationInput {
                    adapter: &adapter,
                    channel_name: channel_name.as_deref(),
                    existing_kind: None,
                },
            ),
        );
        RunInput {
            idempotency_key: self.idempotency_key,
            task_delivery_policy: self.task_delivery_policy,
            adapter,
            task_id: self.task_id,
            channel_name,
            channel_metadata,
            inherited_conversation: self.inherited_conversation,
            delivery: self.delivery,
            auth: self.auth,
            audience_auth: self.audience_auth,
            capabilities: self.capabilities,
            request_id,
            title: self.title,
            callback: self.callback,
            activity_observer: self.activity_observer,
            continuation_token,
            continuation_conflict_command: self.continuation_conflict_command,
            initiator_auth: self.initiator_auth,
            input: self.input,
            mode: self.mode,
            conversation_id: self.conversation_id,
            parent: self.parent,
            parent_trace_context: self.parent_trace_context,
            limits: self.limits,
            external_invocation: self.external_invocation,
        }
    }
}

/// Creates one session from a route handler (`__eveRouteSessionCreator`). `continuation_token`
/// is channel-local; the dispatcher prepends the channel name.
pub struct RouteSessionCreator(
    pub  Arc<
        dyn Fn(RouteSessionInput) -> BoxFuture<'static, Result<RunHandle, BoxError>> + Send + Sync,
    >,
);

impl RouteSessionCreator {
    pub fn new<F, Fut>(f: F) -> Self
    where
        F: Fn(RouteSessionInput) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<RunHandle, BoxError>> + Send + 'static,
    {
        Self(Arc::new(move |input| Box::pin(f(input))))
    }
    pub fn create(
        &self,
        input: RouteSessionInput,
    ) -> BoxFuture<'static, Result<RunHandle, BoxError>> {
        (self.0)(input)
    }
}

/// Input for [`RemoteAgentStreamHeadersResolver`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteAgentStreamHeadersInput {
    /// Actual route coordinates after the host authenticated ownership of the parent.
    pub parent_session_id: String,
    pub call_id: String,
    pub child_session_id: String,
    pub name: String,
    pub resolver_id: Option<String>,
    pub url: String,
}

/// Resolves outbound headers for proxying a remote subagent's stream
/// (`__eveRemoteAgentStreamHeadersResolver`).
#[derive(Clone)]
pub struct RemoteAgentStreamHeadersResolver(
    pub  Arc<
        dyn Fn(
                RemoteAgentStreamHeadersInput,
            )
                -> BoxFuture<'static, Result<std::collections::BTreeMap<String, String>, BoxError>>
            + Send
            + Sync,
    >,
);

impl RemoteAgentStreamHeadersResolver {
    pub fn new<F, Fut>(f: F) -> Self
    where
        F: Fn(RemoteAgentStreamHeadersInput) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<
                Output = Result<std::collections::BTreeMap<String, String>, BoxError>,
            > + Send
            + 'static,
    {
        Self(Arc::new(move |input| Box::pin(f(input))))
    }
    pub fn resolve(
        &self,
        input: RemoteAgentStreamHeadersInput,
    ) -> BoxFuture<'static, Result<std::collections::BTreeMap<String, String>, BoxError>> {
        (self.0)(input)
    }
}

/// The durable run store behind protocol-neutral agent invocations
/// ([`crate::invocation::InvocationRuns`]). The host installs it when it owns a workflow engine;
/// channels that publish invocations (MCP) build a
/// [`crate::invocation::WorkflowAgentInvocationExecution`] from it plus the route's
/// [`RouteSessionCreator`] and `from`.
#[derive(Clone)]
pub struct RouteInvocationRuns(pub Arc<dyn crate::invocation::InvocationRuns>);

#[cfg(test)]
mod keyed_route_tests {
    use super::*;
    #[test]
    fn route_dispatch_preserves_the_initial_delivery_key() {
        let input = RouteSessionInput {
            idempotency_key: Some("provider-message".into()),
            continuation_token: Some("thread".into()),
            ..Default::default()
        };
        let run = input.into_run_input(
            crate::adapter::ChannelAdapter::bare("http"),
            Some("custom".into()),
            None,
        );
        assert_eq!(run.idempotency_key.as_deref(), Some("provider-message"));
        assert_eq!(run.continuation_token.as_deref(), Some("custom:thread"));
    }
}

/// Server-attached answer attribution after the route's authentication and forwarding checks.
/// This metadata is never deserialized from an HTTP body or persisted as execution auth.
#[derive(Clone, Debug)]
pub struct AcceptedWorkflowResponder(pub Option<adam_protocol::ResponderIdentity>);

/// Native standalone tool services, bound by the actual host route.
pub use crate::invoke_tool::RouteAuthoredTools;

/// Host-attached runtime and exact compiled channel source for delivery-profile admission.
/// This service is never deserialized from a request or inferred from a fabricated session.
#[derive(Clone)]
pub struct RouteDeliveryRuntime {
    pub runtime: crate::runtime::SharedRuntime,
    pub source: crate::delivery_metadata::ChannelDeliverySource,
}
