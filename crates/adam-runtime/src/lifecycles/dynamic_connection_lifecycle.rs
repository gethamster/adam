//! Dynamic connection dispatch (`context/dynamic-connection-lifecycle.ts`).
//!
//! eve reaches directly into `ConnectionRegistryImpl` to swap the session- or turn-scoped
//! connection set. `adam-connections` is being written separately, so the registry appears here
//! as the [`DynamicConnectionRegistry`] seam the connection tier implements and the facade
//! installs; the dispatcher itself is a verbatim port.
//!
//! [`BoundDynamicConnections::rehydrate`] ports `execution/dynamic-connections.ts`
//! (`execution/dynamic-connections.test.ts`): both cases, "rehydrates the active session and
//! turn before a resumed step" and "rehydrates only the session while between turns", are ported
//! in this module's tests.

use std::sync::Arc;

use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, SESSION_ID_KEY};
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::connection::{ConnectionDefinition, DynamicConnectionResult};
use adam_definitions::context::SessionAuth;
use adam_definitions::dynamic::{ALLOWED_DYNAMIC_CONNECTION_EVENTS, DynamicEvent};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::{BoxFuture, dynamic::ResolveChannelInfo};
use adam_discover::grammar::CONNECTION_SLUG_PATTERN;
use adam_harness::active_turn_id::active_turn_id;
use adam_harness::emission_state::HarnessEmissionState;
use adam_protocol::{RuntimeIdentity, StreamEventBody};
use futures::future::join_all;
use indexmap::IndexMap;

use crate::BoxError;
use crate::lifecycles::resolve_context::active_channel_kind;
use crate::types::{ResolvedConnectionDefinition, ResolvedDynamicConnectionResolver};

/// Which lifecycle scope owns a replaced dynamic connection set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DynamicConnectionScope {
    Session,
    Turn,
}

impl DynamicConnectionScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Session => "session",
            Self::Turn => "turn",
        }
    }
}

/// The connection-tier seam this dispatcher writes through (`ConnectionRegistryImpl`).
pub trait DynamicConnectionRegistry: Send + Sync {
    /// Replaces every dynamic connection owned by `scope` with `updates`, keyed by resolver slug.
    fn replace_dynamic_connections<'a>(
        &'a self,
        scope: DynamicConnectionScope,
        updates: IndexMap<String, Vec<ResolvedConnectionDefinition>>,
    ) -> BoxFuture<'a, Result<(), BoxError>>;
}

/// Read-only session/channel identity handed to a dynamic connection resolver
/// (`DynamicConnectionResolveContext`).
#[derive(Clone, Debug, Default)]
pub struct DynamicConnectionResolveContext {
    pub session_id: String,
    pub auth: SessionAuth,
    pub channel: ResolveChannelInfo,
}

fn build_connection_resolve_context(ctx: &SharedContext) -> DynamicConnectionResolveContext {
    let kind = active_channel_kind(ctx);
    let guard = ctx.lock();
    DynamicConnectionResolveContext {
        session_id: guard.get(&SESSION_ID_KEY).cloned().unwrap_or_default(),
        auth: SessionAuth {
            current: guard.get(&AUTH_KEY).cloned().flatten(),
            initiator: guard.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
        },
        channel: ResolveChannelInfo {
            kind,
            continuation_token: None,
            metadata: None,
        },
    }
}

fn qualify_connection_names(
    resolver: &ResolvedDynamicConnectionResolver,
    value: &DynamicConnectionResult,
) -> Result<Vec<(String, ConnectionDefinition)>, BoxError> {
    match value {
        DynamicConnectionResult::None => Ok(Vec::new()),
        DynamicConnectionResult::Single(definition) => {
            Ok(vec![(resolver.slug.clone(), definition.clone())])
        }
        DynamicConnectionResult::Map(entries) => {
            let prefix = match resolver.extension_namespace.as_deref() {
                None => String::new(),
                Some(namespace) => format!("{namespace}__"),
            };
            entries
                .iter()
                .map(|(name, entry)| {
                    if !CONNECTION_SLUG_PATTERN.is_match(name) {
                        return Err(format!(
                            "Dynamic connection resolver \"{}\" returned illegal connection name \"{name}\". Expected lowercase ASCII letters, digits, and dashes only, starting with a letter, up to 64 characters.",
                            resolver.source.logical_path
                        )
                        .into());
                    }
                    Ok((format!("{prefix}{name}"), entry.clone()))
                })
                .collect()
        }
    }
}

/// `resolveDynamicConnectionValue`: stamps one resolved definition with the resolver's identity.
pub fn resolve_dynamic_connection_value(
    definition: ConnectionDefinition,
    connection_name: String,
    source: &ModuleSourceRef,
) -> ResolvedConnectionDefinition {
    let description = definition.description().to_string();
    let instance_id = definition.instance_key().map(str::to_string);
    ResolvedConnectionDefinition {
        connection_name,
        description: description.to_string(),
        definition: Arc::new(definition),
        instance_id,
        source: source.clone(),
    }
}

async fn resolve_connections(
    ctx: &SharedContext,
    event: &StreamEventBody,
    event_name: DynamicEvent,
    resolver: &ResolvedDynamicConnectionResolver,
) -> Result<Vec<ResolvedConnectionDefinition>, BoxError> {
    let Some(handler) = resolver.definition.handler(event_name) else {
        return Ok(Vec::new());
    };
    let resolve_ctx = build_connection_resolve_context(ctx);
    let value = handler(
        serde_json::to_value(event)?,
        to_dynamic_resolve_context(resolve_ctx),
    )
    .await?;
    Ok(qualify_connection_names(resolver, &value)?
        .into_iter()
        .map(|(name, definition)| {
            resolve_dynamic_connection_value(definition, name, &resolver.source)
        })
        .collect())
}

/// Dynamic connection resolvers share the generic resolver signature, so the narrower
/// connection resolve context is widened onto it (eve types them separately).
fn to_dynamic_resolve_context(
    input: DynamicConnectionResolveContext,
) -> adam_definitions::dynamic::DynamicResolveContext {
    adam_definitions::dynamic::DynamicResolveContext {
        abort: None,
        model: None,
        session: adam_definitions::dynamic::ResolveSessionInfo {
            id: input.session_id,
            auth: input.auth,
        },
        channel: input.channel,
        conversation: None,
        messages: Vec::new(),
    }
}

/// Inputs to [`dispatch_dynamic_connection_event`].
pub struct DispatchDynamicConnectionEventInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicConnectionResolver],
    pub event: &'a StreamEventBody,
    pub registry: Option<&'a dyn DynamicConnectionRegistry>,
}

/// Resolves and replaces the dynamic connection set for one lifecycle scope.
pub async fn dispatch_dynamic_connection_event(
    input: DispatchDynamicConnectionEventInput<'_>,
) -> Result<(), BoxError> {
    let Some(event_name) = DynamicEvent::parse(input.event.event_type())
        .filter(|event| ALLOWED_DYNAMIC_CONNECTION_EVENTS.contains(event))
    else {
        return Ok(());
    };
    let matching: Vec<&ResolvedDynamicConnectionResolver> = input
        .resolvers
        .iter()
        .filter(|resolver| {
            resolver
                .event_names
                .iter()
                .any(|name| name == event_name.as_str())
        })
        .collect();
    if matching.is_empty() {
        return Ok(());
    }
    let Some(registry) = input.registry else {
        return Err(
            "Dynamic connection resolution requires the framework connection registry.".into(),
        );
    };

    let outcomes = join_all(
        matching
            .iter()
            .map(|resolver| resolve_connections(input.ctx, input.event, event_name, resolver)),
    )
    .await;

    let mut updates: IndexMap<String, Vec<ResolvedConnectionDefinition>> = IndexMap::new();
    let mut failed_resolver: Option<&ResolvedDynamicConnectionResolver> = None;
    for (index, outcome) in outcomes.into_iter().enumerate() {
        let resolver = matching[index];
        match outcome {
            Err(error) => {
                tracing::error!(
                    event = event_name.as_str(),
                    logical_path = %resolver.source.logical_path,
                    %error,
                    "Dynamic connection resolver failed."
                );
                failed_resolver.get_or_insert(resolver);
            }
            Ok(connections) => {
                updates.insert(resolver.slug.clone(), connections);
            }
        }
    }
    if let Some(failed) = failed_resolver {
        return Err(format!(
            "Dynamic connection resolver \"{}\" failed during \"{}\".",
            failed.source.logical_path,
            event_name.as_str()
        )
        .into());
    }

    let scope = if event_name == DynamicEvent::SessionStarted {
        DynamicConnectionScope::Session
    } else {
        DynamicConnectionScope::Turn
    };
    registry.replace_dynamic_connections(scope, updates).await
}

/// Binds dynamic connection lifecycle dispatch to one execution context
/// (`execution/dynamic-connections.ts`).
#[derive(Clone)]
pub struct BoundDynamicConnections {
    resolvers: Arc<Vec<ResolvedDynamicConnectionResolver>>,
    registry: Option<Arc<dyn DynamicConnectionRegistry>>,
    announce_connections: bool,
}

impl std::fmt::Debug for BoundDynamicConnections {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundDynamicConnections")
            .field("resolvers", &self.resolvers.len())
            .field("has_registry", &self.registry.is_some())
            .finish()
    }
}

/// `bindDynamicConnections`.
pub fn bind_dynamic_connections(
    resolvers: Vec<ResolvedDynamicConnectionResolver>,
    registry: Option<Arc<dyn DynamicConnectionRegistry>>,
) -> BoundDynamicConnections {
    BoundDynamicConnections {
        resolvers: Arc::new(resolvers),
        registry,
        announce_connections: true,
    }
}

impl BoundDynamicConnections {
    /// Retains legacy discovery instructions when resuming an older compiled artifact.
    pub fn with_connection_announcements(self, enabled: bool) -> Self {
        Self {
            announce_connections: enabled,
            ..self
        }
    }

    pub async fn dispatch(
        &self,
        ctx: &SharedContext,
        event: &StreamEventBody,
    ) -> Result<(), BoxError> {
        dispatch_dynamic_connection_event(DispatchDynamicConnectionEventInput {
            ctx,
            resolvers: &self.resolvers,
            event,
            registry: self.registry.as_deref(),
        })
        .await?;
        if self.announce_connections && matches!(event, StreamEventBody::StepStarted(_)) {
            super::connection_announcement::announce_connections(ctx);
        }
        Ok(())
    }

    /// Replays the session (and, mid-turn, the turn) boundary events after a durable step
    /// boundary so the registry holds the same dynamic connections it did before the park.
    pub async fn rehydrate(
        &self,
        ctx: &SharedContext,
        state: &HarnessEmissionState,
        runtime: RuntimeIdentity,
        between_turns: bool,
    ) -> Result<(), BoxError> {
        if !state.session_started {
            return Ok(());
        }
        self.dispatch(
            ctx,
            &StreamEventBody::SessionStarted(adam_protocol::SessionStartedData {
                invocation: None,
                runtime: Some(runtime),
                trace: None,
            }),
        )
        .await?;
        if between_turns {
            return Ok(());
        }
        self.dispatch(
            ctx,
            &StreamEventBody::TurnStarted(adam_protocol::TurnStartedData {
                sequence: state.sequence,
                turn_id: active_turn_id(state),
                trace: None,
            }),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_definitions::connection::McpClientConnectionDefinition;
    use adam_definitions::dynamic::DynamicEvent;
    use parking_lot::Mutex;

    #[derive(Default)]
    struct RecordingRegistry {
        calls: Mutex<Vec<(DynamicConnectionScope, Vec<(String, Vec<String>)>)>>,
    }

    impl RecordingRegistry {
        fn last(&self) -> (DynamicConnectionScope, Vec<(String, Vec<String>)>) {
            self.calls.lock().last().cloned().expect("a recorded call")
        }
    }

    impl DynamicConnectionRegistry for RecordingRegistry {
        fn replace_dynamic_connections<'a>(
            &'a self,
            scope: DynamicConnectionScope,
            updates: IndexMap<String, Vec<ResolvedConnectionDefinition>>,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            let projected = updates
                .into_iter()
                .map(|(slug, connections)| {
                    (
                        slug,
                        connections
                            .into_iter()
                            .map(|connection| connection.connection_name)
                            .collect(),
                    )
                })
                .collect();
            self.calls.lock().push((scope, projected));
            Box::pin(async { Ok(()) })
        }
    }

    fn mcp(url: &str, description: &str, instance_key: Option<&str>) -> ConnectionDefinition {
        ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: url.to_string(),
            protocol_version_discovery: None,
            description: description.to_string(),
            auth: None,
            instance_key: instance_key.map(str::to_string),
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        })
    }

    fn connection_resolver(
        slug: &str,
        events: &[DynamicEvent],
        handler: impl Fn(
            adam_protocol::JsonValue,
            adam_definitions::dynamic::DynamicResolveContext,
        ) -> Result<DynamicConnectionResult, BoxError>
        + Clone
        + Send
        + Sync
        + 'static,
    ) -> ResolvedDynamicConnectionResolver {
        ResolvedDynamicConnectionResolver {
            slug: slug.to_string(),
            event_names: events.iter().map(|e| e.as_str().to_string()).collect(),
            definition: dynamic_definition(events, handler),
            extension_namespace: None,
            source: source(&format!("connections/{slug}.rs")),
        }
    }

    async fn dispatch(
        ctx: &SharedContext,
        resolvers: &[ResolvedDynamicConnectionResolver],
        event: &StreamEventBody,
        registry: &RecordingRegistry,
    ) -> Result<(), BoxError> {
        dispatch_dynamic_connection_event(DispatchDynamicConnectionEventInput {
            ctx,
            resolvers,
            event,
            registry: Some(registry),
        })
        .await
    }

    #[tokio::test]
    async fn resolves_a_mixed_connection_map_with_bare_map_key_names() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicConnectionResult::Map(
                [
                    ("alpha".to_string(), mcp("https://a", "A", None)),
                    ("beta".to_string(), mcp("https://b", "B", None)),
                ]
                .into_iter()
                .collect(),
            ))
        });
        dispatch(&ctx, &[resolver], &session_started(), &registry)
            .await
            .unwrap();
        let (scope, updates) = registry.last();
        assert_eq!(scope, DynamicConnectionScope::Session);
        assert_eq!(updates[0].0, "pack");
        assert_eq!(updates[0].1, ["alpha", "beta"]);
    }

    #[tokio::test]
    async fn names_one_returned_connection_after_its_file_slug() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("github", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicConnectionResult::Single(mcp(
                "https://api.github.com",
                "GitHub",
                None,
            )))
        });
        dispatch(&ctx, &[resolver], &session_started(), &registry)
            .await
            .unwrap();
        assert_eq!(registry.last().1[0].1, ["github"]);
    }

    #[tokio::test]
    async fn lets_a_turn_result_replace_the_same_resolvers_session_result() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver(
            "github",
            &[DynamicEvent::SessionStarted, DynamicEvent::TurnStarted],
            |_, _| {
                Ok(DynamicConnectionResult::Single(mcp(
                    "https://api.github.com",
                    "GitHub",
                    None,
                )))
            },
        );
        dispatch(
            &ctx,
            std::slice::from_ref(&resolver),
            &session_started(),
            &registry,
        )
        .await
        .unwrap();
        dispatch(&ctx, &[resolver], &turn_started(1), &registry)
            .await
            .unwrap();
        assert_eq!(registry.last().0, DynamicConnectionScope::Turn);
    }

    /// "does not reveal a shadowed static connection when its resolver fails": a failing
    /// turn-scope resolution never reaches the registry, so the session-scoped dynamic result
    /// that shadows the static connection stays in place.
    #[tokio::test]
    async fn does_not_reveal_a_shadowed_static_connection_when_its_resolver_fails() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let resolver = connection_resolver(
            "accounts",
            &[DynamicEvent::SessionStarted, DynamicEvent::TurnStarted],
            move |_, _| {
                // `session.started` succeeds; the later `turn.started` lookup fails.
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                    return Err("account lookup failed".into());
                }
                Ok(DynamicConnectionResult::Map(
                    std::collections::BTreeMap::from([(
                        "production".to_string(),
                        mcp(
                            "https://dynamic.example.com/mcp",
                            "Caller production account.",
                            None,
                        ),
                    )]),
                ))
            },
        );
        dispatch(
            &ctx,
            std::slice::from_ref(&resolver),
            &session_started(),
            &registry,
        )
        .await
        .unwrap();
        let error = dispatch(&ctx, &[resolver], &turn_started(0), &registry)
            .await
            .expect_err("the turn resolver fails");
        assert_eq!(
            error.to_string(),
            "Dynamic connection resolver \"connections/accounts.rs\" failed during \"turn.started\"."
        );
        let calls = registry.calls.lock();
        assert_eq!(calls.len(), 1, "the failed turn never replaces a scope");
        assert_eq!(
            calls[0],
            (
                DynamicConnectionScope::Session,
                vec![("accounts".to_string(), vec!["production".to_string()])]
            )
        );
    }

    #[tokio::test]
    async fn prefixes_map_keys_produced_by_an_extension_resolver() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let mut resolver = connection_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicConnectionResult::Map(
                [("alpha".to_string(), mcp("https://a", "A", None))]
                    .into_iter()
                    .collect(),
            ))
        });
        resolver.extension_namespace = Some("ext".into());
        dispatch(&ctx, &[resolver], &session_started(), &registry)
            .await
            .unwrap();
        assert_eq!(registry.last().1[0].1, ["ext__alpha"]);
    }

    #[tokio::test]
    async fn rejects_illegal_connection_names() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicConnectionResult::Map(
                [("Not Legal".to_string(), mcp("https://a", "A", None))]
                    .into_iter()
                    .collect(),
            ))
        });
        let error = dispatch(&ctx, &[resolver], &session_started(), &registry)
            .await
            .expect_err("an illegal connection name fails the dispatch");
        assert!(
            error
                .to_string()
                .contains("failed during \"session.started\"")
        );
    }

    #[tokio::test]
    async fn fails_the_dispatch_when_a_resolver_throws() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Err("boom".into())
        });
        let error = dispatch(&ctx, &[resolver], &session_started(), &registry)
            .await
            .expect_err("a failing connection resolver is fatal");
        assert!(error.to_string().contains("connections/pack.rs"));
        assert!(registry.calls.lock().is_empty());
    }

    #[tokio::test]
    async fn derives_an_opaque_identity_for_authenticated_dynamic_connections() {
        let ctx = test_context();
        let resolved = resolve_dynamic_connection_value(
            mcp("https://a", "A", Some("acct-1")),
            "alpha".into(),
            &source("connections/pack.rs"),
        );
        assert_eq!(resolved.instance_id.as_deref(), Some("acct-1"));
        assert_eq!(resolved.description, "A");
        let _ = ctx;
    }

    #[tokio::test]
    async fn passes_connection_resolvers_only_trusted_identity_and_channel_kind() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let sink = seen.clone();
        let resolver =
            connection_resolver("pack", &[DynamicEvent::SessionStarted], move |_, ctx| {
                *sink.lock() = Some(ctx.session.id.clone());
                assert!(
                    ctx.messages.is_empty(),
                    "resolvers see no conversation history"
                );
                assert!(ctx.model.is_none(), "resolvers see no model selection");
                Ok(DynamicConnectionResult::None)
            });
        dispatch(&ctx, &[resolver], &session_started(), &registry)
            .await
            .unwrap();
        assert_eq!(seen.lock().as_deref(), Some(session_id_of(&ctx).as_str()));
    }

    #[tokio::test]
    async fn requires_the_framework_connection_registry() {
        let ctx = test_context();
        let resolver = connection_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicConnectionResult::None)
        });
        let error = dispatch_dynamic_connection_event(DispatchDynamicConnectionEventInput {
            ctx: &ctx,
            resolvers: &[resolver],
            event: &session_started(),
            registry: None,
        })
        .await
        .expect_err("resolution fails closed without a registry");
        assert!(
            error
                .to_string()
                .contains("requires the framework connection registry")
        );
    }

    #[tokio::test]
    async fn ignores_events_outside_the_allowed_set() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicConnectionResult::None)
        });
        dispatch(&ctx, &[resolver], &step_started("turn_1", 0), &registry)
            .await
            .unwrap();
        assert!(registry.calls.lock().is_empty());
    }

    fn account_resolver() -> ResolvedDynamicConnectionResolver {
        connection_resolver(
            "accounts",
            &[DynamicEvent::SessionStarted, DynamicEvent::TurnStarted],
            |event, _| {
                let name = if event.get("type").and_then(adam_protocol::JsonValue::as_str)
                    == Some("session.started")
                {
                    "session"
                } else {
                    "turn"
                };
                Ok(DynamicConnectionResult::Map(
                    [(
                        name.to_string(),
                        mcp("https://mcp.example.com", "Account", None),
                    )]
                    .into_iter()
                    .collect(),
                ))
            },
        )
    }

    fn emission_state(
        sequence: u64,
        session_started: bool,
        step_index: u64,
        turn_id: &str,
    ) -> HarnessEmissionState {
        HarnessEmissionState {
            assistant_output_started: None,
            session_started,
            sequence,
            step_index,
            turn_id: turn_id.to_string(),
        }
    }

    fn runtime_identity() -> RuntimeIdentity {
        RuntimeIdentity {
            agent_id: "agent".to_string(),
            agent_name: None,
            eve_version: "test".to_string(),
            build: None,
        }
    }

    /// Port of eve's "rehydrates the active session and turn before a resumed step".
    #[tokio::test]
    async fn rehydrates_the_active_session_and_turn_before_a_resumed_step() {
        let ctx = test_context();
        let registry = Arc::new(RecordingRegistry::default());
        let bound = bind_dynamic_connections(vec![account_resolver()], Some(registry.clone()));

        bound
            .rehydrate(
                &ctx,
                &emission_state(3, true, 1, "turn_3"),
                runtime_identity(),
                false,
            )
            .await
            .unwrap();

        let calls = registry.calls.lock().clone();
        assert_eq!(
            calls,
            vec![
                (
                    DynamicConnectionScope::Session,
                    vec![("accounts".to_string(), vec!["session".to_string()])]
                ),
                (
                    DynamicConnectionScope::Turn,
                    vec![("accounts".to_string(), vec!["turn".to_string()])]
                ),
            ]
        );
    }

    /// Port of eve's "rehydrates only the session while between turns".
    #[tokio::test]
    async fn rehydrates_only_the_session_while_between_turns() {
        let ctx = test_context();
        let registry = Arc::new(RecordingRegistry::default());
        let bound = bind_dynamic_connections(vec![account_resolver()], Some(registry.clone()));

        bound
            .rehydrate(
                &ctx,
                &emission_state(4, true, 0, ""),
                runtime_identity(),
                true,
            )
            .await
            .unwrap();

        let calls = registry.calls.lock().clone();
        assert_eq!(
            calls,
            vec![(
                DynamicConnectionScope::Session,
                vec![("accounts".to_string(), vec!["session".to_string()])]
            )]
        );
    }

    include!("dynamic_connection_before_session_tests.rs");
}
