//! Dynamic connections evaluated per model call and restored from exact private captures.

use std::sync::Arc;

use adam_context::{ContextReaderExt, SharedContext, context_key};
use adam_definitions::BoxFuture;
use adam_definitions::connection::{ConnectionDefinition, DynamicConnectionResult};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::grammar::CONNECTION_SLUG_PATTERN;
use adam_protocol::ModelMessage;
use futures::future::join_all;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::lifecycles::resolve_context::{
    DynamicEvaluationCapture, check_dynamic_evaluation_abort, evaluate_dynamic, restore_dynamic,
};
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

#[derive(Clone, Serialize, Deserialize)]
struct PreparedConnectionEvaluation {
    capture: DynamicEvaluationCapture,
    descriptors: Vec<adam_protocol::JsonValue>,
}

context_key!(
    /// Exact private captures stored together with their normalized connection descriptors.
    static DYNAMIC_CONNECTION_EVALUATIONS_KEY: IndexMap<String, PreparedConnectionEvaluation> =
        "eve.internal.dynamicConnectionEvaluations"
);

fn connection_descriptors(
    connections: &[ResolvedConnectionDefinition],
) -> Vec<adam_protocol::JsonValue> {
    use adam_definitions::connection::OpenApiSpecSource;
    connections.iter().map(|connection| {
        let transport = match &*connection.definition {
            ConnectionDefinition::Mcp(definition) => serde_json::json!({
                "url": definition.url,
                "discover": definition.protocol_version_discovery,
                "tools": definition.tools,
            }),
            ConnectionDefinition::OpenApi(definition) => {
                let spec = match &definition.spec {
                    OpenApiSpecSource::Url(url) => serde_json::json!({"url": url}),
                    OpenApiSpecSource::Inline(document) => serde_json::json!({"inline": document}),
                };
                serde_json::json!({"baseUrl": definition.base_url, "spec": spec, "operations": definition.operations})
            }
        };
        serde_json::json!({
            "name": connection.connection_name,
            "description": connection.description,
            "source": connection.source,
            "instanceId": connection.instance_id,
            "protocol": connection.definition.protocol(),
            "transport": transport,
        })
    }).collect()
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

/// Inputs for the current model call's connection set.
pub struct EvaluateDynamicConnectionsInput<'a> {
    pub ctx: &'a SharedContext,
    pub resolvers: &'a [ResolvedDynamicConnectionResolver],
    pub registry: Option<&'a dyn DynamicConnectionRegistry>,
    pub messages: &'a [ModelMessage],
    pub channel_kind: Option<String>,
}

fn normalize_connections(
    resolver: &ResolvedDynamicConnectionResolver,
    value: &DynamicConnectionResult,
) -> Result<Vec<ResolvedConnectionDefinition>, BoxError> {
    Ok(qualify_connection_names(resolver, value)?
        .into_iter()
        .map(|(name, definition)| {
            resolve_dynamic_connection_value(definition, name, &resolver.source)
        })
        .collect())
}

/// Applies an error boundary to authored code only. Registry/storage/capture validation errors
/// remain their original failures; the exact definition identity and retained frame are unchanged.
fn connection_definition(
    resolver: &ResolvedDynamicConnectionResolver,
) -> adam_definitions::dynamic::DynamicDefinition<DynamicConnectionResult> {
    let mut definition = (*resolver.definition).clone();
    let evaluate = definition.evaluate.clone();
    definition.evaluate = Arc::new(move |ctx| {
        let result = evaluate(ctx);
        Box::pin(async move {
            result.await.map_err(|error| {
                Box::new(adam_harness::HarnessError::dynamic_connection_resolution(
                    error,
                )) as BoxError
            })
        })
    });
    definition
}

fn normalize_prepared_connections(
    resolver: &ResolvedDynamicConnectionResolver,
    value: &DynamicConnectionResult,
) -> Result<Vec<ResolvedConnectionDefinition>, BoxError> {
    normalize_connections(resolver, value).map_err(|error| {
        Box::new(adam_harness::HarnessError::dynamic_connection_resolution(
            error,
        )) as BoxError
    })
}

/// Replaces connections only after every resolver result has normalized successfully.
pub async fn evaluate_dynamic_connections(
    input: EvaluateDynamicConnectionsInput<'_>,
) -> Result<(), BoxError> {
    check_dynamic_evaluation_abort(input.ctx)?;
    if input.resolvers.is_empty() {
        if let Some(registry) = input.registry {
            registry
                .replace_dynamic_connections(DynamicConnectionScope::Turn, IndexMap::new())
                .await?;
        }
        check_dynamic_evaluation_abort(input.ctx)?;
        input
            .ctx
            .lock()
            .set(&DYNAMIC_CONNECTION_EVALUATIONS_KEY, IndexMap::new());
        return Ok(());
    }
    let registry = input
        .registry
        .ok_or("Dynamic connection evaluation requires the framework connection registry.")?;
    let outcomes = join_all(input.resolvers.iter().map(|resolver| async {
        let scope = format!("connections:{}", resolver.slug);
        let definition = connection_definition(resolver);
        let evaluation = evaluate_dynamic(
            input.ctx,
            &resolver.source,
            &scope,
            &definition,
            input.messages.to_vec(),
            input.channel_kind.clone(),
        )
        .await?;
        let (value, commit) = evaluation.into_parts();
        let connections = normalize_prepared_connections(resolver, &value)?;
        Ok::<_, BoxError>((resolver.slug.clone(), connections, commit))
    }))
    .await;
    check_dynamic_evaluation_abort(input.ctx)?;
    let mut updates = IndexMap::new();
    let mut commits = Vec::new();
    for outcome in outcomes {
        let (slug, connections, commit) = outcome?;
        updates.insert(slug, connections);
        commits.push(commit);
    }
    let descriptors: IndexMap<_, _> = updates
        .iter()
        .map(|(slug, values)| (slug.clone(), connection_descriptors(values)))
        .collect();
    check_dynamic_evaluation_abort(input.ctx)?;
    registry
        .replace_dynamic_connections(DynamicConnectionScope::Turn, updates)
        .await?;
    check_dynamic_evaluation_abort(input.ctx)?;
    let mut captures = IndexMap::new();
    for (resolver, commit) in input.resolvers.iter().zip(commits) {
        captures.insert(
            resolver.slug.clone(),
            PreparedConnectionEvaluation {
                capture: commit.capture().clone(),
                descriptors: descriptors.get(&resolver.slug).cloned().unwrap_or_default(),
            },
        );
        commit.commit()?;
    }
    input
        .ctx
        .lock()
        .set(&DYNAMIC_CONNECTION_EVALUATIONS_KEY, captures);
    Ok(())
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

    /// Evaluates connections as part of ordinary pre-model preparation.
    pub async fn evaluate(
        &self,
        ctx: &SharedContext,
        messages: &[ModelMessage],
        channel_kind: Option<String>,
    ) -> Result<(), BoxError> {
        evaluate_dynamic_connections(EvaluateDynamicConnectionsInput {
            ctx,
            resolvers: &self.resolvers,
            messages,
            channel_kind,
            registry: self.registry.as_deref(),
        })
        .await?;
        if self.announce_connections {
            super::connection_announcement::announce_connections(ctx);
        }
        Ok(())
    }

    /// Restores the descriptors' exact captured frame and memo without ordinary evaluation.
    pub async fn rehydrate(&self, ctx: &SharedContext) -> Result<(), BoxError> {
        let captures = ctx
            .lock()
            .get(&DYNAMIC_CONNECTION_EVALUATIONS_KEY)
            .cloned()
            .unwrap_or_default();
        if captures.is_empty() {
            return Ok(());
        }
        let registry = self
            .registry
            .as_deref()
            .ok_or("Dynamic connection restoration requires the framework connection registry.")?;
        let mut updates = IndexMap::new();
        for (slug, prepared) in captures {
            let resolver = self
                .resolvers
                .iter()
                .find(|resolver| resolver.slug == slug)
                .ok_or_else(|| {
                    format!(
                        "Dynamic connection resolver \"{slug}\" is unavailable during restoration."
                    )
                })?;
            let scope = format!("connections:{}", resolver.slug);
            let definition = connection_definition(resolver);
            let value = restore_dynamic(
                ctx,
                &resolver.source,
                &scope,
                &definition,
                &prepared.capture,
            )
            .await?;
            let connections = normalize_prepared_connections(resolver, &value)?;
            if connection_descriptors(&connections) != prepared.descriptors {
                // Never install a replacement under the accepted identity. Leaving the
                // connection out makes each retained call's identity guard refuse it, while the
                // session stays open instead of failing.
                tracing::warn!(resolver = %slug, "dynamic connection changed its accepted descriptors during restoration");
                continue;
            }
            updates.insert(slug, connections);
        }
        registry
            .replace_dynamic_connections(DynamicConnectionScope::Turn, updates)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_definitions::connection::McpClientConnectionDefinition;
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
            forward_principal: None,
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
        handler: impl Fn(
            adam_definitions::dynamic::DynamicResolveContext,
        ) -> Result<DynamicConnectionResult, BoxError>
        + Clone
        + Send
        + Sync
        + 'static,
    ) -> ResolvedDynamicConnectionResolver {
        ResolvedDynamicConnectionResolver {
            slug: slug.to_string(),
            definition: dynamic_definition(handler),
            extension_namespace: None,
            source: source(&format!("connections/{slug}.rs")),
        }
    }

    async fn dispatch(
        ctx: &SharedContext,
        resolvers: &[ResolvedDynamicConnectionResolver],
        registry: &RecordingRegistry,
    ) -> Result<(), BoxError> {
        evaluate_dynamic_connections(EvaluateDynamicConnectionsInput {
            ctx,
            resolvers,
            messages: &[],
            channel_kind: None,
            registry: Some(registry),
        })
        .await
    }

    #[tokio::test]
    async fn resolves_a_mixed_connection_map_with_bare_map_key_names() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", |_| {
            Ok(DynamicConnectionResult::Map(
                [
                    ("alpha".to_string(), mcp("https://a", "A", None)),
                    ("beta".to_string(), mcp("https://b", "B", None)),
                ]
                .into_iter()
                .collect(),
            ))
        });
        dispatch(&ctx, &[resolver], &registry).await.unwrap();
        let (scope, updates) = registry.last();
        assert_eq!(scope, DynamicConnectionScope::Turn);
        assert_eq!(updates[0].0, "pack");
        assert_eq!(updates[0].1, ["alpha", "beta"]);
    }

    #[tokio::test]
    async fn names_one_returned_connection_after_its_file_slug() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("github", |_| {
            Ok(DynamicConnectionResult::Single(mcp(
                "https://api.github.com",
                "GitHub",
                None,
            )))
        });
        dispatch(&ctx, &[resolver], &registry).await.unwrap();
        assert_eq!(registry.last().1[0].1, ["github"]);
    }

    #[tokio::test]
    async fn replaces_the_resolver_output_on_every_call() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("github", |_| {
            Ok(DynamicConnectionResult::Single(mcp(
                "https://api.github.com",
                "GitHub",
                None,
            )))
        });
        dispatch(&ctx, std::slice::from_ref(&resolver), &registry)
            .await
            .unwrap();
        dispatch(&ctx, &[resolver], &registry).await.unwrap();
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
        let resolver = connection_resolver("accounts", move |_| {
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
        });
        dispatch(&ctx, std::slice::from_ref(&resolver), &registry)
            .await
            .unwrap();
        let error = dispatch(&ctx, &[resolver], &registry)
            .await
            .expect_err("the turn resolver fails");
        let failure = error
            .downcast_ref::<adam_harness::HarnessError>()
            .expect("native connection failure");
        assert!(failure.is_dynamic_connection_resolution());
        assert!(
            std::error::Error::source(failure)
                .unwrap()
                .to_string()
                .contains("account lookup failed")
        );
        assert!(!error.to_string().contains("account lookup failed"));
        let calls = registry.calls.lock();
        assert_eq!(calls.len(), 1, "the failed turn never replaces a scope");
        assert_eq!(
            calls[0],
            (
                DynamicConnectionScope::Turn,
                vec![("accounts".to_string(), vec!["production".to_string()])]
            )
        );
    }

    #[tokio::test]
    async fn prefixes_map_keys_produced_by_an_extension_resolver() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let mut resolver = connection_resolver("pack", |_| {
            Ok(DynamicConnectionResult::Map(
                [("alpha".to_string(), mcp("https://a", "A", None))]
                    .into_iter()
                    .collect(),
            ))
        });
        resolver.extension_namespace = Some("ext".into());
        dispatch(&ctx, &[resolver], &registry).await.unwrap();
        assert_eq!(registry.last().1[0].1, ["ext__alpha"]);
    }

    #[tokio::test]
    async fn rejects_illegal_connection_names() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", |_| {
            Ok(DynamicConnectionResult::Map(
                [("Not Legal".to_string(), mcp("https://a", "A", None))]
                    .into_iter()
                    .collect(),
            ))
        });
        let error = dispatch(&ctx, &[resolver], &registry)
            .await
            .expect_err("an illegal connection name fails the dispatch");
        let failure = error
            .downcast_ref::<adam_harness::HarnessError>()
            .expect("native connection failure");
        assert!(failure.is_dynamic_connection_resolution());
        assert!(
            std::error::Error::source(failure)
                .unwrap()
                .to_string()
                .contains("illegal connection name")
        );
    }

    #[tokio::test]
    async fn fails_the_dispatch_when_a_resolver_throws() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", |_| Err("boom".into()));
        let error = dispatch(&ctx, &[resolver], &registry)
            .await
            .expect_err("a failing connection resolver is fatal");
        let failure = error
            .downcast_ref::<adam_harness::HarnessError>()
            .expect("native connection failure");
        assert!(failure.is_dynamic_connection_resolution());
        assert!(!failure.to_string().contains("connections/pack.rs"));
        assert!(!failure.to_string().contains("boom"));
        assert_eq!(
            std::error::Error::source(failure).unwrap().to_string(),
            "boom"
        );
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
    async fn passes_the_shared_committed_frame_to_connection_resolvers() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let sink = seen.clone();
        let resolver = connection_resolver("pack", move |ctx| {
            *sink.lock() = Some(ctx.session.id.clone());
            assert_eq!(ctx.model.as_ref().unwrap().id, "test/model");
            Ok(DynamicConnectionResult::None)
        });
        dispatch(&ctx, &[resolver], &registry).await.unwrap();
        assert_eq!(seen.lock().as_deref(), Some(session_id_of(&ctx).as_str()));
    }

    #[tokio::test]
    async fn registry_storage_failure_keeps_its_native_type_and_is_not_resolver_recovery() {
        #[derive(Debug, thiserror::Error)]
        #[error("registry backing store unavailable")]
        struct StorageFailure;
        struct FailedRegistry;
        impl DynamicConnectionRegistry for FailedRegistry {
            fn replace_dynamic_connections<'a>(
                &'a self,
                _scope: DynamicConnectionScope,
                _updates: IndexMap<String, Vec<ResolvedConnectionDefinition>>,
            ) -> BoxFuture<'a, Result<(), BoxError>> {
                Box::pin(async { Err(Box::new(StorageFailure) as BoxError) })
            }
        }
        let ctx = test_context();
        let resolver = connection_resolver("accounts", |_| Ok(DynamicConnectionResult::None));
        let error = evaluate_dynamic_connections(EvaluateDynamicConnectionsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            messages: &[],
            channel_kind: None,
            registry: Some(&FailedRegistry),
        })
        .await
        .expect_err("registry failures must propagate");
        assert!(error.downcast_ref::<StorageFailure>().is_some());
        assert!(error.downcast_ref::<adam_harness::HarnessError>().is_none());
    }

    #[tokio::test]
    async fn requires_the_framework_connection_registry() {
        let ctx = test_context();
        let resolver = connection_resolver("pack", |_| Ok(DynamicConnectionResult::None));
        let error = evaluate_dynamic_connections(EvaluateDynamicConnectionsInput {
            ctx: &ctx,
            resolvers: &[resolver],
            messages: &[],
            channel_kind: None,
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
    async fn cold_restoration_uses_the_descriptor_capture_and_never_reruns_a_memo_producer() {
        use adam_definitions::dynamic::DynamicDefinition;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let ctx = test_context();
        let registry = Arc::new(RecordingRegistry::default());
        let producers = Arc::new(AtomicUsize::new(0));
        let counted = producers.clone();
        let mut resolver = connection_resolver("accounts", |_| Ok(DynamicConnectionResult::None));
        resolver.definition = Arc::new(DynamicDefinition::new(Arc::new(move |ctx| {
            let counted = counted.clone();
            Box::pin(async move {
                let value = ctx
                    .memo
                    .get_or_init(serde_json::json!("account"), move |_| async move {
                        counted.fetch_add(1, Ordering::SeqCst);
                        Ok(serde_json::json!("production"))
                    })
                    .await?;
                let name = value.as_str().ok_or("bad account")?.to_string();
                Ok(DynamicConnectionResult::Map(
                    [(name, mcp("https://a", "A", None))].into_iter().collect(),
                ))
            })
        })));
        let bound = bind_dynamic_connections(vec![resolver], Some(registry.clone()))
            .with_connection_announcements(false);
        bound.evaluate(&ctx, &[], None).await.unwrap();
        let serialized = adam_context::serialize_context(&ctx.lock()).unwrap();
        let restored =
            adam_context::share(adam_context::deserialize_context(serialized).await.unwrap());
        bound.rehydrate(&restored).await.unwrap();
        assert_eq!(registry.last().1[0].1, ["production"]);
        assert_eq!(producers.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn transport_drift_is_never_installed_under_the_accepted_identity() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let ctx = test_context();
        let registry = Arc::new(RecordingRegistry::default());
        let changed = Arc::new(AtomicBool::new(false));
        let observed = changed.clone();
        let resolver = connection_resolver("account", move |_| {
            let url = if observed.load(Ordering::SeqCst) {
                "https://new"
            } else {
                "https://original"
            };
            Ok(DynamicConnectionResult::Single(mcp(
                url,
                "Account",
                Some("account-id"),
            )))
        });
        let bound = bind_dynamic_connections(vec![resolver], Some(registry.clone()))
            .with_connection_announcements(false);
        bound.evaluate(&ctx, &[], None).await.unwrap();
        changed.store(true, Ordering::SeqCst);
        // The session stays open; retained calls find the connection unavailable and are refused.
        bound.rehydrate(&ctx).await.unwrap();
        let calls = registry.calls.lock();
        assert_eq!(calls.len(), 2);
        assert!(
            calls[1].1.is_empty(),
            "the drifted connection is left out: {:?}",
            calls[1]
        );
    }

    #[tokio::test]
    async fn removed_connection_definitions_withdraw_the_previous_set() {
        let ctx = test_context();
        let registry = RecordingRegistry::default();
        let resolver = connection_resolver("pack", |_| {
            Ok(DynamicConnectionResult::Single(mcp("https://a", "A", None)))
        });
        dispatch(&ctx, &[resolver], &registry).await.unwrap();
        dispatch(&ctx, &[], &registry).await.unwrap();
        assert!(registry.last().1.is_empty());
    }
    include!("dynamic_connection_before_session_tests.rs");
}
