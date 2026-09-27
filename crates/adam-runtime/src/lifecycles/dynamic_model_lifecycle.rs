//! Dynamic model selection dispatch (`context/dynamic-model-lifecycle.ts`).
//!
//! The error type eve declares here (`DynamicModelSelectionError`, code
//! `EVE_DYNAMIC_MODEL_SELECTION_FAILED`) already lives in `adam-harness`
//! ([`HarnessError::DynamicModelSelection`]); this module re-exports the constructor and the
//! predicate under eve's names so the port stays reviewable.
//!
//! eve's "rejects null and malformed selections" is **eve-only**: adam's dynamic model resolver
//! returns a statically typed [`ModelSelection`] from a native Rust closure
//! (`Result<ModelSelection, BoxError>`), so there is no runtime "returned no model" / "unknown
//! key(s)" JSON-shape validation surface to probe, the same reason `context/
//! dynamic-connection-lifecycle.test.ts`'s "fails closed when a handler returns an unbranded
//! connection" and `context/dynamic-instruction-lifecycle.test.ts`'s "logs and skips unbranded
//! return values" have no adam port. The existing `rejects_malformed_selections` test below
//! (empty-model-id validation) is unrelated adam-only extra coverage, uncounted, like
//! `ignores_events_the_resolver_did_not_declare`.

use std::sync::Arc;

use adam_context::keys::{
    LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY, LiveDynamicModelSelection,
    SESSION_DYNAMIC_MODEL_REFERENCE_KEY, TURN_DYNAMIC_MODEL_REFERENCE_KEY,
};
use adam_context::{ContextKey, SharedContext};
use adam_definitions::agent::ModelSelection;
use adam_definitions::context::CancelToken;
use adam_definitions::dynamic::DynamicEvent;
use adam_harness::error::{DYNAMIC_MODEL_SELECTION_ERROR_CODE, HarnessError, HarnessResult};
use adam_model::catalog::RuntimeModelCatalog;
use adam_model::mock::MOCK_DEFAULT_PROVIDER;
use adam_model::resolve::EnvCredentials;
use adam_protocol::{ModelMessage, StreamEventBody};

use crate::lifecycles::resolve_context::build_lifecycle_resolve_context;
use crate::model::{
    ResolvedRuntimeModelSelection, RuntimeModelResolutionScope, SelectionDurability,
    load_dynamic_runtime_model_definition, resolve_runtime_model_selection,
};
use crate::types::RuntimeDynamicModelReference;

/// eve's `ALLOWED_DYNAMIC_MODEL_EVENTS`.
pub const ALLOWED_DYNAMIC_MODEL_EVENTS: [DynamicEvent; 3] = [
    DynamicEvent::SessionStarted,
    DynamicEvent::TurnStarted,
    DynamicEvent::StepStarted,
];

/// eve re-exports the stable code from this module; keep the same path available.
pub use adam_harness::error::DYNAMIC_MODEL_SELECTION_ERROR_CODE as DYNAMIC_MODEL_SELECTION_CODE;

/// `new DynamicModelSelectionError(error)`.
pub fn dynamic_model_selection_error(cause: HarnessError) -> HarnessError {
    HarnessError::dynamic_model_selection(cause)
}

/// `isDynamicModelSelectionError(error)`.
pub fn is_dynamic_model_selection_error(error: &HarnessError) -> bool {
    error.is_dynamic_model_selection()
}

fn is_dynamic_model_event_name(event: &StreamEventBody) -> Option<DynamicEvent> {
    DynamicEvent::parse(event.event_type())
        .filter(|event| ALLOWED_DYNAMIC_MODEL_EVENTS.contains(event))
}

fn durable_key_for_event(
    event: DynamicEvent,
) -> Option<&'static ContextKey<Option<adam_context::keys::RuntimeModelReference>>> {
    match event {
        DynamicEvent::SessionStarted => Some(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY),
        DynamicEvent::TurnStarted => Some(&TURN_DYNAMIC_MODEL_REFERENCE_KEY),
        DynamicEvent::StepStarted => None,
    }
}

/// Inputs to [`dispatch_dynamic_model_event`].
pub struct DispatchDynamicModelEventInput<'a> {
    pub abort: Option<&'a CancelToken>,
    pub ctx: &'a SharedContext,
    pub dynamic_model: Option<&'a RuntimeDynamicModelReference>,
    pub event: &'a StreamEventBody,
    pub messages: &'a [ModelMessage],
    pub scope: &'a RuntimeModelResolutionScope,
    pub catalog: &'a dyn RuntimeModelCatalog,
    /// The active channel adapter's kind, for the resolve context.
    pub channel_kind: Option<String>,
    /// `shouldMockAuthoredRuntimeModels()`: whether step-scoped live provider instances should be
    /// stripped down to their reference. Read once at the real dispatch boundary
    /// ([`create_runtime_dynamic_model_event_dispatcher`]) instead of read internally, so tests
    /// can drive both branches deterministically instead of depending on ambient env state.
    pub mock_authored_models: bool,
}

/// `dispatchDynamicModelEvent`: runs the authored `agent.rs` model resolver for one lifecycle
/// event and records the selection in the scope-appropriate context slot.
///
/// Every failure surfaces as [`HarnessError::DynamicModelSelection`] so the harness can map it
/// onto the `EVE_DYNAMIC_MODEL_SELECTION_FAILED` semantic error.
pub async fn dispatch_dynamic_model_event(
    input: DispatchDynamicModelEventInput<'_>,
) -> HarnessResult<()> {
    let Some(dynamic_model) = input.dynamic_model else {
        return Ok(());
    };
    let Some(event_name) = is_dynamic_model_event_name(input.event) else {
        return Ok(());
    };
    if !dynamic_model
        .event_names
        .iter()
        .any(|name| name == event_name.as_str())
    {
        return Ok(());
    }

    set_selection_for_event(input.ctx, event_name, None, input.mock_authored_models);
    let outcome = resolve_selection(&input, dynamic_model, event_name).await;
    match outcome {
        Ok(selection) => {
            set_selection_for_event(
                input.ctx,
                event_name,
                Some(selection),
                input.mock_authored_models,
            );
            Ok(())
        }
        Err(error) => Err(HarnessError::dynamic_model_selection(error)),
    }
}

async fn resolve_selection(
    input: &DispatchDynamicModelEventInput<'_>,
    dynamic_model: &RuntimeDynamicModelReference,
    event_name: DynamicEvent,
) -> HarnessResult<ResolvedRuntimeModelSelection> {
    let definition = load_dynamic_runtime_model_definition(dynamic_model, input.scope)
        .map_err(HarnessError::from_box)?;
    let Some(handler) = definition.handler(event_name) else {
        return Err(HarnessError::message(format!(
            "Dynamic model resolver is missing its compiled \"{}\" handler.",
            event_name.as_str()
        )));
    };

    throw_if_aborted(input.abort)?;
    let mut resolve_ctx = build_lifecycle_resolve_context(
        input.ctx,
        input.messages.to_vec(),
        input.channel_kind.clone(),
    )
    .map_err(HarnessError::from_box)?;
    resolve_ctx.abort = input.abort.cloned();
    let event_value = serde_json::to_value(input.event).map_err(|error| {
        HarnessError::message(format!("Cannot serialize the lifecycle event: {error}"))
    })?;
    let raw_result: ModelSelection = handler(event_value, resolve_ctx)
        .await
        .map_err(HarnessError::from_box)?;
    throw_if_aborted(input.abort)?;

    let durability = if event_name == DynamicEvent::StepStarted {
        SelectionDurability::Live
    } else {
        SelectionDurability::Durable
    };
    resolve_runtime_model_selection(input.catalog, durability, raw_result, input.ctx)
        .await
        .map_err(HarnessError::from_box)
}

fn throw_if_aborted(abort: Option<&CancelToken>) -> HarnessResult<()> {
    match abort {
        Some(token) if token.is_cancelled() => Err(HarnessError::turn_cancelled()),
        _ => Ok(()),
    }
}

/// Whether the selection's live provider instance is the deterministic mock adapter.
fn is_mock_model(selection: &ResolvedRuntimeModelSelection) -> bool {
    selection
        .model
        .as_ref()
        .is_some_and(|instance| instance.provider == MOCK_DEFAULT_PROVIDER)
}

fn set_selection_for_event(
    ctx: &SharedContext,
    event: DynamicEvent,
    selection: Option<ResolvedRuntimeModelSelection>,
    mock_authored_models: bool,
) {
    if event == DynamicEvent::StepStarted {
        // Replace real providers in mock mode, but keep explicitly scripted responders.
        let stored = selection.map(|selection| {
            let drop_instance =
                selection.model.is_some() && !is_mock_model(&selection) && mock_authored_models;
            LiveDynamicModelSelection {
                model: if drop_instance {
                    None
                } else {
                    selection.model.clone()
                },
                reference: selection.reference,
            }
        });
        ctx.lock()
            .set_virtual_context(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY, stored);
        return;
    }
    let Some(durable_key) = durable_key_for_event(event) else {
        return;
    };
    ctx.lock()
        .set(durable_key, selection.map(|selection| selection.reference));
}

/// Builds the [`adam_harness::types::DispatchDynamicModelEventFn`] the tool loop calls on
/// `step.started` (`createRuntimeDynamicModelEventDispatcher` in `execution/node-step.ts`).
pub fn create_runtime_dynamic_model_event_dispatcher(
    scope: RuntimeModelResolutionScope,
    dynamic_model: RuntimeDynamicModelReference,
    catalog: Arc<dyn RuntimeModelCatalog>,
    abort: Option<CancelToken>,
    channel_kind: Option<String>,
) -> adam_harness::types::DispatchDynamicModelEventFn {
    let mock_authored_models = EnvCredentials::from_env().mock_authored_models;
    Arc::new(
        move |input: adam_harness::types::DispatchDynamicModelEventInput| {
            let scope = scope.clone();
            let dynamic_model = dynamic_model.clone();
            let catalog = catalog.clone();
            let abort = abort.clone();
            let channel_kind = channel_kind.clone();
            Box::pin(async move {
                dispatch_dynamic_model_event(DispatchDynamicModelEventInput {
                    abort: abort.as_ref(),
                    ctx: &input.ctx,
                    dynamic_model: Some(&dynamic_model),
                    event: &input.event,
                    messages: &input.messages,
                    scope: &scope,
                    catalog: &*catalog,
                    channel_kind,
                    mock_authored_models,
                })
                .await
            })
        },
    )
}

/// eve's `DYNAMIC_MODEL_SELECTION_ERROR_CODE` under its original name.
pub const EVE_DYNAMIC_MODEL_SELECTION_FAILED: &str = DYNAMIC_MODEL_SELECTION_ERROR_CODE;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
    use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
    use adam_compiler::namespace::ModuleNamespace;
    use adam_context::ContextReaderExt;
    use adam_context::keys::{
        SESSION_DYNAMIC_MODEL_REFERENCE_KEY, TURN_DYNAMIC_MODEL_REFERENCE_KEY,
    };
    use adam_definitions::Export;
    use adam_definitions::agent::{AgentDefinition, AgentModel, ModelInstance, StaticModel};
    use indexmap::IndexMap;
    use std::sync::Arc;

    /// A module map whose single `agent.rs` export carries a dynamic model resolver.
    fn model_scope(
        events: &[DynamicEvent],
        handler: impl Fn(
            adam_protocol::JsonValue,
            adam_definitions::dynamic::DynamicResolveContext,
        ) -> Result<ModelSelection, adam_definitions::BoxError>
        + Clone
        + Send
        + Sync
        + 'static,
    ) -> (RuntimeModelResolutionScope, RuntimeDynamicModelReference) {
        let source = source("agent.rs");
        let definition = dynamic_definition::<ModelSelection>(events, handler);
        let agent = AgentDefinition::new(AgentModel::Dynamic(definition));
        let namespace = ModuleNamespace::default_export(Export::Agent(Arc::new(agent)));
        let mut modules = IndexMap::new();
        modules.insert(source.source_id.clone(), namespace);
        let mut nodes = IndexMap::new();
        nodes.insert(
            ROOT_COMPILED_AGENT_NODE_ID.to_string(),
            CompiledModuleNodeScope { modules },
        );
        (
            RuntimeModelResolutionScope {
                module_map: Arc::new(CompiledModuleMap { nodes }),
                node_id: None,
            },
            RuntimeDynamicModelReference {
                event_names: events.iter().map(|e| e.as_str().to_string()).collect(),
                source,
            },
        )
    }

    fn id_selection(id: &str) -> ModelSelection {
        ModelSelection {
            model: StaticModel::Id(id.to_string()),
            reasoning: None,
            model_context_window_tokens: Some(200_000),
            model_options: None,
        }
    }

    async fn dispatch(
        ctx: &SharedContext,
        scope: &RuntimeModelResolutionScope,
        dynamic_model: &RuntimeDynamicModelReference,
        event: &StreamEventBody,
        abort: Option<&CancelToken>,
        mock_authored_models: bool,
    ) -> HarnessResult<()> {
        dispatch_dynamic_model_event(DispatchDynamicModelEventInput {
            abort,
            ctx,
            dynamic_model: Some(dynamic_model),
            event,
            messages: &[],
            scope,
            catalog: &TestCatalog,
            channel_kind: None,
            mock_authored_models,
        })
        .await
    }

    #[tokio::test]
    async fn persists_session_scoped_model_references() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::SessionStarted], |_, _| {
            Ok(id_selection("openai/gpt-5"))
        });
        dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &session_started(),
            None,
            false,
        )
        .await
        .unwrap();
        let stored = ctx
            .lock()
            .get(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY)
            .cloned()
            .flatten()
            .expect("a session-scoped selection");
        assert_eq!(stored.id(), "openai/gpt-5");
    }

    #[tokio::test]
    async fn replaces_turn_scoped_selections_on_each_matching_turn() {
        let ctx = test_context();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::TurnStarted], move |_, _| {
            let index = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(id_selection(&format!("openai/gpt-{index}")))
        });
        dispatch(&ctx, &scope, &dynamic_model, &turn_started(1), None, false)
            .await
            .unwrap();
        dispatch(&ctx, &scope, &dynamic_model, &turn_started(2), None, false)
            .await
            .unwrap();
        let stored = ctx
            .lock()
            .get(&TURN_DYNAMIC_MODEL_REFERENCE_KEY)
            .cloned()
            .flatten()
            .unwrap();
        assert_eq!(stored.id(), "openai/gpt-1");
    }

    #[tokio::test]
    async fn prefers_step_then_turn_then_session_selections() {
        let ctx = test_context();
        let session = model_reference("openai/session");
        let turn = model_reference("openai/turn");
        {
            let mut guard = ctx.lock();
            guard.set(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY, Some(session));
            guard.set(&TURN_DYNAMIC_MODEL_REFERENCE_KEY, Some(turn));
        }
        let effective = adam_context::effective_model::get_effective_model_selection(&*ctx.lock())
            .unwrap()
            .unwrap();
        assert_eq!(effective.reference.id(), "openai/turn");

        let (scope, dynamic_model) = model_scope(&[DynamicEvent::StepStarted], |_, _| {
            Ok(id_selection("openai/step"))
        });
        dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &step_started("turn_1", 0),
            None,
            false,
        )
        .await
        .unwrap();
        let effective = adam_context::effective_model::get_effective_model_selection(&*ctx.lock())
            .unwrap()
            .unwrap();
        assert_eq!(effective.reference.id(), "openai/step");
    }

    #[tokio::test]
    async fn exposes_the_lower_precedence_model_to_a_resolver() {
        let ctx = test_context();
        ctx.lock().set(
            &SESSION_DYNAMIC_MODEL_REFERENCE_KEY,
            Some(model_reference("openai/session")),
        );
        let seen: Arc<parking_lot::Mutex<Option<String>>> = Arc::new(parking_lot::Mutex::new(None));
        let sink = seen.clone();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::TurnStarted], move |_, ctx| {
            *sink.lock() = ctx.model.as_ref().map(|model| model.id.clone());
            Ok(id_selection("openai/turn"))
        });
        dispatch(&ctx, &scope, &dynamic_model, &turn_started(1), None, false)
            .await
            .unwrap();
        assert_eq!(seen.lock().as_deref(), Some("openai/session"));
    }

    #[tokio::test]
    async fn persists_registered_mock_instances_at_durable_scopes() {
        // `adam::models::mock(name)` is pure identity over the process-global mock registry, so
        // a `session.started` resolver may select it durably (the fixture agents do exactly
        // this in place of eve's `EVE_MOCK_AUTHORED_MODELS` interception).
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::SessionStarted], |_, _| {
            Ok(ModelSelection {
                model: StaticModel::Instance(ModelInstance {
                    provider: adam_model::mock::MOCK_DEFAULT_PROVIDER.into(),
                    model_id: "scripted".into(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: None,
                model_context_window_tokens: Some(200_000),
                model_options: None,
            })
        });
        dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &session_started(),
            None,
            false,
        )
        .await
        .expect("a registered mock instance persists at session scope");
        let stored = ctx
            .lock()
            .get(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY)
            .cloned()
            .flatten()
            .expect("session selection recorded");
        assert_eq!(stored.model.id, "eve-mock/scripted");
        assert!(matches!(
            stored.model.routing,
            adam_definitions::agent::ModelRouting::External { ref provider } if provider == "eve-mock"
        ));
    }

    #[tokio::test]
    async fn rejects_live_provider_instances_at_durable_scopes() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::SessionStarted], |_, _| {
            Ok(ModelSelection {
                model: StaticModel::Instance(ModelInstance {
                    provider: "anthropic".into(),
                    model_id: "claude".into(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: None,
                model_context_window_tokens: Some(200_000),
                model_options: None,
            })
        });
        let error = dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &session_started(),
            None,
            false,
        )
        .await
        .expect_err("a provider object cannot be persisted");
        assert!(is_dynamic_model_selection_error(&error));
        assert!(error.to_string().contains("must be serializable"));
        assert!(
            ctx.lock()
                .get(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY)
                .cloned()
                .flatten()
                .is_none()
        );
    }

    #[tokio::test]
    async fn keeps_step_scoped_live_provider_instances_outside_mock_mode() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::StepStarted], |_, _| {
            Ok(ModelSelection {
                model: StaticModel::Instance(ModelInstance {
                    provider: "anthropic".into(),
                    model_id: "claude".into(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: None,
                model_context_window_tokens: Some(200_000),
                model_options: None,
            })
        });
        dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &step_started("turn_1", 0),
            None,
            false,
        )
        .await
        .unwrap();
        let stored = ctx
            .lock()
            .get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY)
            .cloned()
            .flatten()
            .expect("a live step selection");
        assert!(
            stored.model.is_some(),
            "outside mock mode the live provider instance is kept"
        );
    }

    /// eve: "strips step-scoped live provider instances in mock mode".
    #[tokio::test]
    async fn strips_step_scoped_live_provider_instances_in_mock_mode() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::StepStarted], |_, _| {
            Ok(ModelSelection {
                model: StaticModel::Instance(ModelInstance {
                    provider: "openai.responses".into(),
                    model_id: "gpt-step".into(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: None,
                model_context_window_tokens: Some(64_000),
                model_options: None,
            })
        });
        dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &step_started("turn_0", 0),
            None,
            true,
        )
        .await
        .unwrap();
        let stored = ctx
            .lock()
            .get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY)
            .cloned()
            .flatten()
            .expect("a live step selection");
        assert!(
            stored.model.is_none(),
            "mock mode strips the live provider instance"
        );
        assert_eq!(stored.reference.id(), "openai/gpt-step");
    }

    /// eve: "keeps explicit mock responders in $nodeEnv with override $mockAuthored" (`it.each`
    /// over `{nodeEnv: "test", mockAuthored: ""}` and `{nodeEnv: "production", mockAuthored:
    /// "1"}`, 2 cases consolidated: adam's mock gate is a single boolean, so both eve sub-cases
    /// collapse to `mock_authored_models: true`).
    #[tokio::test]
    async fn keeps_explicit_mock_responders_regardless_of_mock_mode() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::StepStarted], |_, _| {
            Ok(ModelSelection {
                model: StaticModel::Instance(ModelInstance {
                    provider: MOCK_DEFAULT_PROVIDER.into(),
                    model_id: "scripted-dispatcher".into(),
                    base_url: None,
                    api_key_env: None,
                    api: None,
                    provider_options: None,
                }),
                reasoning: None,
                model_context_window_tokens: Some(64_000),
                model_options: None,
            })
        });
        dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &step_started("turn_0", 0),
            None,
            true,
        )
        .await
        .unwrap();
        let stored = ctx
            .lock()
            .get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY)
            .cloned()
            .flatten()
            .expect("a live step selection");
        assert!(
            stored.model.is_some(),
            "an explicit mock responder is kept even in mock mode"
        );
    }

    #[tokio::test]
    async fn propagates_resolver_exceptions_without_selecting_a_fallback() {
        let ctx = test_context();
        let (scope, dynamic_model) =
            model_scope(&[DynamicEvent::TurnStarted], |_, _| Err("boom".into()));
        let error = dispatch(&ctx, &scope, &dynamic_model, &turn_started(1), None, false)
            .await
            .expect_err("resolver failures surface");
        assert!(is_dynamic_model_selection_error(&error));
        assert_eq!(
            ctx.lock()
                .get(&TURN_DYNAMIC_MODEL_REFERENCE_KEY)
                .cloned()
                .flatten(),
            None
        );
    }

    #[tokio::test]
    async fn rejects_malformed_selections() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::TurnStarted], |_, _| {
            Ok(ModelSelection {
                model: StaticModel::Id("   ".into()),
                reasoning: None,
                model_context_window_tokens: Some(200_000),
                model_options: None,
            })
        });
        let error = dispatch(&ctx, &scope, &dynamic_model, &turn_started(1), None, false)
            .await
            .expect_err("an empty model id is rejected");
        assert!(error.to_string().contains("empty model id"));
    }

    #[tokio::test]
    async fn passes_cancellation_to_the_resolver_and_never_commits_a_cancelled_selection() {
        let ctx = test_context();
        let abort = CancelToken::default();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::TurnStarted], |_, resolve_ctx| {
            assert!(
                resolve_ctx.abort.is_some(),
                "the resolver receives the token"
            );
            Ok(id_selection("openai/gpt-5"))
        });
        abort.cancel();
        let error = dispatch(
            &ctx,
            &scope,
            &dynamic_model,
            &turn_started(1),
            Some(&abort),
            false,
        )
        .await
        .expect_err("a cancelled turn never selects a model");
        assert!(is_dynamic_model_selection_error(&error));
        assert_eq!(
            ctx.lock()
                .get(&TURN_DYNAMIC_MODEL_REFERENCE_KEY)
                .cloned()
                .flatten(),
            None
        );
    }

    #[tokio::test]
    async fn ignores_events_the_resolver_did_not_declare() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(&[DynamicEvent::SessionStarted], |_, _| {
            Ok(id_selection("openai/gpt-5"))
        });
        dispatch(&ctx, &scope, &dynamic_model, &turn_started(1), None, false)
            .await
            .unwrap();
        assert!(!ctx.lock().has(&TURN_DYNAMIC_MODEL_REFERENCE_KEY));
    }
}
