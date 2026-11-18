//! Model selection evaluated from the current immutable frame before every model call.

use adam_context::SharedContext;
use adam_context::keys::{LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY, LiveDynamicModelSelection};
use adam_definitions::context::CancelToken;
use adam_harness::error::{DYNAMIC_MODEL_SELECTION_ERROR_CODE, HarnessError, HarnessResult};
use adam_model::catalog::RuntimeModelCatalog;
use adam_model::mock::MOCK_DEFAULT_PROVIDER;
use adam_protocol::ModelMessage;

use crate::lifecycles::resolve_context::{check_dynamic_evaluation_abort, evaluate_dynamic};
use crate::model::{
    ResolvedRuntimeModelSelection, RuntimeModelResolutionScope, SelectionDurability,
    load_dynamic_runtime_model_definition, resolve_runtime_model_selection,
};
use crate::types::RuntimeDynamicModelReference;

pub use adam_harness::error::DYNAMIC_MODEL_SELECTION_ERROR_CODE as DYNAMIC_MODEL_SELECTION_CODE;

pub fn dynamic_model_selection_error(cause: HarnessError) -> HarnessError {
    HarnessError::dynamic_model_selection(cause)
}

pub fn is_dynamic_model_selection_error(error: &HarnessError) -> bool {
    error.is_dynamic_model_selection()
}

/// Inputs for one model-selection evaluation. Observations come from the shared frame builder.
pub struct EvaluateDynamicModelInput<'a> {
    pub abort: Option<&'a CancelToken>,
    pub ctx: &'a SharedContext,
    pub dynamic_model: Option<&'a RuntimeDynamicModelReference>,
    pub messages: &'a [ModelMessage],
    pub scope: &'a RuntimeModelResolutionScope,
    pub catalog: &'a dyn RuntimeModelCatalog,
    pub channel_kind: Option<String>,
    pub mock_authored_models: bool,
}

/// Evaluates and normalizes the live choice without retaining a lifecycle-specific model cache.
pub async fn evaluate_dynamic_model(input: EvaluateDynamicModelInput<'_>) -> HarnessResult<()> {
    let Some(dynamic_model) = input.dynamic_model else {
        return Ok(());
    };
    let resolved = resolve_selection(&input, dynamic_model)
        .await
        .map_err(HarnessError::dynamic_model_selection)?;
    check_dynamic_evaluation_abort(input.ctx)
        .map_err(HarnessError::from_box)
        .map_err(HarnessError::dynamic_model_selection)?;
    throw_if_aborted(input.abort).map_err(HarnessError::dynamic_model_selection)?;
    let drop_instance =
        resolved.model.is_some() && !is_mock_model(&resolved) && input.mock_authored_models;
    input.ctx.lock().set_virtual_context(
        &LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY,
        Some(LiveDynamicModelSelection {
            model: if drop_instance { None } else { resolved.model },
            reference: resolved.reference,
        }),
    );
    Ok(())
}

async fn resolve_selection(
    input: &EvaluateDynamicModelInput<'_>,
    dynamic_model: &RuntimeDynamicModelReference,
) -> HarnessResult<ResolvedRuntimeModelSelection> {
    let definition = load_dynamic_runtime_model_definition(dynamic_model, input.scope)
        .map_err(HarnessError::from_box)?;
    throw_if_aborted(input.abort)?;
    let evaluation = evaluate_dynamic(
        input.ctx,
        &dynamic_model.source,
        "model",
        &definition,
        input.messages.to_vec(),
        input.channel_kind.clone(),
    )
    .await
    .map_err(HarnessError::from_box)?;
    let (selection, commit) = evaluation.into_parts();
    throw_if_aborted(input.abort)?;
    let resolved = resolve_runtime_model_selection(
        input.catalog,
        SelectionDurability::Live,
        selection,
        input.ctx,
    )
    .await
    .map_err(HarnessError::from_box)?;
    throw_if_aborted(input.abort)?;
    commit.commit().map_err(HarnessError::from_box)?;
    Ok(resolved)
}

fn throw_if_aborted(abort: Option<&CancelToken>) -> HarnessResult<()> {
    match abort {
        Some(token) if token.is_cancelled() => Err(HarnessError::turn_cancelled()),
        _ => Ok(()),
    }
}

fn is_mock_model(selection: &ResolvedRuntimeModelSelection) -> bool {
    selection
        .model
        .as_ref()
        .is_some_and(|instance| instance.provider == MOCK_DEFAULT_PROVIDER)
}

pub const EVE_DYNAMIC_MODEL_SELECTION_FAILED: &str = DYNAMIC_MODEL_SELECTION_ERROR_CODE;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID;
    use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
    use adam_compiler::namespace::ModuleNamespace;
    use adam_context::ContextReaderExt;
    use adam_context::keys::LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY;
    use adam_definitions::Export;
    use adam_definitions::agent::{
        AgentDefinition, AgentModel, ModelInstance, ModelSelection, StaticModel,
    };
    use indexmap::IndexMap;
    use std::sync::Arc;

    /// A module map whose single `agent.rs` export carries a dynamic model resolver.
    fn model_scope(
        handler: impl Fn(
            adam_definitions::dynamic::DynamicResolveContext,
        ) -> Result<ModelSelection, adam_definitions::BoxError>
        + Clone
        + Send
        + Sync
        + 'static,
    ) -> (RuntimeModelResolutionScope, RuntimeDynamicModelReference) {
        let source = source("agent.rs");
        let definition = dynamic_definition::<ModelSelection>(handler);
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
            RuntimeDynamicModelReference { source },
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
        abort: Option<&CancelToken>,
        mock_authored_models: bool,
    ) -> HarnessResult<()> {
        evaluate_dynamic_model(EvaluateDynamicModelInput {
            abort,
            ctx,
            dynamic_model: Some(dynamic_model),
            messages: &[],
            scope,
            catalog: &TestCatalog,
            channel_kind: None,
            mock_authored_models,
        })
        .await
    }

    #[tokio::test]
    async fn keeps_step_scoped_live_provider_instances_outside_mock_mode() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(|_| {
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
        dispatch(&ctx, &scope, &dynamic_model, None, false)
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
        let (scope, dynamic_model) = model_scope(|_| {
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
        dispatch(&ctx, &scope, &dynamic_model, None, true)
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
        let (scope, dynamic_model) = model_scope(|_| {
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
        dispatch(&ctx, &scope, &dynamic_model, None, true)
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
        let (scope, dynamic_model) = model_scope(|_| Err("boom".into()));
        let error = dispatch(&ctx, &scope, &dynamic_model, None, false)
            .await
            .expect_err("resolver failures surface");
        assert!(is_dynamic_model_selection_error(&error));
        assert!(
            ctx.lock()
                .get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY)
                .cloned()
                .flatten()
                .is_none()
        );
    }

    #[tokio::test]
    async fn rejects_malformed_selections() {
        let ctx = test_context();
        let (scope, dynamic_model) = model_scope(|_| {
            Ok(ModelSelection {
                model: StaticModel::Id("   ".into()),
                reasoning: None,
                model_context_window_tokens: Some(200_000),
                model_options: None,
            })
        });
        let error = dispatch(&ctx, &scope, &dynamic_model, None, false)
            .await
            .expect_err("an empty model id is rejected");
        assert!(error.to_string().contains("empty model id"));
    }

    #[tokio::test]
    async fn never_evaluates_or_commits_a_pre_cancelled_selection() {
        let ctx = test_context();
        let abort = CancelToken::default();
        let (scope, dynamic_model) = model_scope(|resolve_ctx| {
            assert!(
                resolve_ctx.abort.is_some(),
                "the resolver receives the token"
            );
            Ok(id_selection("openai/gpt-5"))
        });
        abort.cancel();
        let error = dispatch(&ctx, &scope, &dynamic_model, Some(&abort), false)
            .await
            .expect_err("a cancelled turn never selects a model");
        assert!(is_dynamic_model_selection_error(&error));
        assert!(
            ctx.lock()
                .get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY)
                .cloned()
                .flatten()
                .is_none()
        );
    }

    #[tokio::test]
    async fn reevaluates_the_current_model_without_exposing_the_previous_model_to_itself() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let ctx = test_context();
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let (scope, dynamic_model) = model_scope(move |ctx| {
            assert!(ctx.model.is_none());
            let index = counter.fetch_add(1, Ordering::SeqCst);
            Ok(id_selection(&format!("openai/gpt-{index}")))
        });
        dispatch(&ctx, &scope, &dynamic_model, None, false)
            .await
            .unwrap();
        dispatch(&ctx, &scope, &dynamic_model, None, false)
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            ctx.lock()
                .get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY)
                .cloned()
                .flatten()
                .unwrap()
                .reference
                .id(),
            "openai/gpt-1"
        );
    }
}
