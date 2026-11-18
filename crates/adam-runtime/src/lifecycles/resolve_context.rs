//! Evaluation and restoration of ordinary dynamic definitions with exact private mementos.

use crate::BoxError;
use crate::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY};
pub use adam_context::dynamic_evaluation::DynamicEvaluationCapture;
use adam_context::dynamic_memo::{MemoMode, MemoRun, MemoValues};
use adam_context::dynamic_resolve_context::{build_resolve_context, restoring_resolve_context};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext};
use adam_definitions::CancelToken;
use adam_definitions::dynamic::{DynamicDefinition, DynamicFrame, DynamicResolveContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_protocol::ModelMessage;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Default, Serialize, Deserialize)]
struct DefinitionState {
    revision: String,
    captures: BTreeMap<String, DynamicEvaluationCapture>,
}
adam_context::context_key!(static DEFINITION_STATE:DefinitionState="eve.internal.dynamicDefinitions");
adam_context::context_key!(transient static CURRENT_REVISION:String="eve.internal.dynamicRevision");
adam_context::context_key!(transient static CURRENT_ABORT:Option<CancelToken>="eve.internal.dynamicAbort");

pub fn prepare_dynamic_revision(ctx: &SharedContext, revision: &str, abort: Option<CancelToken>) {
    let mut ctx = ctx.lock();
    ctx.set_virtual_context(&CURRENT_REVISION, revision.to_string());
    ctx.set_virtual_context(&CURRENT_ABORT, abort);
}
fn owner_node_id(ctx: &ContextContainer) -> String {
    ctx.get(&BUNDLE_KEY)
        .and_then(|b| b.node_id.clone())
        .unwrap_or_else(|| crate::graph::ROOT_RUNTIME_AGENT_NODE_ID.into())
}
fn owner_key(owner: &str, source: &ModuleSourceRef, scope: &str) -> Result<String, BoxError> {
    Ok(serde_json::to_string(&(owner, source, scope))?)
}
pub fn active_channel_kind(ctx: &SharedContext) -> Option<String> {
    ctx.lock().get(&CHANNEL_KEY).map(|a| a.kind.clone())
}
pub fn build_lifecycle_resolve_context(
    ctx: &SharedContext,
    messages: Vec<ModelMessage>,
    channel_kind: Option<String>,
) -> Result<DynamicResolveContext, BoxError> {
    let guard = ctx.lock();
    build_resolve_context(
        &*guard,
        messages,
        channel_kind.or_else(|| guard.get(&CHANNEL_KEY).map(|a| a.kind.clone())),
    )
    .map_err(Into::into)
}

pub struct DynamicEvaluation<R> {
    value: R,
    commit: DynamicEvaluationCommit,
}
impl<R> DynamicEvaluation<R> {
    pub fn into_parts(self) -> (R, DynamicEvaluationCommit) {
        (self.value, self.commit)
    }
}
pub struct DynamicEvaluationCommit {
    ctx: SharedContext,
    capture: DynamicEvaluationCapture,
    revision: String,
    abort: Option<CancelToken>,
}
impl DynamicEvaluationCommit {
    pub fn frame(&self) -> &DynamicFrame {
        self.capture.frame()
    }
    pub fn memos(&self) -> &MemoValues {
        self.capture.memos()
    }
    pub fn capture(&self) -> &DynamicEvaluationCapture {
        &self.capture
    }
    pub fn commit(self) -> Result<(), BoxError> {
        let mut ctx = self.ctx.lock();
        throw_if_cancelled(self.abort.as_ref())?;
        if ctx
            .get(&CURRENT_REVISION)
            .is_some_and(|r| r != &self.revision)
        {
            return Err("Dynamic deployment changed during evaluation.".into());
        }
        let mut state = ctx
            .get(&DEFINITION_STATE)
            .filter(|s| s.revision == self.revision)
            .cloned()
            .unwrap_or_else(|| DefinitionState {
                revision: self.revision.clone(),
                ..Default::default()
            });
        let key = owner_key(
            self.capture.owner_node_id(),
            self.capture.source(),
            self.capture.scope(),
        )?;
        state.captures.insert(key, self.capture);
        ctx.set(&DEFINITION_STATE, state);
        Ok(())
    }
}

pub async fn evaluate_dynamic<R>(
    ctx: &SharedContext,
    source: &ModuleSourceRef,
    scope: &str,
    definition: &DynamicDefinition<R>,
    messages: Vec<ModelMessage>,
    channel_kind: Option<String>,
) -> Result<DynamicEvaluation<R>, BoxError> {
    let (owner, revision, abort, kept) = {
        let guard = ctx.lock();
        let owner = owner_node_id(&guard);
        let revision = guard.get(&CURRENT_REVISION).cloned().unwrap_or_default();
        let key = owner_key(&owner, source, scope)?;
        let kept = guard
            .get(&DEFINITION_STATE)
            .filter(|s| s.revision == revision)
            .and_then(|s| s.captures.get(&key))
            .filter(|c| c.definition_key() == &definition.definition_key)
            .map(|c| c.memos().clone())
            .unwrap_or_default();
        (
            owner,
            revision,
            guard.get(&CURRENT_ABORT).cloned().flatten(),
            kept,
        )
    };
    throw_if_cancelled(abort.as_ref())?;
    let run = MemoRun::open(
        ctx.lock()
            .get(&adam_context::keys::SESSION_ID_KEY)
            .cloned()
            .unwrap_or_default(),
        owner_key(&owner, source, scope)?,
        kept,
        MemoMode::Evaluate,
        abort.clone().unwrap_or_default(),
    );
    let mut context = build_lifecycle_resolve_context(ctx, messages, channel_kind)?;
    context.memo = run.memo();
    context.abort = abort.clone();
    if scope == "model" {
        context.frame.model = None;
    }
    let frame = context.frame.clone();
    let value = adam_context::scoped(ctx.clone(), (definition.evaluate)(context)).await?;
    throw_if_cancelled(abort.as_ref())?;
    let used = run.finish()?;
    let capture = DynamicEvaluationCapture::new(
        owner,
        source.clone(),
        scope.into(),
        definition.definition_key.clone(),
        frame,
        used,
    );
    Ok(DynamicEvaluation {
        value,
        commit: DynamicEvaluationCommit {
            ctx: ctx.clone(),
            capture,
            revision,
            abort,
        },
    })
}

pub fn capture_dynamic_evaluation(
    ctx: &ContextContainer,
    source: &ModuleSourceRef,
    scope: &str,
) -> Result<DynamicEvaluationCapture, BoxError> {
    let key = owner_key(&owner_node_id(ctx), source, scope)?;
    ctx.get(&DEFINITION_STATE)
        .and_then(|s| s.captures.get(&key))
        .cloned()
        .ok_or_else(|| "Dynamic definition has no retained successful evaluation.".into())
}
pub async fn restore_dynamic<R>(
    ctx: &SharedContext,
    source: &ModuleSourceRef,
    scope: &str,
    definition: &DynamicDefinition<R>,
    capture: &DynamicEvaluationCapture,
) -> Result<R, BoxError> {
    validate_dynamic_restoration(ctx, source, scope, definition, capture)?;
    let run = MemoRun::open(
        capture.frame().session.id.clone(),
        owner_key(capture.owner_node_id(), source, scope)?,
        capture.memos().clone(),
        MemoMode::Restore,
        CancelToken::new(),
    );
    let context = restoring_resolve_context(capture.frame().clone(), run.memo(), None);
    let ambient = restoration_scope(ctx, capture.frame());
    let value = adam_context::scoped(ambient, (definition.evaluate)(context)).await?;
    run.finish()?;
    Ok(value)
}

/// Checks the private retained evaluation before either isolated or native code reconstruction.
pub(crate) fn validate_dynamic_restoration<R>(
    ctx: &SharedContext,
    source: &ModuleSourceRef,
    scope: &str,
    definition: &DynamicDefinition<R>,
    capture: &DynamicEvaluationCapture,
) -> Result<(), BoxError> {
    {
        let guard = ctx.lock();
        if owner_node_id(&guard) != capture.owner_node_id()
            || source != capture.source()
            || scope != capture.scope()
            || &definition.definition_key != capture.definition_key()
            || guard
                .get(&adam_context::keys::SESSION_ID_KEY)
                .is_some_and(|id| id != &capture.frame().session.id)
        {
            return Err(
                "Dynamic restoration does not match its retained runtime owner and definition."
                    .into(),
            );
        }
    }
    Ok(())
}

/// Captured only by the native task-creator bridge, never accepted from HTTP or public facts.
pub fn capture_dynamic_evaluation_state(
    ctx: &ContextContainer,
) -> Option<adam_protocol::JsonValue> {
    ctx.get(&DEFINITION_STATE)
        .and_then(|state| serde_json::to_value(state).ok())
}
pub fn apply_dynamic_evaluation_state(
    ctx: &mut ContextContainer,
    state: adam_protocol::JsonValue,
) -> Result<(), BoxError> {
    ctx.set(
        &DEFINITION_STATE,
        serde_json::from_value::<DefinitionState>(state)?,
    );
    Ok(())
}

/// Applies an exact host-retained task creator snapshot before hydration; never an HTTP field.
pub fn apply_dynamic_evaluation_state_to_serialized(
    context: &mut adam_protocol::JsonObject,
    state: Option<&adam_protocol::JsonValue>,
) -> Result<(), BoxError> {
    match state {
        Some(state) => {
            let parsed: DefinitionState = serde_json::from_value(state.clone())?;
            context.insert(
                DEFINITION_STATE.name().to_string(),
                serde_json::to_value(parsed)?,
            );
        }
        None => {
            context.remove(DEFINITION_STATE.name());
        }
    }
    Ok(())
}

/// Minimal ambient context for rebuilt callbacks. No live parent sandbox, tool, or channel capability.
pub(crate) fn restoration_scope(ctx: &SharedContext, frame: &DynamicFrame) -> SharedContext {
    let mut scope = ContextContainer::new();
    if let Some(bundle) = ctx.lock().get(&BUNDLE_KEY).cloned() {
        scope.set(&BUNDLE_KEY, bundle);
    }
    scope.set(
        &adam_context::keys::SESSION_ID_KEY,
        frame.session.id.clone(),
    );
    scope.set(
        &adam_context::keys::AUTH_KEY,
        frame.session.auth.current.clone(),
    );
    scope.set(
        &adam_context::keys::INITIATOR_AUTH_KEY,
        frame.session.auth.initiator.clone(),
    );
    if let Some(parent) = &frame.session.parent {
        scope.set(&adam_context::keys::PARENT_SESSION_KEY, parent.clone());
    }
    if let Some(conversation) = &frame.conversation {
        scope.set(
            &adam_context::keys::CONVERSATION_CONTEXT_KEY,
            conversation.clone(),
        );
    }
    if let Some(token) = &frame.channel.continuation_token {
        scope.set(&adam_context::keys::CONTINUATION_TOKEN_KEY, token.clone());
    }
    scope.set_virtual_context(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            session_id: frame.session.id.clone(),
            auth: frame.session.auth.clone(),
            parent: frame.session.parent.clone(),
            turn: adam_protocol::SessionTurn {
                id: frame
                    .turn
                    .as_ref()
                    .map(|t| t.id.clone())
                    .unwrap_or_default(),
                sequence: frame.turn.as_ref().map(|t| t.sequence).unwrap_or_default(),
            },
        },
    );
    adam_context::share(scope)
}

fn throw_if_cancelled(abort: Option<&CancelToken>) -> Result<(), BoxError> {
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(Box::new(adam_harness::HarnessError::turn_cancelled()));
    }
    Ok(())
}

pub fn check_dynamic_evaluation_abort(ctx: &SharedContext) -> Result<(), BoxError> {
    throw_if_cancelled(ctx.lock().get(&CURRENT_ABORT).and_then(Option::as_ref))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;
    #[tokio::test]
    async fn cancellation_before_invocation_and_after_success_preserves_committed_memos() {
        let mut context = ContextContainer::new();
        context.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, None);
        context.set(&adam_context::keys::SESSION_ID_KEY, "cancel-session".into());
        let context = adam_context::share(context);
        let source = ModuleSourceRef::new("test:dynamic", "tools/observed.rs");
        let original = DynamicDefinition::new(Arc::new(|ctx| {
            Box::pin(async move {
                ctx.memo
                    .get_or_init(json!("original"), |_| async { Ok(json!(1)) })
                    .await
            })
        }));
        prepare_dynamic_revision(&context, "revision", None);
        let (_, commit) =
            evaluate_dynamic(&context, &source, "tools:observed", &original, vec![], None)
                .await
                .unwrap()
                .into_parts();
        commit.commit().unwrap();
        let retained = capture_dynamic_evaluation_state(&context.lock()).unwrap();
        let token = CancelToken::new();
        prepare_dynamic_revision(&context, "revision", Some(token.clone()));
        let replacement = DynamicDefinition::new(Arc::new(|_ctx| Box::pin(async { Ok(json!(2)) })));
        let (_, commit) = evaluate_dynamic(
            &context,
            &source,
            "tools:observed",
            &replacement,
            vec![],
            None,
        )
        .await
        .unwrap()
        .into_parts();
        token.cancel();
        assert!(commit.commit().is_err());
        assert_eq!(
            capture_dynamic_evaluation_state(&context.lock()).unwrap(),
            retained
        );
        let never = DynamicDefinition::<()>::new(Arc::new(|_ctx| {
            Box::pin(async { panic!("cancelled resolver invoked") })
        }));
        assert!(
            evaluate_dynamic(&context, &source, "tools:observed", &never, vec![], None)
                .await
                .is_err()
        );
        assert_eq!(
            capture_dynamic_evaluation_state(&context.lock()).unwrap(),
            retained
        );
    }
}
