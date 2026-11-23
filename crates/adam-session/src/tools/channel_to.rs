//! Native authored channel sends; only the owning turn/step supplies the engine and source.
use crate::tools::workflow::types::WorkflowToolChannelContext;
use adam_context::{ContextContainer, ContextReaderExt, scoped, serialize_context, share};
use adam_definitions::channel::{
    CrossChannelSendOptions, ToolChannelContext, ToolChannelInfo, ToolChannelSendResult,
    ToolChannelTarget,
};
use adam_definitions::context::CancelToken;
use adam_definitions::{BoxError, BoxFuture};
use adam_runtime::artifacts_source::{
    resolve_durable_compiled_artifacts_source, serialize_durable_compiled_artifacts_source,
};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use std::sync::Arc;

pub(crate) fn capture(
    ctx: &ContextContainer,
    session_id: &str,
    turn_id: &str,
    call_id: &str,
) -> crate::error::SessionResult<WorkflowToolChannelContext> {
    if session_id.is_empty() || turn_id.is_empty() {
        return Err(crate::error::SessionError::message(
            "Tool channel capture requires its original native owner.",
        ));
    }
    if ctx
        .get(&adam_context::keys::SESSION_ID_KEY)
        .is_some_and(|id| id != session_id)
    {
        return Err(crate::error::SessionError::message(
            "Tool channel capture belongs to another session.",
        ));
    }
    let bundle = ctx.get(&BUNDLE_KEY).ok_or_else(|| {
        crate::error::SessionError::message("Native tool channel source is unavailable.")
    })?;
    let serialized = serialize_context(ctx)?;
    let projection = ctx.get(&adam_context::keys::CHANNEL_INSTRUMENTATION_KEY);
    Ok(WorkflowToolChannelContext {
        capabilities: Some(
            ctx.get(&adam_context::keys::CAPABILITIES_KEY)
                .copied()
                .unwrap_or_default(),
        ),
        session_id: session_id.into(),
        turn_id: turn_id.into(),
        call_id: call_id.into(),
        delegated: crate::session::turn::has_delegated_caller_context(&serialized),
        channel: ToolChannelInfo {
            kind: adam_protocol::InstrumentationChannelKind::normalize(
                projection.map(|p| p.kind.as_str()),
            )
            .as_str()
            .into(),
            continuation_token: ctx
                .get(&adam_context::keys::CONTINUATION_TOKEN_KEY)
                .cloned(),
            metadata: projection.map(|p| p.metadata.clone()).unwrap_or_default(),
        },
        source: serialize_durable_compiled_artifacts_source(&bundle.compiled_artifacts_source),
        node_id: bundle.node_id.clone(),
    })
}

pub(crate) fn native_context(
    engine: Arc<adam_workflow::Engine>,
    bundle: adam_runtime::runtime_context_keys::CompiledBundle,
    captured: WorkflowToolChannelContext,
    abort: CancelToken,
) -> Result<ToolChannelContext, BoxError> {
    if captured.node_id != bundle.node_id
        || captured.source
            != serialize_durable_compiled_artifacts_source(&bundle.compiled_artifacts_source)
    {
        return Err("Tool channel source does not match its original native producer.".into());
    }
    let runtime: adam_channel::runtime::SharedRuntime =
        crate::workflow_runtime::SessionRuntime::new(
            engine,
            crate::workflow_runtime::SessionRuntimeConfig {
                compiled_artifacts_source: bundle.compiled_artifacts_source.clone(),
                ..Default::default()
            },
        );
    let to = adam_channel::cross_channel_receive::create_cross_channel_to_fn(
        runtime,
        adam_channel::cross_channel_receive::to_cross_channel_targets(&bundle.graph.root.channels),
    );
    let channel = captured.channel;
    Ok(ToolChannelContext {
        channel,
        to: Arc::new(move |definition, target| {
            if captured.delegated {
                return Err("ctx.to() is unavailable in a delegated session (subagent, root copy or remote call). Return the result to the root caller.".into());
            }
            if abort.is_cancelled() {
                return Err("The originating tool work was cancelled.".into());
            }
            Ok(Box::new(NativeTarget {
                selected: to(definition, target)?,
                abort: abort.clone(),
            }) as Box<dyn ToolChannelTarget>)
        }),
    })
}

pub(crate) async fn restore(
    engine: Arc<adam_workflow::Engine>,
    captured: WorkflowToolChannelContext,
    abort: CancelToken,
) -> Result<ToolChannelContext, BoxError> {
    // Resolve the original durable selector in the admitted delivery scope, before clearing it.
    let source = resolve_durable_compiled_artifacts_source(&captured.source)?;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &source,
        captured.node_id.as_deref(),
    )
    .await?;
    native_context(engine, bundle, captured, abort)
}

struct NativeTarget {
    selected: adam_channel::cross_channel_receive::CrossChannelTargetHandle,
    abort: CancelToken,
}
impl ToolChannelTarget for NativeTarget {
    fn send(
        &self,
        message: adam_protocol::UserContent,
        options: CrossChannelSendOptions,
    ) -> BoxFuture<'_, Result<ToolChannelSendResult, BoxError>> {
        Box::pin(async move {
            if self.abort.is_cancelled() {
                return Err("The originating tool work was cancelled.".into());
            }
            scoped(share(ContextContainer::new()), async {
                let session = self.selected.send(message, options).await?;
                Ok(ToolChannelSendResult {
                    session_id: session.id,
                })
            })
            .await
        })
    }
}
