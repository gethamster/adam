//! Immutable committed frame and read capabilities for ordinary dynamic evaluation.

use crate::callback_context::{CallbackContext, build_callback_context_from};
use crate::effective_model::get_effective_model_selection;
use crate::error::ContextResult;
use crate::key::{ContextReader, ContextReaderExt};
use crate::keys::{
    AUTH_KEY, CHANNEL_INSTRUMENTATION_KEY, CONTINUATION_TOKEN_KEY, CONVERSATION_CONTEXT_KEY,
    INITIATOR_AUTH_KEY, PARENT_SESSION_KEY, SESSION_ID_KEY,
};
use adam_definitions::context::SessionContext;
use adam_definitions::dynamic::{
    DynamicContextAccess, DynamicFrame, DynamicMemo, DynamicMemoAccess, DynamicResolveContext,
    DynamicTurnFrame, MemoProducer, ResolveChannelInfo, ResolveModelRef, ResolveSessionInfo,
};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{ModelMessage, SessionAuth, StreamEvent, StreamEventBody};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Default, Serialize, Deserialize)]
struct CommittedFrame {
    at: String,
    position: u64,
    turn: Option<DynamicTurnFrame>,
    #[serde(default)]
    opening: bool,
}
crate::context_key!(static DYNAMIC_COMMITTED_FRAME: CommittedFrame = "eve.internal.dynamicCommittedFrame");

/// Observes only an actually appended event; suppressed/forwarded observations are excluded.
pub fn record_dynamic_commit(
    ctx: &mut crate::ContextContainer,
    event: &StreamEvent,
    position: u64,
) {
    let mut committed = ctx
        .get(&DYNAMIC_COMMITTED_FRAME)
        .cloned()
        .unwrap_or_default();
    committed.at = event.at().unwrap_or_default().to_string();
    committed.position = position;
    match &event.body {
        StreamEventBody::TurnStarted(turn) => {
            committed.opening = true;
            committed.turn = Some(DynamicTurnFrame {
                id: turn.turn_id.clone(),
                sequence: turn.sequence,
                status: "running".into(),
                input: Vec::new(),
            })
        }
        StreamEventBody::MessageReceived(message) => {
            if let Some(turn) = committed.turn.as_mut()
                && turn.id == message.turn_id
                && committed.opening
            {
                turn.input.extend(message.parts.clone().unwrap_or_else(|| {
                    vec![adam_protocol::MessageReceivedPart::Text {
                        text: message.message.clone(),
                    }]
                }));
            }
        }
        StreamEventBody::TurnCancelled(_)
        | StreamEventBody::TurnCompleted(_)
        | StreamEventBody::TurnFailed(_) => {
            if let Some(turn) = committed.turn.as_mut() {
                turn.status = "settled".into();
            }
        }
        StreamEventBody::SessionWaiting(_) => {
            if let Some(turn) = committed.turn.as_mut() {
                turn.status = "paused".into();
            }
        }
        StreamEventBody::StepStarted(_) => {
            committed.opening = false;
            if let Some(turn) = committed.turn.as_mut() {
                turn.status = "running".into();
            }
        }
        _ => {}
    }
    ctx.set(&DYNAMIC_COMMITTED_FRAME, committed);
}

pub fn build_dynamic_frame(
    ctx: &(impl ContextReader + ?Sized),
    channel_kind: Option<String>,
) -> ContextResult<DynamicFrame> {
    let committed = ctx
        .get(&DYNAMIC_COMMITTED_FRAME)
        .cloned()
        .unwrap_or_default();
    let effective_model = get_effective_model_selection(ctx)?;
    Ok(DynamicFrame {
        model: effective_model.map(|selection| ResolveModelRef {
            id: selection.reference.id().to_string(),
        }),
        session: ResolveSessionInfo {
            id: ctx.get(&SESSION_ID_KEY).cloned().unwrap_or_default(),
            auth: SessionAuth {
                current: ctx.get(&AUTH_KEY).cloned().flatten(),
                initiator: ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
            },
            parent: ctx.get(&PARENT_SESSION_KEY).cloned(),
        },
        channel: ResolveChannelInfo {
            kind: channel_kind,
            continuation_token: ctx.get(&CONTINUATION_TOKEN_KEY).cloned(),
            metadata: ctx
                .get(&CHANNEL_INSTRUMENTATION_KEY)
                .map(|p| p.metadata.clone()),
        },
        conversation: ctx.get(&CONVERSATION_CONTEXT_KEY).cloned(),
        turn: committed.turn,
        now: committed.at,
        position: committed.position,
    })
}

struct ReadAccess {
    messages: Vec<ModelMessage>,
    callback: Option<CallbackContext>,
}
impl DynamicContextAccess for ReadAccess {
    fn messages(&self) -> BoxFuture<'_, Result<Vec<ModelMessage>, BoxError>> {
        Box::pin(async { Ok(self.messages.clone()) })
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async {
            self.callback
                .as_ref()
                .ok_or("Dynamic sandbox is unavailable in this scope.")?
                .get_sandbox()
                .await
        })
    }
}
struct UnmanagedMemo;
impl DynamicMemoAccess for UnmanagedMemo {
    fn get_or_init(
        &self,
        _key: adam_protocol::JsonValue,
        _producer: MemoProducer,
    ) -> BoxFuture<'_, Result<adam_protocol::JsonValue, BoxError>> {
        Box::pin(async {
            Err("Dynamic memo is unavailable outside its managed evaluation.".into())
        })
    }
}
struct RestoreAccess;
impl DynamicContextAccess for RestoreAccess {
    fn messages(&self) -> BoxFuture<'_, Result<Vec<ModelMessage>, BoxError>> {
        Box::pin(async {
            Err("Opening child reconstruction cannot read parent messages. Retain the observation in a memo.".into())
        })
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async {
            Err("Opening child reconstruction cannot access the parent sandbox. Retain the observation in a memo.".into())
        })
    }
}

pub fn build_resolve_context(
    ctx: &(impl ContextReader + ?Sized),
    messages: Vec<ModelMessage>,
    channel_kind: Option<String>,
) -> ContextResult<DynamicResolveContext> {
    Ok(DynamicResolveContext::new(
        build_dynamic_frame(ctx, channel_kind)?,
        DynamicMemo::new(Arc::new(UnmanagedMemo)),
        Arc::new(ReadAccess {
            messages,
            callback: build_callback_context_from(ctx).ok(),
        }),
        None,
    ))
}

pub fn restoring_resolve_context(
    frame: DynamicFrame,
    memo: DynamicMemo,
    abort: Option<adam_definitions::CancelToken>,
) -> DynamicResolveContext {
    DynamicResolveContext::new(frame, memo, Arc::new(RestoreAccess), abort)
}
