//! Fresh creator-bound channel dispatch after runtime-owned occurrence verification.

use std::collections::BTreeSet;
use std::sync::Arc;

use adam_context::keys::{AUTH_KEY, INITIATOR_AUTH_KEY, SCHEDULE_ID_KEY, SCHEDULE_OCCURRENCE_KEY};
use adam_context::share;
use adam_definitions::schedule::{ProactiveSendOptions, ProactiveTarget};
use adam_definitions::schedule_collection::{
    DynamicSchedulesDefinition, DynamicSchedulesRunArgs, DynamicSchedulesToFn, ScheduleHandle,
    ScheduleWaitUntilFn,
};
use adam_definitions::schedule_provider::ScheduleOccurrenceIdentity;
use adam_protocol::{
    GetEventStreamOptions, JsonValue, SessionAuthContext, SessionCapabilities, SessionCommand,
    SessionCommandResult, SessionSendCommandResult,
};
use async_trait::async_trait;
use parking_lot::Mutex;

use super::{CollectingTarget, ScheduleDispatchResult, ScheduleDispatcher};
use crate::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use crate::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
use crate::{BoxError, BoxFuture};

/// Runtime-resolved occurrence work. Service/source and creator verification precede dispatch.
pub struct ScheduleCollectionDispatchInput {
    pub collection_id: String,
    pub definition: Arc<DynamicSchedulesDefinition>,
    pub payload: JsonValue,
    pub occurrence: ScheduleOccurrenceIdentity,
    pub auth: SessionAuthContext,
    pub schedule: Arc<dyn ScheduleHandle>,
}

impl ScheduleDispatcher {
    /// Runs an occurrence with creator auth and fresh-only channel operations, then drains work.
    /// The owning runtime validates delivery, compiled binding and creator before this call.
    pub async fn trigger_collection(
        &self,
        input: ScheduleCollectionDispatchInput,
    ) -> Result<ScheduleDispatchResult, BoxError> {
        let mut scope = adam_context::container::current_context()
            .map(|scope| scope.lock().fork())
            .unwrap_or_default();
        scope.set(&SCHEDULE_ID_KEY, input.collection_id.clone());
        scope.set(&SCHEDULE_OCCURRENCE_KEY, input.occurrence.clone());
        scope.set(&AUTH_KEY, Some(input.auth.clone()));
        scope.set(&INITIATOR_AUTH_KEY, Some(input.auth.clone()));
        let scope = share(scope);
        adam_context::container::scoped(scope.clone(), async {
            let sessions = Arc::new(Mutex::new(Vec::new()));
            let tasks = Arc::new(Mutex::new(Vec::<BoxFuture<'static, ()>>::new()));
            let created = Arc::new(Mutex::new(BTreeSet::new()));
            let runtime: SharedRuntime = Arc::new(FreshScheduleRuntime {
                runtime: self.runtime.clone(),
                creator: input.auth.clone(),
                created: created.clone(),
            });
            let to = create_cross_channel_to_fn(runtime, to_cross_channel_targets(&self.channels));
            let creator = input.auth.clone();
            let collected = sessions.clone();
            let to: DynamicSchedulesToFn = Arc::new(
                move |channel: &dyn adam_definitions::channel::ChannelExport, target: JsonValue| {
                    let handle = to(channel, target)?;
                    Ok(Box::new(CreatorTarget {
                        target: CollectingTarget {
                            handle,
                            sessions: sessions.clone(),
                            created_sessions: Some(created.clone()),
                        },
                        creator: creator.clone(),
                    }) as Box<dyn ProactiveTarget>)
                },
            );
            let wait_until: ScheduleWaitUntilFn = {
                let tasks = tasks.clone();
                let task_scope = scope.clone();
                Arc::new(move |task: BoxFuture<'static, ()>| {
                    tasks.lock().push(Box::pin(adam_context::container::scoped(
                        task_scope.clone(),
                        task,
                    )));
                })
            };
            let outcome = (input.definition.run)(DynamicSchedulesRunArgs {
                payload: input.payload,
                occurrence: input.occurrence,
                auth: input.auth,
                schedule: input.schedule,
                to,
                wait_until,
            })
            .await;
            // Drain tasks even when the callback failed: registered work must settle before
            // returning the handler outcome. Tasks may register another scoped batch.
            loop {
                let batch = std::mem::take(&mut *tasks.lock());
                if batch.is_empty() {
                    break;
                }
                futures::future::join_all(batch).await;
            }
            outcome?;
            Ok(ScheduleDispatchResult {
                sessions: collected,
                wait_until_tasks: Vec::new(),
            })
        })
        .await
    }
}

struct CreatorTarget {
    target: CollectingTarget,
    creator: SessionAuthContext,
}
impl ProactiveTarget for CreatorTarget {
    fn send(
        &self,
        message: adam_protocol::UserContent,
        options: ProactiveSendOptions,
    ) -> BoxFuture<'_, Result<adam_definitions::schedule::ProactiveSessionHandle, BoxError>> {
        self.target.send(
            message,
            ProactiveSendOptions {
                auth: Some(self.creator.clone()),
                ..options
            },
        )
    }
}

/// Only this wrapper can create sessions for collection sends; it never forwards mutations.
struct FreshScheduleRuntime {
    runtime: SharedRuntime,
    creator: SessionAuthContext,
    created: Arc<Mutex<BTreeSet<String>>>,
}
impl FreshScheduleRuntime {
    fn require_created(&self, session_id: &str) -> Result<(), BoxError> {
        if self.created.lock().contains(session_id) {
            Ok(())
        } else {
            Err("Scheduled channel receive cannot read a pre-existing session.".into())
        }
    }
}

#[async_trait]
impl Runtime for FreshScheduleRuntime {
    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        let input = RunInput {
            auth: Some(self.creator.clone()),
            initiator_auth: Some(Some(self.creator.clone())),
            audience_auth: Some(Some(self.creator.clone())),
            capabilities: Some(SessionCapabilities {
                request_input: Some(false),
            }),
            continuation_token: None,
            continuation_conflict_command: None,
            external_invocation: None,
            ..input
        };
        let handle = self.runtime.create_session(input).await?;
        self.created.lock().insert(handle.session_id.clone());
        Ok(handle)
    }

    async fn dispatch_continuation(
        &self,
        _token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        match command {
            SessionCommand::Send(send)
                if send.payload.message.is_some()
                    && send
                        .payload
                        .input_responses
                        .as_ref()
                        .is_none_or(Vec::is_empty) =>
            {
                Ok(SessionCommandResult::Send(
                    SessionSendCommandResult::SessionNotActive { retryable: None },
                ))
            }
            _ => Err("Scheduled channel receive can only start a fresh message session.".into()),
        }
    }
    async fn dispatch_session(
        &self,
        _id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("Scheduled channel receive cannot mutate a pinned session.".into())
    }
    async fn resolve_continuation(
        &self,
        _token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(None)
    }
    async fn get_event_stream(
        &self,
        id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.require_created(id)?;
        self.runtime.get_event_stream(id, options).await
    }
    async fn get_stream_tail_index(&self, id: &str) -> Result<i64, BoxError> {
        self.require_created(id)?;
        self.runtime.get_stream_tail_index(id).await
    }
    async fn get_event_snapshot(
        &self,
        id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.require_created(id)?;
        self.runtime.get_event_snapshot(id, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::ChannelAdapter;
    use crate::runtime::RunInputMessage;
    use crate::testing::RecordingRuntime;
    use adam_protocol::{CancelCommand, DeliverPayload, RunMode, SendCommand, UserContent};

    fn creator() -> SessionAuthContext {
        serde_json::from_value(serde_json::json!({"authenticator":"fixture","principalType":"user","principalId":"alice","attributes":{"current":"yes"}})).unwrap()
    }
    fn fresh(runtime: Arc<RecordingRuntime>) -> FreshScheduleRuntime {
        FreshScheduleRuntime {
            runtime,
            creator: creator(),
            created: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    #[tokio::test]
    async fn create_forces_creator_and_discards_existing_owner_routing() {
        let underlying = Arc::new(RecordingRuntime::default());
        let runtime = fresh(underlying.clone());
        let mut input = RunInput::new(
            ChannelAdapter::bare("fixture"),
            None,
            RunInputMessage {
                message: Some(UserContent::text("work")),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        input.capabilities = Some(SessionCapabilities {
            request_input: Some(true),
        });
        input.continuation_token = Some("old:conversation".into());
        input.continuation_conflict_command = Some(SendCommand::default());
        input.external_invocation = Some(crate::runtime::ExternalInvocation {
            continuation_token: "old:invocation".into(),
            owner_key: "old-owner".into(),
            request_fingerprint: Some("old-request".into()),
        });
        input.initiator_auth = Some(None);
        input.audience_auth = Some(None);
        let handle = runtime.create_session(input).await.unwrap();
        let inputs = underlying.created.lock();
        assert_eq!(inputs.len(), 1);
        let input = &inputs[0];
        assert_eq!(input.auth, Some(creator()));
        assert_eq!(input.initiator_auth, Some(Some(creator())));
        assert_eq!(input.audience_auth, Some(Some(creator())));
        assert_eq!(input.capabilities.unwrap().request_input, Some(false));
        assert!(input.continuation_token.is_none());
        assert!(input.continuation_conflict_command.is_none());
        assert!(input.external_invocation.is_none());
        assert!(runtime.require_created(&handle.session_id).is_ok());
        assert!(runtime.require_created("old-session").is_err());
    }

    #[tokio::test]
    async fn continuation_fallback_never_forwards_controls_answers_or_pinned_mutations() {
        let underlying = Arc::new(RecordingRuntime::default());
        let runtime = fresh(underlying.clone());
        assert!(runtime.resolve_continuation("old").await.unwrap().is_none());
        let result = runtime
            .dispatch_continuation(
                "old",
                SessionCommand::Send(SendCommand {
                    payload: DeliverPayload {
                        message: Some(UserContent::text("new")),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert!(matches!(
            result,
            SessionCommandResult::Send(SessionSendCommandResult::SessionNotActive { .. })
        ));
        for command in [
            SessionCommand::Cancel(CancelCommand::default()),
            SessionCommand::Clear,
            SessionCommand::Compact,
            SessionCommand::Reset(Default::default()),
            SessionCommand::Send(SendCommand::default()),
        ] {
            assert!(
                runtime
                    .dispatch_continuation("old", command.clone())
                    .await
                    .is_err()
            );
            assert!(
                runtime
                    .dispatch_session("old-session", command)
                    .await
                    .is_err()
            );
        }
        assert!(underlying.commands.lock().is_empty());
        assert!(underlying.session_commands.lock().is_empty());
        assert!(underlying.resolved.lock().is_empty());
        assert!(underlying.created.lock().is_empty());
    }
}
