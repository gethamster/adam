//! Schedule dispatch (`channel/schedule.ts`).

use std::sync::Arc;

#[path = "schedule_collection.rs"]
mod collection;
#[path = "schedule_send_identity.rs"]
mod send_identity;
pub use collection::ScheduleCollectionDispatchInput;

use adam_context::keys::SCHEDULE_ID_KEY;
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::channel::ChannelExport;
use adam_definitions::schedule::{
    ProactiveSendOptions, ProactiveTarget, ScheduleBody, ScheduleDefinition, ScheduleHandlerArgs,
    ScheduleRunFn,
};
use adam_protocol::{RunMode, SessionAuthContext, UserContent};
use parking_lot::Mutex;

use crate::BoxError;
use crate::BoxFuture;
use crate::adapter::ChannelAdapter;
use crate::cross_channel_receive::{
    CrossChannelSendOptions, CrossChannelTargetHandle, CrossChannelToFn,
    create_cross_channel_to_fn, to_cross_channel_targets,
};
use crate::delivery::{Delivery, create_delivery};
use crate::resolved::ResolvedChannelDefinition;
use crate::runtime::{RunInput, RunInputMessage, SharedRuntime};
use crate::schedule_auth::SCHEDULE_APP_AUTH;

/// Durable adapter kind used when a schedule fires without targeting a channel: the markdown
/// form and the synthesized run the dispatcher builds for it. Framework-owned.
pub const SCHEDULE_ADAPTER_KIND: &str = "schedule";

/// The bare schedule adapter.
pub fn schedule_adapter() -> ChannelAdapter {
    ChannelAdapter::bare(SCHEDULE_ADAPTER_KIND)
}

/// Loaded shape of one schedule for the dispatcher: either `run` (authored handler) or
/// `markdown` (fire-and-forget).
#[derive(Clone)]
pub struct ScheduleDispatchInput {
    pub schedule_id: String,
    pub run: Option<ScheduleRunFn>,
    pub markdown: Option<String>,
}

impl ScheduleDispatchInput {
    pub fn from_definition(
        schedule_id: impl Into<String>,
        definition: &ScheduleDefinition,
    ) -> Self {
        match &definition.body {
            ScheduleBody::Markdown(markdown) => Self {
                schedule_id: schedule_id.into(),
                run: None,
                markdown: Some(markdown.clone()),
            },
            ScheduleBody::Run(run) => Self {
                schedule_id: schedule_id.into(),
                run: Some(run.clone()),
                markdown: None,
            },
        }
    }
}

/// Sessions the handler started and the `wait_until` tasks it registered.
///
/// The session list is the live collection the handler's `to(..).send(..)` targets append to
/// (eve's `result.sessions` is the very array the dispatcher's closures push into), so a session
/// a `wait_until` task starts shows up in [`ScheduleDispatchResult::sessions`] once that task has
/// run — which is how eve's `dispatchScheduleTaskFromArtifacts` reports it after awaiting
/// `waitUntilTasks`.
pub struct ScheduleDispatchResult {
    sessions: Arc<Mutex<Vec<Delivery>>>,
    pub wait_until_tasks: Vec<BoxFuture<'static, ()>>,
}

impl ScheduleDispatchResult {
    /// Every session started so far, in start order.
    pub fn sessions(&self) -> Vec<Delivery> {
        self.sessions.lock().clone()
    }
}

/// Dispatches scheduled task execution.
///
/// For handler schedules: builds the [`ScheduleHandlerArgs`] against the request-scoped channel
/// bundle and invokes the author's `run`. For markdown schedules: synthesizes a channel-less run
/// that starts a persistent session with the schedule adapter and the markdown body as the
/// message.
pub struct ScheduleDispatcher {
    runtime: SharedRuntime,
    channels: Arc<Vec<ResolvedChannelDefinition>>,
}

struct DispatcherArgs {
    to: CrossChannelToFn,
    sessions: Arc<Mutex<Vec<Delivery>>>,
    wait_until_tasks: Arc<Mutex<Vec<BoxFuture<'static, ()>>>>,
}

struct CollectingTarget {
    handle: CrossChannelTargetHandle,
    sessions: Arc<Mutex<Vec<Delivery>>>,
    /// Collection sends accept only sessions returned by their scoped create/adopt wrapper.
    created_deliveries: Option<Arc<Mutex<std::collections::BTreeSet<(String, String)>>>>,
}

impl ProactiveTarget for CollectingTarget {
    fn send(
        &self,
        message: UserContent,
        options: ProactiveSendOptions,
    ) -> BoxFuture<'_, Result<Delivery, BoxError>> {
        Box::pin(async move {
            let session = self
                .handle
                .send(
                    message,
                    CrossChannelSendOptions {
                        history: options.history,
                        context: options.context,
                        title: options.title,
                        output_schema: options.output_schema,
                        idempotency_key: options.idempotency_key,
                        auth: options.auth,
                        turn_policy: options.turn_policy,
                        task_delivery_policy: options.task_delivery_policy,
                    },
                )
                .await?;
            if self.created_deliveries.as_ref().is_some_and(|created| {
                !created.lock().contains(&(
                    session.receipt().session_id.clone(),
                    session.receipt().delivery_id.clone(),
                ))
            }) {
                return Err(
                    "Scheduled channel receive returned a session outside its scoped create operation."
                        .into(),
                );
            }
            self.sessions.lock().push(session.clone());
            Ok(session)
        })
    }
}

/// Error raised by [`ScheduleHandlerArgs::to`] when the target channel is unknown; surfaces
/// through the returned target's `send`.
struct FailedTarget(String);

impl ProactiveTarget for FailedTarget {
    fn send(
        &self,
        _message: UserContent,
        _options: ProactiveSendOptions,
    ) -> BoxFuture<'_, Result<Delivery, BoxError>> {
        let message = self.0.clone();
        Box::pin(async move { Err(message.into()) })
    }
}

impl ScheduleHandlerArgs for DispatcherArgs {
    fn to(
        &self,
        channel: &dyn ChannelExport,
        target: serde_json::Value,
    ) -> Box<dyn ProactiveTarget> {
        match (self.to)(channel, target) {
            Ok(handle) => Box::new(CollectingTarget {
                handle,
                sessions: self.sessions.clone(),
                created_deliveries: None,
            }),
            Err(error) => Box::new(FailedTarget(error.to_string())),
        }
    }

    fn wait_until(&self, task: BoxFuture<'static, ()>) {
        // A JS promise starts inside the schedule's context scope and keeps its
        // AsyncLocalStorage store; a Rust future is lazy and is awaited after `trigger` returns,
        // so it carries the dispatch scope (the schedule id that marks the created session's
        // schedule provenance) explicitly.
        let task = match adam_context::container::current_context() {
            Some(scope) => Box::pin(adam_context::container::scoped(scope, task)),
            None => task,
        };
        self.wait_until_tasks.lock().push(task);
    }

    fn app_auth(&self) -> SessionAuthContext {
        SCHEDULE_APP_AUTH.clone()
    }
}

impl ScheduleDispatcher {
    pub fn new(runtime: SharedRuntime, channels: Vec<ResolvedChannelDefinition>) -> Self {
        Self {
            runtime,
            channels: Arc::new(channels),
        }
    }

    pub async fn trigger(
        &self,
        input: ScheduleDispatchInput,
    ) -> Result<ScheduleDispatchResult, BoxError> {
        let mut scope = ContextContainer::new();
        scope.set(&SCHEDULE_ID_KEY, input.schedule_id.clone());
        scoped(share(scope), self.trigger_in_scope(input)).await
    }

    async fn trigger_in_scope(
        &self,
        input: ScheduleDispatchInput,
    ) -> Result<ScheduleDispatchResult, BoxError> {
        if !self.runtime.supports_delivery_publication() {
            return Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into());
        }
        let sessions = Arc::new(Mutex::new(Vec::new()));
        let wait_until_tasks = Arc::new(Mutex::new(Vec::new()));
        let to = create_cross_channel_to_fn(
            self.runtime.clone(),
            to_cross_channel_targets(&self.channels),
        );
        let args = DispatcherArgs {
            to,
            sessions: sessions.clone(),
            wait_until_tasks: wait_until_tasks.clone(),
        };

        if let Some(run) = &input.run {
            run(Box::new(args)).await?;
        } else if let Some(markdown) = &input.markdown {
            let session = self.run_markdown(markdown).await?;
            sessions.lock().push(session);
        } else {
            return Err(format!(
                "Schedule \"{}\" has neither \"run\" nor \"markdown\" — at least one must be set.",
                input.schedule_id
            )
            .into());
        }

        Ok(ScheduleDispatchResult {
            sessions,
            wait_until_tasks: std::mem::take(&mut *wait_until_tasks.lock()),
        })
    }

    async fn run_markdown(&self, markdown: &str) -> Result<Delivery, BoxError> {
        let mut input = RunInput::new(
            schedule_adapter(),
            Some(SCHEDULE_APP_AUTH.clone()),
            RunInputMessage {
                message: Some(UserContent::text(markdown)),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        input.delivery = Some(crate::delivery_metadata::create_channel_delivery_metadata(
            &crate::delivery_metadata::ChannelDeliverySource {
                accepted_deployment_id: None,
                channel_kind: "schedule".into(),
                channel_name: "schedule".into(),
                request_id: None,
                request_trace_context: None,
            },
        ));
        let accepted = self.runtime.create_delivery(input).await?;
        create_delivery(accepted, self.runtime.clone())
    }
}

/// Extracts a `run` function from one loaded schedule value, or fails with the file path so
/// misconfigured modules fail obviously (`expectScheduleRun`).
pub fn expect_schedule_run(
    definition: &ScheduleDefinition,
    logical_path: &str,
    export_name: Option<&str>,
) -> Result<ScheduleRunFn, BoxError> {
    match &definition.body {
        ScheduleBody::Run(run) => Ok(run.clone()),
        ScheduleBody::Markdown(_) => Err(format!(
            "Expected the schedule export \"{}\" from \"{logical_path}\" to export a `run` handler function.",
            export_name.unwrap_or("default")
        )
        .into()),
    }
}

#[cfg(test)]
#[path = "schedule_tests.rs"]
mod schedule_tests;
