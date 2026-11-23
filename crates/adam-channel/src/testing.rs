//! Route and `receive` test harness shared by the channel crates' eve test ports (feature
//! `testing`; enabled only from `[dev-dependencies]`).
//!
//! eve's channel tests hand a route handler `mockChannelContext(send)`, a `from()` whose bound
//! `send` is a `vi.fn()`. adam's `ChannelSource` only comes from `create_channel_operations`
//! over a real [`Runtime`], so [`RecordingRuntime`] stands in for the session runtime: it records
//! every continuation command (the eve `send` / `cancel` mock calls) and every `create_session`,
//! and answers as if a session owns the address unless [`RecordingRuntime::unowned`] is set.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_protocol::{
    CancelTurnResult, GetEventStreamOptions, ResetSessionResult, SessionCommand,
    SessionCommandResult, SessionMaintenanceResult, SessionSendCommandResult, StreamEvent,
};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::channel_address::ChannelAddressInput;
use crate::channel_operations::{ChannelReceiveContext, create_channel_operations};
use crate::compiled_channel::{Channel, ReceiveInput};
use crate::cross_channel_receive::create_cross_channel_to_fn;
use crate::http::{ChannelRequest, ChannelResponse};
use crate::route_context::TypeMap;
use crate::routes::{RouteDefinition, RouteHandlerArgs, WaitUntilFn};
use crate::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use crate::session::{SessionHandleMetadata, create_attach_session_fn};

/// Overrides a recorded send with an owning native admission outcome.
pub type SendOutcome = fn() -> Result<SessionSendCommandResult, BoxError>;

/// A [`Runtime`] that records what a channel dispatches.
#[derive(Default)]
pub struct RecordingRuntime {
    /// Explicit unsupported profile for pre-effect rejection tests.
    pub unsupported_delivery: bool,
    /// `(continuation token, serialized SendCommand)` for every continuation send.
    pub sends: Mutex<Vec<(String, JsonValue)>>,
    /// Continuation tokens of every cancel command.
    pub cancels: Mutex<Vec<String>>,
    /// `(continuation token, serialized command)` for every continuation command of any kind.
    pub commands: Mutex<Vec<(String, JsonValue)>>,
    /// `(session id, serialized command)` for every fixed-session command.
    pub session_commands: Mutex<Vec<(String, JsonValue)>>,
    /// Addresses passed to `resolve_continuation`.
    pub resolved: Mutex<Vec<String>>,
    /// Session id every continuation resolves to (overrides `session_events`' default id).
    pub resolve_to: Option<String>,
    /// Every `create_session` input (a send to an unowned address starts a run).
    pub created: Mutex<Vec<RunInput>>,
    /// When set, no session owns any address, so sends fall through to `create_session`.
    pub unowned: bool,
    /// A native admission result or failure, after the command has been recorded.
    pub send_outcome: Option<SendOutcome>,
    /// When set, every continuation resolves to a live session whose durable stream holds these
    /// events (eve's `resolveSession` stub returning a session with `getEventStream`).
    pub session_events: Option<Vec<StreamEvent>>,
}

impl RecordingRuntime {
    /// A runtime where no session owns any address yet.
    pub fn unowned() -> Self {
        Self {
            unowned: true,
            ..Self::default()
        }
    }

    /// The recorded continuation sends.
    pub fn sends(&self) -> Vec<(String, JsonValue)> {
        self.sends.lock().clone()
    }

    /// The recorded cancel tokens.
    pub fn cancels(&self) -> Vec<String> {
        self.cancels.lock().clone()
    }
}

#[async_trait]
impl Runtime for RecordingRuntime {
    fn supports_delivery_publication(&self) -> bool {
        !self.unsupported_delivery
    }

    async fn create_delivery(
        &self,
        input: RunInput,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        self.created.lock().push(input);
        Ok(mock_delivery("session-1"))
    }

    async fn dispatch_delivery_session(
        &self,
        session_id: &str,
        command: crate::delivery::DeliveryCommand,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        if !self.supports_delivery_publication() {
            return Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into());
        }
        let crate::delivery::DeliveryCommand::Send(send) = command else {
            return Err("unexpected mock command".into());
        };
        self.session_commands.lock().push((
            session_id.into(),
            serde_json::to_value(SessionCommand::Send(send.clone()))?,
        ));
        self.sends
            .lock()
            .push((session_id.into(), serde_json::to_value(send)?));
        if let Some(outcome) = self.send_outcome {
            outcome()?;
        }
        Ok(mock_delivery(session_id))
    }

    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.created.lock().push(input);
        Ok(RunHandle {
            session_id: "session-1".to_string(),
            events: futures::stream::empty().boxed(),
        })
    }

    async fn dispatch_continuation(
        &self,
        continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.commands.lock().push((
            continuation_token.to_string(),
            serde_json::to_value(&command)?,
        ));
        match command {
            SessionCommand::Send(send) => {
                self.sends
                    .lock()
                    .push((continuation_token.to_string(), serde_json::to_value(send)?));
                if let Some(outcome) = self.send_outcome {
                    return outcome().map(SessionCommandResult::Send);
                }
                if self.unowned {
                    return Ok(SessionCommandResult::Send(
                        SessionSendCommandResult::SessionNotActive { retryable: None },
                    ));
                }
                Ok(SessionCommandResult::Send(
                    SessionSendCommandResult::Accepted {
                        receipt: None,
                        session_id: "session-1".to_string(),
                        delivery_id: None,
                    },
                ))
            }
            SessionCommand::Cancel(_) => {
                self.cancels.lock().push(continuation_token.to_string());
                Ok(SessionCommandResult::Cancel(CancelTurnResult::Accepted {
                    session_id: "session-1".to_string(),
                }))
            }
            other => Ok(maintenance_result(&other, "session-1")),
        }
    }

    async fn dispatch_session(
        &self,
        session_id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.session_commands
            .lock()
            .push((session_id.to_string(), serde_json::to_value(&command)?));
        Ok(maintenance_result(&command, session_id))
    }

    async fn resolve_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        self.resolved.lock().push(continuation_token.to_string());
        if let Some(session_id) = &self.resolve_to {
            return Ok(Some(ResolvedContinuation {
                session_id: session_id.clone(),
            }));
        }
        Ok(self.session_events.as_ref().map(|_| ResolvedContinuation {
            session_id: "session-1".to_string(),
        }))
    }

    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        let events = self.session_events.clone().unwrap_or_default();
        Ok(futures::stream::iter(events.into_iter().map(Ok::<_, BoxError>)).boxed())
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Ok(self
            .session_events
            .as_ref()
            .map_or(-1, |events| events.len() as i64 - 1))
    }

    async fn get_event_snapshot(
        &self,
        _session_id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        let events = self.session_events.clone().unwrap_or_default();
        let start = options.start_index.unwrap_or(0);
        let start = if start < 0 {
            events.len().saturating_sub(start.unsigned_abs() as usize)
        } else {
            start as usize
        };
        Ok(futures::stream::iter(events.into_iter().skip(start).map(Ok::<_, BoxError>)).boxed())
    }
}

/// An accepted answer for `command` against `session_id`.
fn maintenance_result(command: &SessionCommand, session_id: &str) -> SessionCommandResult {
    let session_id = session_id.to_string();
    match command {
        SessionCommand::Send(_) => SessionCommandResult::Send(SessionSendCommandResult::Accepted {
            session_id,
            delivery_id: None,
            receipt: None,
        }),
        SessionCommand::Cancel(_) => {
            SessionCommandResult::Cancel(CancelTurnResult::Accepted { session_id })
        }
        SessionCommand::Compact => {
            SessionCommandResult::Compact(SessionMaintenanceResult::Accepted { session_id })
        }
        SessionCommand::Clear => {
            SessionCommandResult::Clear(SessionMaintenanceResult::Accepted { session_id })
        }
        SessionCommand::Reset(_) => SessionCommandResult::Reset(ResetSessionResult::Reset {
            previous_session_id: session_id,
        }),
    }
}

/// Collects `wait_until` tasks so a test can drain them after the route returns (eve's
/// `waitUntil` mock plus the `Promise.allSettled` drain loop).
#[derive(Clone, Default)]
pub struct WaitUntilCollector(Arc<Mutex<Vec<BoxFuture<'static, ()>>>>);

impl WaitUntilCollector {
    /// The `wait_until` function handed to the route.
    pub fn wait_until_fn(&self) -> WaitUntilFn {
        let pending = self.0.clone();
        Arc::new(move |task| pending.lock().push(task))
    }

    /// Awaits every collected task, including tasks those tasks schedule.
    pub async fn drain(&self) {
        loop {
            let tasks: Vec<_> = std::mem::take(&mut *self.0.lock());
            if tasks.is_empty() {
                return;
            }
            for task in tasks {
                task.await;
            }
        }
    }
}

/// Continuation operations for `channel`, backed by `runtime`.
pub fn receive_context(
    channel: &Channel,
    channel_name: &str,
    runtime: Arc<RecordingRuntime>,
) -> ChannelReceiveContext {
    create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: channel.adapter.clone(),
        channel_name: channel_name.to_string(),
        metadata: None,
        runtime,
        turn_policy: channel.turn_policy,
    })
}

/// Route-handler arguments for `channel`, backed by `runtime`, collecting `wait_until` work.
pub fn route_args(
    channel: &Channel,
    channel_name: &str,
    runtime: Arc<RecordingRuntime>,
    collector: &WaitUntilCollector,
) -> RouteHandlerArgs {
    let operations = receive_context(channel, channel_name, runtime.clone());
    RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session,
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        to: create_cross_channel_to_fn(runtime, Vec::new()),
        params: BTreeMap::new(),
        wait_until: collector.wait_until_fn(),
        request_ip: None,
        extensions: TypeMap::default(),
    }
}

/// Runs the HTTP route matching `request`'s method and path, then drains its `wait_until` work.
pub async fn fire_route(
    channel: &Channel,
    channel_name: &str,
    request: ChannelRequest,
    runtime: Arc<RecordingRuntime>,
) -> Result<ChannelResponse, BoxError> {
    let path = request.url.path().to_string();
    let method = request.method.as_str().to_string();
    let route = channel
        .routes
        .iter()
        .find_map(|route| match route {
            RouteDefinition::Http(http)
                if route.method().as_str() == method && http.path == path =>
            {
                Some(http)
            }
            _ => None,
        })
        .ok_or_else(|| format!("Expected {method} {path}."))?;
    let collector = WaitUntilCollector::default();
    let args = route_args(channel, channel_name, runtime, &collector);
    let response = (route.handler)(request, args).await?;
    collector.drain().await;
    Ok(response)
}

/// Calls `channel.receive` with `input`, backed by `runtime`.
pub async fn fire_receive(
    channel: &Channel,
    channel_name: &str,
    input: ReceiveInput,
    runtime: Arc<RecordingRuntime>,
) -> Result<crate::delivery::Delivery, BoxError> {
    let receive = channel
        .receive
        .clone()
        .ok_or("Expected the channel to define receive.")?;
    receive(input, receive_context(channel, channel_name, runtime)).await
}

/// An invocation run store with no runs: every lookup reads as not found (eve's `runsGet` mock
/// before a test resolves it).
#[derive(Clone, Copy, Debug, Default)]
pub struct EmptyInvocationRuns;

#[async_trait]
impl crate::invocation::InvocationRuns for EmptyInvocationRuns {
    async fn get(
        &self,
        run_id: &str,
    ) -> Result<crate::invocation::InvocationRun, crate::invocation::InvocationRunError> {
        Err(crate::invocation::InvocationRunError::NotFound(
            run_id.to_string(),
        ))
    }

    async fn readable(
        &self,
        _run_id: &str,
        _start_index: i64,
    ) -> Result<crate::invocation::InvocationReadable, BoxError> {
        Ok(crate::invocation::InvocationReadable {
            tail_index: -1,
            chunks: futures::stream::empty().boxed(),
        })
    }

    async fn return_value(&self, run_id: &str) -> Result<JsonValue, BoxError> {
        Err(format!("Workflow run \"{run_id}\" not found").into())
    }

    async fn cancel(&self, run_id: &str) -> Result<(), crate::invocation::InvocationRunError> {
        Err(crate::invocation::InvocationRunError::NotFound(
            run_id.to_string(),
        ))
    }
}

/// Explicit fixture identity for forwarding tests; no durable runtime admission is implied.
pub fn mock_delivery(session_id: &str) -> crate::delivery::AcceptedCommand {
    crate::delivery::AcceptedCommand {
        receipt: adam_protocol::DeliveryReceipt {
            session_id: session_id.into(),
            delivery_id: "fixture-delivery".into(),
        },
        acknowledgement: None,
    }
}
