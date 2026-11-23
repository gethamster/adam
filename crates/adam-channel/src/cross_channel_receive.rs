//! `ctx.to(channel, target)` (`channel/cross-channel-receive.ts`).

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::channel::ChannelExport;
use adam_protocol::{JsonValue, TaskDeliveryPolicy, TurnPolicy, UserContent};

use crate::BoxError;
use crate::adapter::ChannelAdapter;
use crate::channel_address::ChannelAddressInput;
use crate::channel_operations::create_channel_operations;
use crate::compiled_channel::{Channel, ReceiveFn, ReceiveInput, as_compiled_channel};
use crate::delivery::Delivery;
use crate::resolved::ResolvedChannelDefinition;
use crate::runtime::SharedRuntime;

pub use adam_definitions::channel::CrossChannelSendOptions;

/// Channel record consumed by the receiver; keeps the `definition` reference so callers can
/// identify a target by value.
#[derive(Clone)]
pub struct CrossChannelTarget {
    pub name: String,
    pub definition: Channel,
    pub receive: Option<ReceiveFn>,
    pub adapter: Option<ChannelAdapter>,
    pub turn_policy: Option<TurnPolicy>,
}

/// Message delivery bound to one channel-specific proactive target.
#[derive(Clone)]
pub struct CrossChannelTargetHandle {
    runtime: SharedRuntime,
    target: CrossChannelTarget,
    receive_target: JsonValue,
}

impl CrossChannelTargetHandle {
    pub(crate) fn send_identity_target(&self) -> (&str, &JsonValue) {
        (&self.target.name, &self.receive_target)
    }

    pub async fn send(
        &self,
        message: impl Into<UserContent>,
        options: CrossChannelSendOptions,
    ) -> Result<Delivery, BoxError> {
        adam_protocol::session::validate_delivery_idempotency_key(
            options.idempotency_key.as_deref(),
        )?;
        let name = self.target.name.clone();
        invoke_channel_receive(InvokeChannelReceiveInput {
            runtime: self.runtime.clone(),
            target: self.target.clone(),
            input: ReceiveInput {
                history: options.history,
                        context: options.context,
                title: options.title,
                output_schema: options.output_schema,
                idempotency_key: options.idempotency_key,
                message: message.into(),
                target: self.receive_target.clone(),
                auth: options.auth,
            },
            turn_policy: options.turn_policy,
            task_delivery_policy: options.task_delivery_policy,
            describe_missing_receive: Box::new({
                let name = name.clone();
                move || {
                    format!(
                        "ctx.to(): channel \"{name}\" does not implement receive(). Declare a receive hook on the channel to accept cross-channel sessions."
                    )
                }
            }),
            describe_missing_adapter: Box::new(move || {
                format!("ctx.to(): channel \"{name}\" has no adapter — cannot build ctx.from().")
            }),
        })
        .await
    }
}

/// Selects another authored channel and one of its proactive targets.
pub type CrossChannelToFn = Arc<
    dyn Fn(&dyn ChannelExport, JsonValue) -> Result<CrossChannelTargetHandle, BoxError>
        + Send
        + Sync,
>;

/// Projects an agent's resolved channels into the receiver-input shape. Framework-internal
/// fetch-only channels carry no `definition` and are filtered out.
pub fn to_cross_channel_targets(channels: &[ResolvedChannelDefinition]) -> Vec<CrossChannelTarget> {
    channels
        .iter()
        .filter_map(|channel| {
            channel
                .definition
                .as_ref()
                .map(|definition| CrossChannelTarget {
                    name: channel.name.clone(),
                    definition: definition.clone(),
                    receive: channel.receive.clone(),
                    adapter: channel.adapter.clone(),
                    turn_policy: channel.turn_policy,
                })
        })
        .collect()
}

/// Builds the `ctx.to(channel, target)` closure used by route and schedule handlers.
pub fn create_cross_channel_to_fn(
    runtime: SharedRuntime,
    channels: Vec<CrossChannelTarget>,
) -> CrossChannelToFn {
    let channels = Arc::new(channels);
    Arc::new(move |channel, target| {
        let target_channel = resolve_target_by_reference(channel, &channels)?;
        Ok(CrossChannelTargetHandle {
            runtime: runtime.clone(),
            target: target_channel,
            receive_target: target,
        })
    })
}

pub struct InvokeChannelReceiveInput {
    pub runtime: SharedRuntime,
    pub target: CrossChannelTarget,
    pub input: ReceiveInput,
    pub turn_policy: Option<TurnPolicy>,
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
    pub describe_missing_receive: Box<dyn Fn() -> String + Send>,
    pub describe_missing_adapter: Box<dyn Fn() -> String + Send>,
}

/// Shared authored `receive(input, ctx)` invocation used by route and schedule delivery.
pub async fn invoke_channel_receive(args: InvokeChannelReceiveInput) -> Result<Delivery, BoxError> {
    adam_protocol::validate_session_history(args.input.history.as_deref().unwrap_or_default())?;
    let Some(receive) = args.target.receive.clone() else {
        return Err((args.describe_missing_receive)().into());
    };
    let Some(adapter) = args.target.adapter.clone() else {
        return Err((args.describe_missing_adapter)().into());
    };
    if !args.runtime.supports_delivery_publication() {
        return Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into());
    }
    let operations = create_channel_operations(ChannelAddressInput {
        adapter,
        channel_name: args.target.name.clone(),
        metadata: Some(crate::delivery_metadata::ChannelDeliverySource {
            accepted_deployment_id: None,
            channel_kind: format!("channel:{}", args.target.name),
            channel_name: args.target.name.clone(),
            request_id: None,
            request_trace_context: None,
        }),
        runtime: args.runtime.clone(),
        turn_policy: args.turn_policy.or(args.target.turn_policy),
        task_delivery_policy: args.task_delivery_policy,
    });
    receive(args.input, operations).await
}

fn resolve_target_by_reference(
    reference: &dyn ChannelExport,
    channels: &[CrossChannelTarget],
) -> Result<CrossChannelTarget, BoxError> {
    let reference_ptr = reference.as_any() as *const dyn std::any::Any as *const ();
    for channel in channels {
        let definition_ptr = Arc::as_ptr(&channel.definition) as *const ();
        if std::ptr::eq(definition_ptr, reference_ptr) {
            return Ok(channel.clone());
        }
    }
    if let Some(matched) = resolve_target_by_route_fingerprint(reference, channels)? {
        return Ok(matched);
    }
    Err("ctx.to(): the channel passed as the first argument is not registered in this agent's channels/. Import the channel module's default export from agent/channels/<name>.rs and pass that value.".into())
}

fn resolve_target_by_route_fingerprint(
    reference: &dyn ChannelExport,
    channels: &[CrossChannelTarget],
) -> Result<Option<CrossChannelTarget>, BoxError> {
    let Some(compiled) = as_compiled_channel(reference) else {
        return Ok(None);
    };
    let Some(fingerprint) = compiled.route_signature() else {
        return Ok(None);
    };
    let mut matches: BTreeMap<String, CrossChannelTarget> = BTreeMap::new();
    for channel in channels {
        if channel.definition.route_signature().as_deref() != Some(fingerprint.as_str()) {
            continue;
        }
        matches.insert(channel.name.clone(), channel.clone());
    }
    match matches.len() {
        1 => Ok(matches.into_values().next()),
        0 => Ok(None),
        _ => Err("ctx.to(): the channel passed as the first argument matches multiple registered channels by route shape. Import a channel with a unique route set from agent/channels/<name>.rs before passing it to ctx.to().".into()),
    }
}

#[cfg(test)]
#[path = "cross_channel_receive_tests.rs"]
mod cross_channel_receive_tests;
