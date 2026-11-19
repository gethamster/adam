//! Slack's native transport metadata and authenticated-control policy stay outside authored replacements.
use std::sync::Arc;

use adam_channel::adapter::{AdapterBehavior, AdapterInstrumentation, FetchFileFn};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::compiled_channel::CompiledChannel;
use adam_protocol::{DeliverPayload, JsonValue, StepInput, StreamEventBody};

use super::{
    SlackChannelContext, SlackChannelCredentials, SlackEventContext, SlackTransport,
    merge_pending_approval_cards, merge_slack_principals, rebuild_slack_context,
};
use crate::{BoxError, BoxFuture};

pub(super) fn bind(
    channel: &mut CompiledChannel,
    credentials: SlackChannelCredentials,
    transport: SlackTransport,
    text_responses_disabled: bool,
) {
    channel.adapter.behavior = Arc::new(SlackDeliveryBehavior {
        inner: channel.adapter.behavior.clone(),
        credentials,
        transport,
        text_responses_disabled,
    });
}

struct SlackDeliveryBehavior {
    inner: Arc<dyn AdapterBehavior>,
    credentials: SlackChannelCredentials,
    transport: SlackTransport,
    text_responses_disabled: bool,
}

impl AdapterBehavior for SlackDeliveryBehavior {
    fn has_deliver(&self) -> bool {
        true
    }

    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, BoxError>> {
        Box::pin(async move {
            let channel = SlackEventContext {
                channel: ctx.extension::<SlackChannelContext>(|| {
                    Ok(rebuild_slack_context(
                        ctx.state.clone(),
                        ctx.session.clone(),
                        &self.credentials,
                        &self.transport,
                    ))
                })?,
                state: ctx.state.clone(),
                ctx: ctx.ctx.clone(),
                session: ctx.session.clone(),
            };
            // Keep raw pending-card compatibility in the native adapter. Public delivery
            // replacements cannot supply these transport fields or the control policy below.
            if let Some(cards) = payload
                .extra
                .get("pendingApprovalCards")
                .and_then(JsonValue::as_object)
            {
                merge_pending_approval_cards(&channel, cards);
            }
            if let Some(responders) = payload
                .state
                .as_ref()
                .and_then(|state| state.get("slackUsersByPrincipal"))
                .and_then(JsonValue::as_object)
            {
                merge_slack_principals(
                    &channel,
                    responders,
                    payload
                        .state
                        .as_ref()
                        .and_then(|state| state.get("triggeringUserId"))
                        .and_then(JsonValue::as_str),
                );
            }
            Ok(adam_channel::adapter::default_deliver_result(
                &crate::reply_delivery::with_undelivered_reply_note(
                    &channel.channel,
                    payload.clone(),
                ),
            )
            .map(|input| StepInput {
                text_responses_disabled: self.text_responses_disabled,
                ..input
            }))
        })
    }

    fn event_types(&self) -> Vec<&'static str> {
        self.inner.event_types()
    }

    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        self.inner.on_event(event, ctx)
    }

    fn has_adapter_context_factory(&self) -> bool {
        self.inner.has_adapter_context_factory()
    }

    fn fetch_file(&self) -> Option<FetchFileFn> {
        self.inner.fetch_file()
    }

    fn instrumentation(&self) -> AdapterInstrumentation {
        self.inner.instrumentation()
    }
}

#[cfg(test)]
mod tests {
    use crate::slack_channel::{SlackChannelConfig, try_slack_channel};

    #[test]
    fn native_delivery_preserves_compiled_event_file_and_instrumentation_capabilities() {
        let channel = try_slack_channel(SlackChannelConfig::default()).unwrap();
        let behavior = &channel.adapter.behavior;
        assert!(behavior.has_deliver());
        assert!(behavior.has_adapter_context_factory());
        assert!(behavior.fetch_file().is_some());
        assert!(behavior.event_types().contains(&"message.completed"));
        assert!(behavior.instrumentation().metadata.is_some());
        assert!(behavior.instrumentation().audience.is_some());
    }
}
