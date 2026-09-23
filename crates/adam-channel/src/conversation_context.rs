//! Conversation classification at session start (`channel/conversation-context.ts`).

use adam_protocol::instrumentation::read_forwarded_trace_assertion;
use adam_protocol::{
    AudienceCaller, AudienceCallerPrincipal, AudiencePrincipal, ConversationChannel,
    ConversationContext, ConversationContextFallback, ConversationEnvironment,
    InstrumentationChannelKind, SessionAuthContext, resolve_conversation_context,
};

use crate::adapter::ChannelAdapter;
use crate::audience::{AudienceContext, ChannelAudienceSource, resolve_audience};
use crate::instrumentation::{
    ChannelInstrumentationInput, build_channel_instrumentation_projection,
};
use crate::runtime::RunInput;

/// Builds the durable `eve.conversation` value for a run.
pub fn build_conversation_context(
    run: &RunInput,
    environment: ConversationEnvironment,
) -> ConversationContext {
    let auth: Option<&SessionAuthContext> = match &run.audience_auth {
        Some(route_auth) => route_auth.as_ref(),
        None => run.auth.as_ref(),
    };
    let projection = build_channel_instrumentation_projection(ChannelInstrumentationInput {
        adapter: &run.adapter,
        channel_name: run.channel_name.as_deref(),
        existing_kind: None,
    });
    let channel = ConversationChannel {
        kind: InstrumentationChannelKind::normalize(Some(&projection.kind)),
        name: run.channel_name.clone(),
    };
    let forwarded_trace_policy = run
        .parent_trace_context
        .as_ref()
        .and_then(|context| context.forwarded_trace_policy.as_ref())
        .and_then(|policy| {
            read_forwarded_trace_assertion(Some(&serde_json::to_value(policy).unwrap_or_default()))
        });
    let audience = forwarded_trace_policy
        .as_ref()
        .map(|policy| policy.origin_audience)
        .or_else(|| run.inherited_conversation.as_ref().map(|c| c.audience))
        .unwrap_or_else(|| {
            resolve_audience(
                &adapter_audience_source(&run.adapter),
                &AudienceContext {
                    state: run.adapter.state.clone(),
                    auth: auth.map(to_audience_principal),
                    caller: to_audience_caller(auth),
                    channel: channel.clone(),
                    mode: run.mode,
                    environment,
                },
            )
        });

    let resolved = resolve_conversation_context(
        None,
        &ConversationContextFallback {
            channel_kind: Some(projection.kind.clone()),
            environment: Some(environment),
            forwarded_trace_policy,
            mode: Some(run.mode),
            principal_type: auth.map(|auth| auth.principal_type.clone()),
        },
        false,
    );
    ConversationContext {
        audience,
        channel,
        ..resolved
    }
}

fn adapter_audience_source(adapter: &ChannelAdapter) -> ChannelAudienceSource<'_> {
    ChannelAudienceSource {
        kind: &adapter.kind,
        state: adapter.state.as_ref(),
        instrumentation: adapter.instrumentation(),
    }
}

fn to_audience_principal(auth: &SessionAuthContext) -> AudiencePrincipal {
    AudiencePrincipal {
        principal_type: auth.principal_type.clone(),
        authenticator: auth.authenticator.clone(),
        attributes: auth.attributes.clone(),
    }
}

/// Projects route auth into the minimal identity audience classifiers need.
pub fn to_audience_caller(auth: Option<&SessionAuthContext>) -> AudienceCaller {
    match auth {
        None => AudienceCaller::Anonymous,
        Some(auth) if auth.principal_type == "anonymous" => AudienceCaller::Anonymous,
        Some(auth) => AudienceCaller::Principal {
            principal: AudienceCallerPrincipal {
                kind: auth.principal_type.clone(),
                authenticator: auth.authenticator.clone(),
                attributes: auth.attributes.clone(),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_adapter::http_adapter;
    use crate::runtime::RunInputMessage;
    use adam_protocol::{ChannelAudience, RunMode};

    #[test]
    fn classifies_http_runs() {
        let run = RunInput::new(
            http_adapter(),
            None,
            RunInputMessage::default(),
            RunMode::Conversation,
        );
        let context = build_conversation_context(&run, ConversationEnvironment::Development);
        assert_eq!(context.channel.kind.as_str(), "http");
        assert_eq!(context.audience, ChannelAudience::Unknown);
        assert_eq!(context.principal_type, "anonymous");
        assert_eq!(context.mode, RunMode::Conversation);

        let mut named = run.clone();
        named.channel_name = Some("slack".into());
        let context = build_conversation_context(&named, ConversationEnvironment::Production);
        assert_eq!(context.channel.kind.as_str(), "channel:slack");
        assert_eq!(context.channel.name.as_deref(), Some("slack"));
    }
}

#[cfg(test)]
#[path = "conversation_context_eve_tests.rs"]
mod eve_tests;
