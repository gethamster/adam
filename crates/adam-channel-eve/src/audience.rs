//! Default eve audience (`eve-channel/audience.ts`).

use adam_channel::audience::AudienceContext;
use adam_protocol::{AudienceCaller, ChannelAudience};

/// `user`, `service`, and `runtime` principals are `private`; anonymous callers and every other
/// principal type are `unknown`.
pub fn default_eve_audience(input: &AudienceContext) -> ChannelAudience {
    match &input.caller {
        AudienceCaller::Principal { principal }
            if matches!(principal.kind.as_str(), "user" | "service" | "runtime") =>
        {
            ChannelAudience::Private
        }
        _ => ChannelAudience::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{
        AudienceCallerPrincipal, ConversationChannel, ConversationEnvironment,
        InstrumentationChannelKind, RunMode,
    };

    fn input(principal_type: Option<&str>) -> AudienceContext {
        let caller = match principal_type {
            None | Some("anonymous") => AudienceCaller::Anonymous,
            Some(kind) => AudienceCaller::Principal {
                principal: AudienceCallerPrincipal {
                    kind: kind.to_string(),
                    authenticator: "test".to_string(),
                    attributes: Default::default(),
                },
            },
        };
        AudienceContext {
            state: None,
            auth: None,
            caller,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("http")),
                name: None,
            },
            mode: RunMode::Conversation,
            environment: ConversationEnvironment::Production,
        }
    }

    /// eve's `it.each` title "classifies %s as %s".
    #[test]
    fn classifies_principal_type_as_audience() {
        let cases: [(Option<&str>, ChannelAudience); 6] = [
            (None, ChannelAudience::Unknown),
            (Some("anonymous"), ChannelAudience::Unknown),
            (Some("user"), ChannelAudience::Private),
            (Some("service"), ChannelAudience::Private),
            (Some("runtime"), ChannelAudience::Private),
            (Some("app"), ChannelAudience::Unknown),
        ];
        for (principal_type, expected) in cases {
            assert_eq!(
                default_eve_audience(&input(principal_type)),
                expected,
                "principal_type={principal_type:?}"
            );
        }
    }
}
