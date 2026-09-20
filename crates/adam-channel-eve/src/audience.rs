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
