//! Discord conversation audience classification and instrumentation metadata (`audience.ts`).

use adam_protocol::ChannelAudience;

use crate::DiscordInstrumentationMetadata;
use crate::channel::DiscordChannelState;

/// Classifies a Discord conversation's audience from its raw Discord channel-type integer.
/// `1` (DM), `3` (group DM), and `12` (private thread) are `private`; everything else
/// (public guild channels and threads) is `unknown`.
pub fn discord_audience(channel_type: Option<i64>) -> ChannelAudience {
    match channel_type {
        Some(1) | Some(3) | Some(12) => ChannelAudience::Private,
        _ => ChannelAudience::Unknown,
    }
}

/// Projects [`DiscordChannelState`] into the channel's `metadata` instrumentation shape.
pub fn discord_instrumentation_metadata(
    state: &DiscordChannelState,
) -> DiscordInstrumentationMetadata {
    DiscordInstrumentationMetadata {
        channel_id: state.channel_id.clone(),
        guild_id: state.guild_id.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_dm_group_dm_and_private_thread_channel_types_as_private() {
        assert_eq!(discord_audience(Some(1)), ChannelAudience::Private);
        assert_eq!(discord_audience(Some(3)), ChannelAudience::Private);
        assert_eq!(discord_audience(Some(12)), ChannelAudience::Private);
    }

    #[test]
    fn classifies_everything_else_as_unknown() {
        assert_eq!(discord_audience(Some(0)), ChannelAudience::Unknown);
        assert_eq!(discord_audience(None), ChannelAudience::Unknown);
    }

    #[test]
    fn projects_channel_and_guild_id_for_instrumentation() {
        let state = DiscordChannelState {
            channel_id: Some("C01".to_string()),
            guild_id: Some("G01".to_string()),
            ..DiscordChannelState::default()
        };
        let metadata = discord_instrumentation_metadata(&state);
        assert_eq!(metadata.channel_id.as_deref(), Some("C01"));
        assert_eq!(metadata.guild_id.as_deref(), Some("G01"));
    }
}
