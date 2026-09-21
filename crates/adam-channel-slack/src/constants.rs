//! Wire constants (`public/channels/slack/constants.ts`).

/// Default route that `slack_channel(SlackChannelConfig::default())` mounts on.
///
/// The scaffold's Slack setup must point at this exact path or forwarded Slack events 404
/// against the adam framework router. The wire name stays `eve`.
pub const SLACK_CHANNEL_DEFAULT_ROUTE: &str = "/eve/v1/slack";
