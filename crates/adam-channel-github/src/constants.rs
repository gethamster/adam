//! Ports eve's `public/channels/github/constants.ts`.

/// Default route mounted by [`crate::github_channel::github_channel`].
///
/// Wire-critical: this is the literal HTTP path GitHub webhook deliveries are configured
/// against. Keep it byte-for-byte identical to eve's `GITHUB_CHANNEL_DEFAULT_ROUTE`.
pub const GITHUB_CHANNEL_DEFAULT_ROUTE: &str = "/eve/v1/github";
