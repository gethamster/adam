//! Snippets for `docs/channels/*`. Filled in during the docs port; see `docs/channels/` for the pages
//! that reference these items.
//!
//! This top-level module (and `mod.rs` in this directory) is owned by the "channels-core" batch:
//! `overview.mdx`, `eve.mdx`, `custom.mdx`, `mcp.mdx`, `chat-sdk.mdx`. The platform-specific
//! channel pages (slack, discord, github, linear, teams, telegram, twilio, linq, photon) live in
//! the sibling `platforms` module, owned separately.

pub mod eve_channel;
pub mod mcp_channel;
pub mod platforms;
