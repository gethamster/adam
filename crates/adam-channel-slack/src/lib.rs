//! `adam-channel-slack`: the Slack channel (eve `public/channels/slack/*`).
//!
//! Slack Events API callbacks and interactivity payloads arrive as signed HTTP POSTs on one route
//! (`/eve/v1/slack`). This crate verifies each request's `v0=` HMAC-SHA256 signature with a
//! timestamp-skew guard, parses events / block actions / view submissions / shortcuts / slash
//! commands, renders Block Kit and mrkdwn (including Slack's per-surface length limits), delivers
//! HITL prompts as interactive cards and modals, renders live activity through the status, tree
//! and plan renderers, and talks to the Slack Web API over its own form-encoded client with
//! `Retry-After` rate-limit handling.
//!
//! Wire names stay `eve` (channel kind `slack`, route `/eve/v1/slack`, `eve_input:` interaction
//! id prefixes, `eve_progress` message metadata, camelCase adapter state keys) so durable state
//! written by eve deployments rehydrates unchanged.

pub mod action_status;
pub mod activity;
pub mod activity_plan;
pub mod api;
pub mod api_encoding;
#[cfg(test)]
mod api_tests;
pub mod attachments;
#[cfg(test)]
mod attachments_tests;
pub mod auth;
pub mod blocks;
pub mod card;
pub mod chat_adapter_slack;
pub mod clock;
pub mod connections;
pub mod constants;
pub mod defaults;
#[cfg(test)]
mod defaults_tests;
pub mod env;
pub(crate) mod error_hint;
pub mod hitl;
pub mod inbound;
pub mod inbound_content;
#[cfg(test)]
mod inbound_content_tests;
#[cfg(test)]
mod inbound_layout_consumer_tests;
pub mod inbound_mentions;
pub mod input_response;
pub mod interaction_cards;
pub mod interactions;
#[cfg(test)]
mod interactions_tests;
pub mod limits;
pub mod model_context;
pub mod mrkdwn;
pub mod privacy;
pub mod private_approval_delivery;
pub mod reply_delivery;
pub mod session_operations;
mod sign_in_cancel;
#[cfg(test)]
mod sign_in_cancel_tests;
pub mod slack_channel;
#[cfg(test)]
mod slack_channel_events_tests;
#[cfg(test)]
mod slack_channel_hitl_tests;
#[cfg(test)]
mod slack_channel_route_tests;
#[cfg(test)]
mod slack_isolation_tests;
pub mod slash_command;
#[cfg(test)]
pub(crate) mod testing;
pub mod thread;
pub mod utils;
pub mod verify;

pub use constants::SLACK_CHANNEL_DEFAULT_ROUTE;

/// Error type used across the Slack channel surface.
pub type BoxError = adam_channel::BoxError;
/// Boxed future used by Slack channel callbacks.
pub type BoxFuture<'a, T> = adam_channel::BoxFuture<'a, T>;
#[cfg(test)]
mod history_tests;
