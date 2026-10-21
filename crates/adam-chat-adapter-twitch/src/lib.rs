//! Twitch EventSub and Helix behavior derived from vercel/chat#1005.
mod adapter;
mod auth;
mod format;
mod verify;
pub use adapter::{TwitchAdapter, TwitchAdapterConfig, TwitchConfigOverrides, TwitchError};
pub use auth::{LegacyUserTokenRecord, LegacyUserTokenResolution};
pub use verify::verify_eventsub_at;
#[cfg(test)]
mod config_tests;
#[cfg(test)]
mod identity_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod token_provider_tests;
#[cfg(test)]
mod token_race_tests;
#[cfg(test)]
mod token_response_tests;
#[cfg(test)]
mod token_seed_tests;
#[cfg(test)]
mod token_test_state;
