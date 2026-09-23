//! The ChatGPT subscription (`public/models/openai/chatgpt/**`): token metadata, the OAuth
//! exchange, adam-owned credentials, the Codex app-server client, the token broker with its
//! sign-in state, and the Codex-backed model.

pub mod app_server;
pub mod auth;
pub mod credential_store;
pub mod model;
pub mod oauth;
pub mod token;
pub mod token_broker;

pub use model::CodexModel;
pub use token::ChatGptToken;
pub use token_broker::{
    ChatGptAuthState, ChatGptCredentialOwner, CodexTokenBroker, TokenReason,
    codex_token_broker_over, default_codex_token_broker, install_default_codex_token_broker,
    installed_default_codex_token_broker,
};
