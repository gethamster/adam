//! Crate error type.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ContractError {
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Toml(#[from] toml_edit::TomlError),
}

impl ContractError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

#[derive(Debug, Error)]
pub enum BuildExtensionError {
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Contract(#[from] ContractError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
}

impl BuildExtensionError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

#[derive(Debug, Error)]
pub enum InitError {
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Render(#[from] minijinja::Error),
}

impl InitError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}
