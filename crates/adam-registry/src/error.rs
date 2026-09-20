//! Crate error type.

use thiserror::Error;

/// Errors surfaced by the registry client.
#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("{0}")]
    Message(String),
    #[error("registry item \"{item}\" was not found")]
    NotFound { item: String },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Address(#[from] crate::address::AddressError),
    #[error(transparent)]
    DependencyEdit(#[from] crate::dependency_edit::DependencyEditError),
}

impl RegistryError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

/// A network or filesystem error surfaced by an [`crate::io::Io`] implementation.
#[derive(Debug, Error)]
pub enum IoError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("http {status}: {message}")]
    Http { status: u16, message: String },
    #[error("{0}")]
    Other(String),
}
