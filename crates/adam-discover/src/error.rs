//! Failures discovery raises instead of recording as diagnostics.

use crate::diagnostics::DiscoverDiagnostic;

/// A hard failure: the project source could not be read, a markdown file could not be lowered,
/// or the project root could not be resolved. Everything discovery can tolerate is a diagnostic
/// instead.
#[derive(Debug, thiserror::Error)]
pub enum DiscoverError {
    /// A read through the [`crate::ProjectSource`] failed.
    #[error("{0}")]
    Source(String),
    /// Lowering an authored markdown document failed (the message is the authored-definition
    /// error verbatim).
    #[error("{0}")]
    Markdown(String),
    /// A package manifest could not be parsed.
    #[error("{0}")]
    Manifest(String),
    /// The project layout is invalid (eve `Invalid eve project at ...`).
    #[error("{0}")]
    Project(String),
    /// Discovery could not resolve an agent root from the start path
    /// (`DiscoveryProjectResolutionError`).
    #[error("{}", .0.message)]
    ProjectResolution(DiscoverDiagnostic),
}

impl DiscoverError {
    pub fn message(&self) -> String {
        self.to_string()
    }
}

pub type DiscoverResult<T> = Result<T, DiscoverError>;
