//! `EveAttachmentError` (`internal/attachments/errors.ts`): the failure an attachment resolver
//! (`fetch_file`) raises when it cannot produce bytes.
//!
//! Its message crosses into model-visible input when the attachment is dropped, so it must not
//! carry URLs, credentials or verbatim upstream error text; keep private diagnostics on `cause`.
//! Any other error a resolver returns is replaced with a channel-neutral note.

use adam_definitions::BoxError;

/// Discriminator for [`EveAttachmentError`]; `resolver-threw` is the only kind eve produces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EveAttachmentErrorKind {
    ResolverThrew,
}

/// A model-safe attachment resolver failure.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct EveAttachmentError {
    pub kind: EveAttachmentErrorKind,
    pub message: String,
    pub adapter_kind: Option<String>,
    #[source]
    pub cause: Option<BoxError>,
}

impl EveAttachmentError {
    /// A `resolver-threw` failure with a model-safe `message`.
    pub fn resolver_threw(adapter_kind: Option<&str>, message: impl Into<String>) -> Self {
        Self {
            kind: EveAttachmentErrorKind::ResolverThrew,
            message: message.into(),
            adapter_kind: adapter_kind.map(str::to_string),
            cause: None,
        }
    }
}
