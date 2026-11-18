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

/// Builds a model-safe resolver error while retaining its cause for private diagnostics.
///
/// The message is shown to the model verbatim. Do not include URLs, credentials or upstream
/// response bodies in it; attach those diagnostics only as the native cause.
pub fn attachment_error(message: impl Into<String>, cause: Option<BoxError>) -> EveAttachmentError {
    EveAttachmentError {
        cause,
        ..EveAttachmentError::resolver_threw(None, message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attachment_error_keeps_display_and_private_cause_separate() {
        let error = attachment_error(
            "Ask for a smaller file.",
            Some("private upstream cause".into()),
        );
        assert_eq!(error.to_string(), "Ask for a smaller file.");
        assert!(error.adapter_kind.is_none());
        assert_eq!(
            std::error::Error::source(&error).unwrap().to_string(),
            "private upstream cause"
        );
    }

    /// `internal/attachments/errors.test.ts`: "carries the kind discriminator and message
    /// through the Error base".
    #[test]
    fn carries_the_kind_discriminator_and_message() {
        let error = EveAttachmentError::resolver_threw(
            None,
            "active adapter resolver threw while staging an attachment",
        );

        assert_eq!(error.kind, EveAttachmentErrorKind::ResolverThrew);
        assert_eq!(
            error.message,
            "active adapter resolver threw while staging an attachment"
        );
        assert_eq!(
            error.to_string(),
            "active adapter resolver threw while staging an attachment"
        );
        assert!(error.adapter_kind.is_none());
        assert!(error.cause.is_none());
    }

    /// `internal/attachments/errors.test.ts`: "preserves the adapterKind and cause when
    /// provided".
    #[test]
    fn preserves_the_adapter_kind_and_cause_when_provided() {
        let cause: BoxError = "upstream 503".into();
        let error = EveAttachmentError {
            kind: EveAttachmentErrorKind::ResolverThrew,
            message: "slack attachment fetch failed".to_string(),
            adapter_kind: Some("slack".to_string()),
            cause: Some(cause),
        };

        assert_eq!(error.adapter_kind.as_deref(), Some("slack"));
        assert_eq!(error.cause.unwrap().to_string(), "upstream 503");
    }

    /// `internal/attachments/errors.test.ts`: "is distinguishable from a plain Error via
    /// instanceof" — Rust has no `instanceof`, so the equivalent is that a boxed
    /// `EveAttachmentError` still downcasts back to itself rather than losing its identity.
    #[test]
    fn is_distinguishable_from_a_generic_error_via_downcast() {
        let boxed: BoxError = Box::new(EveAttachmentError::resolver_threw(None, "x"));

        assert!(boxed.downcast_ref::<EveAttachmentError>().is_some());
    }
}
