//! Git identifier assertions (`self-modification/identifiers.ts`).

use crate::SelfModificationError;
use crate::git::{is_full_git_sha, is_valid_git_ref};

/// Rejects anything that is not a complete Git object SHA.
pub fn assert_full_sha(value: &str, label: &str) -> Result<(), SelfModificationError> {
    if !is_full_git_sha(value) {
        return Err(SelfModificationError::new(format!(
            "Self-modification {label} must be a full Git SHA."
        )));
    }
    Ok(())
}

/// Rejects a repository owner or name that is not a safe single path segment.
pub fn assert_repository_part(value: &str, label: &str) -> Result<(), SelfModificationError> {
    let safe = !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-');
    if !safe || value == "." || value == ".." || value.starts_with('-') {
        return Err(SelfModificationError::new(format!(
            "Self-modification {label} is invalid."
        )));
    }
    Ok(())
}

/// Rejects a value that cannot safely be used as a Git ref. `label` defaults to `"target branch"`.
pub fn assert_git_ref(value: &str, label: &str) -> Result<(), SelfModificationError> {
    if !is_valid_git_ref(value) {
        return Err(SelfModificationError::new(format!(
            "Self-modification {label} is not a valid Git ref."
        )));
    }
    Ok(())
}

/// eve's default `label` for [`assert_git_ref`].
pub const DEFAULT_GIT_REF_LABEL: &str = "target branch";

/// Rejects an operation id outside 1–512 characters.
pub fn assert_operation_id(operation_id: &str) -> Result<(), SelfModificationError> {
    if operation_id.is_empty() || operation_id.chars().count() > 512 {
        return Err(SelfModificationError::new(
            "Self-modification operation id must contain 1–512 characters.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_deployment_shas_case_insensitively() {
        assert!(assert_full_sha(&"A".repeat(40), "revision").is_ok());
    }

    #[test]
    fn rejects_unsafe_repository_parts() {
        for value in [".", "..", "-owner", "owner/name"] {
            let error = assert_repository_part(value, "repository owner").unwrap_err();
            assert!(error.to_string().contains("invalid"), "{error}");
        }
    }

    #[test]
    fn rejects_git_lock_refs() {
        for value in ["main.lock", "heads/main.lock/next"] {
            let error = assert_git_ref(value, DEFAULT_GIT_REF_LABEL).unwrap_err();
            assert!(error.to_string().contains("valid Git ref"), "{error}");
        }
    }

    #[test]
    fn bounds_operation_ids() {
        assert!(assert_operation_id("a").is_ok());
        assert!(assert_operation_id(&"a".repeat(512)).is_ok());
        assert!(assert_operation_id("").is_err());
        assert!(assert_operation_id(&"a".repeat(513)).is_err());
    }
}
