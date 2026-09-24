//! Validating an agent/project name (eve `setup/project-name.ts`).

/// The message shown when a project name is not a safe single path segment.
pub const PROJECT_NAME_ERROR: &str = "Project name can only contain up to 100 lowercase letters, digits, and the characters '.', '_', '-'.";

fn matches_project_name_pattern(value: &str) -> bool {
    // eve's regex is `/^(?!.*---)[a-z0-9-_.]+$/`.
    !value.is_empty()
        && !value.contains("---")
        && value.chars().all(|ch| {
            ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '-' | '_' | '.')
        })
}

/// Returns an error message when a project name is not a safe single path
/// segment.
pub fn validate_project_name(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Some("Project name cannot be empty.".to_string());
    }
    if trimmed == "." || trimmed == ".." {
        return Some(format!("Project name cannot be '{trimmed}'."));
    }
    if !matches_project_name_pattern(trimmed) || trimmed.chars().count() > 100 {
        return Some(PROJECT_NAME_ERROR.to_string());
    }
    None
}

/// Parses and normalizes a project name at an external input boundary.
pub fn parse_project_name(value: &str) -> crate::SetupResult<String> {
    let trimmed = value.trim();
    match validate_project_name(trimmed) {
        Some(problem) => Err(crate::SetupError::message(problem)),
        None => Ok(trimmed.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_a_safe_single_segment_name() {
        assert_eq!(validate_project_name("my-agent"), None);
        assert_eq!(validate_project_name("agent_1.0"), None);
    }

    #[test]
    fn rejects_unsafe_names() {
        assert!(validate_project_name("").is_some());
        assert!(validate_project_name(".").is_some());
        assert!(validate_project_name("..").is_some());
        assert!(validate_project_name("My-Agent").is_some());
        assert!(validate_project_name("a/b").is_some());
        assert!(validate_project_name("a---b").is_some());
        assert!(validate_project_name(&"a".repeat(101)).is_some());
    }

    /// eve title: "normalizes a valid project name".
    #[test]
    fn parse_trims_and_refuses() {
        assert_eq!(parse_project_name("  agent  ").expect("valid"), "agent");
        assert!(parse_project_name("Agent").is_err());
    }

    /// eve title: "rejects %j as a project name", the exact parameterized
    /// values `["", ".", "..", "../escape", "nested/agent", "My-Agent", "my agent"]`.
    #[test]
    fn rejects_eves_exact_unsafe_name_table() {
        for name in [
            "",
            ".",
            "..",
            "../escape",
            "nested/agent",
            "My-Agent",
            "my agent",
        ] {
            assert!(
                validate_project_name(name).is_some(),
                "expected {name:?} to be rejected"
            );
            assert!(
                parse_project_name(name).is_err(),
                "expected {name:?} to fail parsing"
            );
        }
    }
}
