//! The Rust toolchain gate (eve `setup/node-engine.ts`).
//!
//! eve pins a generated project's `engines.node` to a single Node major so a
//! deployment artifact cannot float onto a future major. adam's equivalent is
//! `rust-version` in the generated `Cargo.toml` plus the `channel` in
//! `rust-toolchain.toml`: a scaffolded agent is a deployment artifact, not a
//! library, so it pins the toolchain it was generated against while still
//! taking patch updates.

use semver::{Version, VersionReq};

use crate::{SetupError, SetupResult};

/// The Rust version adam itself requires, and therefore the one a generated
/// project pins (the workspace `rust-version`).
pub const REQUIRED_RUST_VERSION: &str = "1.98";

/// An authored toolchain value replaced by adam's selected scaffold version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustToolchainOverride {
    pub previous: String,
    pub next: String,
}

/// How an authored toolchain value was reconciled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RustToolchainReconciliation {
    Added { next: String },
    Overridden(RustToolchainOverride),
    Unchanged,
}

fn parse_minor(value: &str) -> Option<(u64, u64)> {
    let mut parts = value.trim().split('.');
    let major = parts.next()?.trim().parse::<u64>().ok()?;
    let minor = parts.next().unwrap_or("0").trim().parse::<u64>().ok()?;
    Some((major, minor))
}

/// The single `rust-version` value a generated project should declare, derived
/// from adam's required version — e.g. `"1.98.1"` -> `"1.98"`.
pub fn pinned_rust_version(required: &str) -> SetupResult<String> {
    let (major, minor) = parse_minor(required).ok_or_else(|| {
        SetupError::message(format!(
            "adam declares an invalid Rust version: \"{required}\"."
        ))
    })?;
    Ok(format!("{major}.{minor}"))
}

/// Whether `candidate` permits only versions the pin also permits.
fn is_non_empty_subset(candidate: &str, pinned: &str) -> bool {
    let (Some(candidate), Some(pinned)) = (parse_minor(candidate), parse_minor(pinned)) else {
        return false;
    };
    // `rust-version` is a minimum, so a candidate is acceptable exactly when it
    // is at least the pin and shares its major.
    candidate.0 == pinned.0 && candidate.1 >= pinned.1
}

/// Reconciles an authored `rust-version` with the version selected for
/// scaffolded adam projects. Existing values are preserved only when every
/// version they permit remains inside that selection.
pub fn reconcile_rust_version(
    existing: Option<&str>,
    required: &str,
) -> SetupResult<RustToolchainReconciliation> {
    let pinned = pinned_rust_version(required)?;
    let Some(existing) = existing else {
        return Ok(RustToolchainReconciliation::Added { next: pinned });
    };
    if is_non_empty_subset(existing, &pinned) {
        return Ok(RustToolchainReconciliation::Unchanged);
    }
    Ok(RustToolchainReconciliation::Overridden(
        RustToolchainOverride {
            previous: existing.to_string(),
            next: pinned,
        },
    ))
}

/// The warning shown when adam replaces an incompatible toolchain value.
pub fn format_rust_version_override_warning(override_value: &RustToolchainOverride) -> String {
    format!(
        "Overrode Cargo.toml rust-version from \"{}\" to \"{}\" because the previous value was not confined to the Rust release adam selected.",
        override_value.previous, override_value.next
    )
}

/// How the installed toolchain compares with what adam needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolchainStatus {
    /// `rustc --version` reported a version at or above the requirement.
    Supported { version: String },
    /// A version was reported, but it is too old.
    Unsupported { version: String, required: String },
    /// `rustc` is missing, or its output could not be parsed.
    Unknown { reason: String },
}

impl ToolchainStatus {
    pub fn is_supported(&self) -> bool {
        matches!(self, Self::Supported { .. })
    }

    /// The message shown when the toolchain does not satisfy the requirement.
    pub fn message(&self) -> Option<String> {
        match self {
            Self::Supported { .. } => None,
            Self::Unsupported { version, required } => Some(format!(
                "adam needs Rust {required} or newer; this host has {version}. Run `rustup update stable`, then retry setup."
            )),
            Self::Unknown { reason } => Some(format!(
                "Could not determine the installed Rust version ({reason}). Install Rust {REQUIRED_RUST_VERSION} or newer from https://rustup.rs, then retry setup."
            )),
        }
    }
}

/// Parses `rustc --version` output, e.g. `rustc 1.98.0 (abc 2026-01-01)`.
pub fn parse_rustc_version(output: &str) -> Option<String> {
    output
        .split_whitespace()
        .nth(1)
        .map(|version| version.trim().to_string())
}

/// Classifies a reported version against the requirement.
pub fn classify_rust_version(reported: Option<&str>, required: &str) -> ToolchainStatus {
    let Some(reported) = reported else {
        return ToolchainStatus::Unknown {
            reason: "`rustc --version` produced no version".to_string(),
        };
    };
    let Ok(version) = Version::parse(&normalize_version(reported)) else {
        return ToolchainStatus::Unknown {
            reason: format!("could not parse \"{reported}\""),
        };
    };
    let Ok(requirement) = VersionReq::parse(&format!(">={}", normalize_version(required))) else {
        return ToolchainStatus::Unknown {
            reason: format!("could not parse the requirement \"{required}\""),
        };
    };
    if requirement.matches(&version) {
        ToolchainStatus::Supported {
            version: reported.to_string(),
        }
    } else {
        ToolchainStatus::Unsupported {
            version: reported.to_string(),
            required: required.to_string(),
        }
    }
}

fn normalize_version(value: &str) -> String {
    let core = value.split(['-', '+']).next().unwrap_or(value);
    match core.split('.').count() {
        1 => format!("{core}.0.0"),
        2 => format!("{core}.0"),
        _ => core.to_string(),
    }
}

/// Runs `rustc --version` and classifies the result.
pub async fn detect_rust_toolchain() -> ToolchainStatus {
    let output = tokio::process::Command::new("rustc")
        .arg("--version")
        .output()
        .await;
    match output {
        Ok(output) if output.status.success() => {
            let text = String::from_utf8_lossy(&output.stdout).to_string();
            classify_rust_version(parse_rustc_version(&text).as_deref(), REQUIRED_RUST_VERSION)
        }
        Ok(output) => ToolchainStatus::Unknown {
            reason: format!("rustc exited with {}", output.status),
        },
        Err(error) => ToolchainStatus::Unknown {
            reason: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pins_the_required_version_to_a_minor() {
        assert_eq!(pinned_rust_version("1.98.3").expect("pin"), "1.98");
        assert_eq!(pinned_rust_version("1.98").expect("pin"), "1.98");
    }

    #[test]
    fn refuses_an_invalid_required_version() {
        assert!(pinned_rust_version("not-a-version").is_err());
    }

    #[test]
    fn adds_a_missing_value() {
        assert_eq!(
            reconcile_rust_version(None, "1.98").expect("reconcile"),
            RustToolchainReconciliation::Added {
                next: "1.98".to_string()
            }
        );
    }

    #[test]
    fn keeps_a_value_confined_to_the_selection() {
        assert_eq!(
            reconcile_rust_version(Some("1.99"), "1.98").expect("reconcile"),
            RustToolchainReconciliation::Unchanged
        );
    }

    #[test]
    fn overrides_a_value_outside_the_selection() {
        let reconciliation = reconcile_rust_version(Some("1.70"), "1.98").expect("reconcile");
        let RustToolchainReconciliation::Overridden(override_value) = reconciliation else {
            panic!("expected an override");
        };
        assert_eq!(override_value.previous, "1.70");
        assert_eq!(override_value.next, "1.98");
        assert!(format_rust_version_override_warning(&override_value).contains("1.70"));
    }

    #[test]
    fn parses_rustc_version_output() {
        assert_eq!(
            parse_rustc_version("rustc 1.98.0 (abcdef0 2026-01-01)"),
            Some("1.98.0".to_string())
        );
        assert_eq!(parse_rustc_version("rustc"), None);
    }

    #[test]
    fn classifies_a_supported_toolchain() {
        let status = classify_rust_version(Some("1.98.0"), "1.98");
        assert!(status.is_supported());
        assert!(status.message().is_none());
    }

    #[test]
    fn classifies_an_unsupported_toolchain() {
        let status = classify_rust_version(Some("1.70.0"), "1.98");
        assert!(!status.is_supported());
        assert!(status.message().expect("message").contains("rustup update"));
    }

    #[test]
    fn classifies_an_unknown_toolchain() {
        let status = classify_rust_version(None, "1.98");
        assert!(matches!(status, ToolchainStatus::Unknown { .. }));
        assert!(status.message().expect("message").contains("rustup.rs"));
    }
}
