//! Patches the adam-oauth broker connector recorded in a scaffolded
//! connection module (eve
//! `setup/scaffold/update/update-connection-connector.ts`,
//! tests ported from
//! `setup/scaffold/update/update-connection-connector.integration.test.ts`).
//!
//! eve rewrites the Vercel Connect connector UID inside a generated
//! `auth: connect("…")` call once the connector is created. adam's
//! `crate::connection_connector::setup_connection_connector` documents why
//! most connections need no such rewrite: the adam-oauth broker's vault is
//! keyed by `(scope, principal)`, and the scope — the connector name in
//! `ConnectionAuthSpec::Connect { connector, .. }` — is static and known at
//! scaffold time, unlike eve's dynamically assigned Connect UID. This
//! function exists for the one case that still needs it: a custom connection
//! whose connector name is edited by hand after scaffolding (or a future
//! adam-oauth flow that, like Slack's app id, only learns its identifier
//! after an interactive step). The primary pattern matches the
//! `ConnectionAuthSpec::Connect` field an adam connection template is
//! expected to emit (`connector: "…"`); a function-call fallback
//! (`connect("…")`) covers an alternate codegen shape, mirroring eve's own
//! two-pattern match.

use std::path::Path;
use std::sync::LazyLock;

use regex::Regex;

use crate::path_exists::path_exists;
use crate::{SetupError, SetupResult};

static CONNECT_FIELD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(connector\s*:\s*)"([^"]*)""#).expect("valid regex"));
static CONNECT_CALL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(\bconnect\(\s*)"([^"]*)""#).expect("valid regex"));

/// Replaces the connector name literal in a scaffolded Connect-auth
/// connection definition at `connection_file_path`. Returns `false` when the
/// file is missing or contains no recognized connector literal to rewrite.
pub async fn update_connection_connector_name(
    connection_file_path: &Path,
    connector_name: &str,
) -> SetupResult<bool> {
    if !path_exists(connection_file_path).await {
        return Ok(false);
    }
    let source = tokio::fs::read_to_string(connection_file_path)
        .await
        .map_err(|error| {
            SetupError::io(format!("read {}", connection_file_path.display()), error)
        })?;

    let pattern: &Regex = if CONNECT_FIELD.is_match(&source) {
        &CONNECT_FIELD
    } else if CONNECT_CALL.is_match(&source) {
        &CONNECT_CALL
    } else {
        return Ok(false);
    };

    let updated = pattern.replace(&source, |captures: &regex::Captures<'_>| {
        format!("{}\"{connector_name}\"", &captures[1])
    });
    tokio::fs::write(connection_file_path, updated.as_ref())
        .await
        .map_err(|error| {
            SetupError::io(format!("write {}", connection_file_path.display()), error)
        })?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve: "rewrites the connector UID literal in a connect() call" /
    /// "rewrites the connector UID in the connect object form" (adam's
    /// struct-field form is the analogous primary pattern).
    #[tokio::test]
    async fn patches_the_struct_field_form() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("linear.rs");
        tokio::fs::write(
            &path,
            "adam::connection! {\n    connector: \"placeholder\",\n}\n",
        )
        .await
        .expect("seed");
        let patched = update_connection_connector_name(&path, "linear")
            .await
            .expect("patch");
        assert!(patched);
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("connector: \"linear\""));
    }

    /// eve: "rewrites the connector UID literal in a connect() call" (the
    /// function-call fallback pattern).
    #[tokio::test]
    async fn patches_the_function_call_form() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("linear.rs");
        tokio::fs::write(&path, "auth: connect(\"placeholder\"),")
            .await
            .expect("seed");
        let patched = update_connection_connector_name(&path, "linear")
            .await
            .expect("patch");
        assert!(patched);
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert_eq!(text, "auth: connect(\"linear\"),");
    }

    /// eve: "returns patched: false when the file is missing".
    #[tokio::test]
    async fn returns_false_for_a_missing_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let patched = update_connection_connector_name(&dir.path().join("missing.rs"), "linear")
            .await
            .expect("patch");
        assert!(!patched);
    }

    /// eve: "returns patched: false when there is no connect() call".
    #[tokio::test]
    async fn returns_false_when_no_pattern_matches() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("linear.rs");
        tokio::fs::write(&path, "adam::connection! {}\n")
            .await
            .expect("seed");
        let patched = update_connection_connector_name(&path, "linear")
            .await
            .expect("patch");
        assert!(!patched);
    }
}
