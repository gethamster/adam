//! Patches the Slack app id recorded in a scaffolded `agent/channels/slack.rs`
//! (eve `setup/scaffold/update/update-slack-channel.ts`).
//!
//! eve rewrites the Vercel Connect connector UID inside
//! `connectSlackCredentials("…")` once the connector is created, because the
//! UID is not known until Vercel assigns it. adam's Slack channel is created
//! from an app manifest (`crate::slack::connect_create`), so what plays the
//! same role is the Slack **app id** `crate::slack::provision_slackbot`
//! returns once the app exists — the scaffolded channel module embeds it so a
//! redeploy finds the same app. `crate::slack::slackbot::reconcile_slack_app_id`
//! calls [`update_slack_channel_app_id`] through its injected
//! `PatchSlackChannelAppId` seam (`crate::slack::slackbot::PatchSlackChannelAppId`),
//! which this function's signature matches exactly: `fn(&Path, &str) ->
//! SetupResult<bool>`.
//!
//! The primary pattern matches the config-struct field an adam channel
//! builder is expected to emit (`app_id: "…"`); a function-call fallback
//! (`slack_app_id("…")`) covers an alternate codegen shape, mirroring eve's
//! own two-pattern match (`connect("…")` vs. `connector: "…"`).

use std::path::Path;
use std::sync::LazyLock;

use regex::Regex;

use crate::path_exists::path_exists;
use crate::{SetupError, SetupResult};

static APP_ID_FIELD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(app_id\s*:\s*)"([^"]*)""#).expect("valid regex"));
static APP_ID_CALL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(slack_app_id\(\s*)"([^"]*)""#).expect("valid regex"));

/// Replaces the app id literal in a scaffolded Slack channel definition at
/// `slack_channel_path`. Returns `false` when the file is missing or
/// contains no recognized app id literal to rewrite.
pub async fn update_slack_channel_app_id(
    slack_channel_path: &Path,
    app_id: &str,
) -> SetupResult<bool> {
    if !path_exists(slack_channel_path).await {
        return Ok(false);
    }
    let source = tokio::fs::read_to_string(slack_channel_path)
        .await
        .map_err(|error| SetupError::io(format!("read {}", slack_channel_path.display()), error))?;

    let pattern: &Regex = if APP_ID_FIELD.is_match(&source) {
        &APP_ID_FIELD
    } else if APP_ID_CALL.is_match(&source) {
        &APP_ID_CALL
    } else {
        return Ok(false);
    };

    let updated = pattern.replace(&source, |captures: &regex::Captures<'_>| {
        format!("{}\"{app_id}\"", &captures[1])
    });
    tokio::fs::write(slack_channel_path, updated.as_ref())
        .await
        .map_err(|error| {
            SetupError::io(format!("write {}", slack_channel_path.display()), error)
        })?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn patches_the_struct_field_form() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("slack.rs");
        tokio::fs::write(&path, "adam::channel! {\n    app_id: \"placeholder\",\n}\n")
            .await
            .expect("seed");
        let patched = update_slack_channel_app_id(&path, "A0123456")
            .await
            .expect("patch");
        assert!(patched);
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert!(text.contains("app_id: \"A0123456\""));
    }

    #[tokio::test]
    async fn patches_the_function_call_form() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("slack.rs");
        tokio::fs::write(&path, "slack_app_id(\"placeholder\")")
            .await
            .expect("seed");
        let patched = update_slack_channel_app_id(&path, "A0999")
            .await
            .expect("patch");
        assert!(patched);
        let text = tokio::fs::read_to_string(&path).await.expect("read");
        assert_eq!(text, "slack_app_id(\"A0999\")");
    }

    #[tokio::test]
    async fn returns_false_for_a_missing_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let patched = update_slack_channel_app_id(&dir.path().join("missing.rs"), "A0")
            .await
            .expect("patch");
        assert!(!patched);
    }

    #[tokio::test]
    async fn returns_false_when_no_pattern_matches() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("slack.rs");
        tokio::fs::write(&path, "adam::channel! {}\n")
            .await
            .expect("seed");
        let patched = update_slack_channel_app_id(&path, "A0")
            .await
            .expect("patch");
        assert!(!patched);
    }
}
