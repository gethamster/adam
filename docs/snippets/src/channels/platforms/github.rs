//! Backing code for `docs/channels/github.md`.

use std::sync::Arc;

use adam::channels::github::auth::GitHubChannelCredentials;
use adam::channels::github::defaults::default_github_auth;
use adam::channels::github::github_channel::{
    GitHubChannel, GitHubChannelConfig, GitHubInboundResult,
};

/// `agent/channels/github.rs`: App id, private key, and webhook secret resolved from
/// `GITHUB_APP_ID` / `GITHUB_APP_PRIVATE_KEY` / `GITHUB_WEBHOOK_SECRET` at request time, and
/// `botName` falling back to `GITHUB_APP_SLUG`.
pub fn github_channel_env_credentials() -> GitHubChannel {
    adam::channels::github::github_channel::github_channel(GitHubChannelConfig {
        bot_name: Some("my-agent".into()),
        ..Default::default()
    })
}

/// Bring-your-own GitHub App: credentials passed directly instead of read from the environment.
pub fn github_channel_explicit_credentials() -> GitHubChannel {
    adam::channels::github::github_channel::github_channel(GitHubChannelConfig {
        bot_name: Some("my-agent".into()),
        credentials: Some(GitHubChannelCredentials {
            app_id: Some("123456".into()),
            private_key: Some("-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----".into()),
            webhook_secret: Some("whsec_example".into()),
            app_slug: None,
            installation_token: None,
            webhook_verifier: None,
        }),
        ..Default::default()
    })
}

/// Replaces the default invocation-token comment gate and opts in to `issues` / `pull_request`
/// dispatch, mirroring eve's `onComment` / `onIssue` / `onPullRequest` example.
pub fn github_channel_with_custom_hooks() -> GitHubChannel {
    let on_comment = Arc::new(
        |ctx, comment: adam::channels::github::inbound_types::GitHubComment| {
            Box::pin(async move {
                let _ = &comment;
                Ok(Some(GitHubInboundResult {
                    auth: Some(default_github_auth(&ctx)),
                    context: None,
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        },
    );

    adam::channels::github::github_channel::github_channel(GitHubChannelConfig {
        bot_name: Some("my-agent".into()),
        on_comment: Some(on_comment),
        on_issue: Some(Arc::new(|ctx, issue| {
            Box::pin(async move {
                if issue_is_opened(&issue) {
                    Ok(Some(GitHubInboundResult {
                        auth: Some(default_github_auth(&ctx)),
                        context: None,
                        title: None,
                    }))
                } else {
                    Ok(None)
                }
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}

fn issue_is_opened(issue: &adam::channels::github::GitHubIssueEvent) -> bool {
    // eve's example checks `issue.action === "opened"`; the adam port exposes the same
    // normalized `action` field on `GitHubIssueEvent`.
    issue.action == "opened"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = github_channel_env_credentials();
        let _ = github_channel_explicit_credentials();
        let _ = github_channel_with_custom_hooks();
    }
}
