---
title: "GitHub"
description: "Reach your agent from GitHub App webhooks, with comment invocation, PR diff context, sandbox checkout, and portable App credentials."
---

The GitHub channel lets the agent work directly on a repository. Add its invocation token, such as
`@my-agent`, to a new issue, PR, or review comment and the agent answers in that thread, with the
PR diff already in context and the repo checked out into the sandbox. The token is an adam
convention: GitHub may not autocomplete it or render it as a linked mention. The channel takes
GitHub App webhooks at `/eve/v1/github`, checks the signature, derives auth from whoever triggered
the event, and replies on the native surface. adam has no Vercel Connect equivalent, so the App
id, private key, and webhook secret are always supplied the portable way. See
[Channels](./overview.md) for the contract this builds on.

## Set up the GitHub App

`agent/channels/github.rs` wraps `adam::channels::github::github_channel` in `adam::export!` (there
is no `channel!` macro yet — see [Custom channels](./custom.md)). Add `adam-channel-github` as a
direct dependency alongside `adam`.

1. Create a GitHub App with a private key and webhook secret.
2. Point its webhook URL at `https://<deployment>/eve/v1/github`.
3. Subscribe to `issue_comment` and `pull_request_review_comment` for comment-invoked turns; add
   `issues`, `pull_request`, `check_suite`, `check_run`, or `workflow_run` if you wire up their
   opt-in hooks.
4. After installing the App for the repository, a new comment that includes `@botName` starts a
   turn. This is a text invocation token, not a GitHub-native mention: GitHub may display the App
   as `botName[bot]`, but it may not autocomplete or link `@botName`.

```rust
pub fn github_channel_env_credentials() -> GitHubChannel {
    github_channel(GitHubChannelConfig {
        bot_name: Some("my-agent".into()),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/github.rs`, function
`github_channel_env_credentials`.) With `credentials` left `None`, `GITHUB_APP_ID`,
`GITHUB_APP_PRIVATE_KEY`, and `GITHUB_WEBHOOK_SECRET` are read at resolution time, and `bot_name`
falls back to the credentials' `app_slug`, then `GITHUB_APP_SLUG`, resolved lazily on first use and
cached on success.

```bash
GITHUB_APP_ID=...            # GitHub App id
GITHUB_APP_PRIVATE_KEY=...   # GitHub App private key (PEM)
GITHUB_WEBHOOK_SECRET=...    # verifies the webhook signature
GITHUB_APP_SLUG=...          # supplies bot_name when it is not set in config
```

### Explicit App credentials

Pass credentials directly instead of reading them from the environment. `installation_token` is
also available for a pre-resolved installation token, which skips the native App JWT exchange
entirely:

```rust
pub fn github_channel_explicit_credentials() -> GitHubChannel {
    github_channel(GitHubChannelConfig {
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
```

(Compiled version: `docs/snippets/src/channels/platforms/github.rs`, function
`github_channel_explicit_credentials`.) Every field also accepts a lazy resolver, so a resolver
that depends on request-scoped credentials works in production.

## How the channel handles messages

### Dispatch

Inbound hooks return `Ok(Some(GitHubInboundResult { auth, context, title }))` to dispatch, or
`Ok(None)` to ignore. Use `default_github_auth(ctx)` to derive auth from the actor: it sets
`principal_id` to `github:<sender.id>`, `principal_type` to `service` for bot senders and `user`
otherwise, and copies conversation and repository metadata into `attributes`.

The model-visible `<github_context>` includes `sender`, `bot_name` when resolved, and
`is_mentioned` for comments. adam computes `is_mentioned` before removing the invocation token.

```rust
pub fn github_channel_with_custom_hooks() -> GitHubChannel {
    let on_comment = Arc::new(|ctx, comment: GitHubComment| {
        Box::pin(async move {
            let _ = &comment;
            Ok(Some(GitHubInboundResult {
                auth: Some(default_github_auth(&ctx)),
                context: None,
                title: None,
            }))
        }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
    });

    github_channel(GitHubChannelConfig {
        bot_name: Some("my-agent".into()),
        on_comment: Some(on_comment),
        // Opt in; there is no default dispatch on these events.
        on_issue: Some(Arc::new(|ctx, issue| {
            Box::pin(async move {
                if issue.action == "opened" {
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
```

(Compiled version: `docs/snippets/src/channels/platforms/github.rs`, function
`github_channel_with_custom_hooks`.) The CI hooks (`on_check_suite`, `on_check_run`,
`on_workflow_run`) expose normalized `action`, `status`, `conclusion`, `app.slug`, `head_sha`, and
`pull_requests` fields, plus a `check_suite_id`, `check_run_id`, or `workflow_run_id`.
`workflow_run` is a GitHub Actions-only event, so its normalized `app.slug` is `"github-actions"`.
A dispatched CI turn is anchored to the first number in `pull_requests`; the hook still runs when
the array is empty, but it must return `Ok(None)` because there is no issue or PR thread for the
session.

### Delivery

When a turn starts, the channel adds an `eyes` reaction to the triggering comment (configurable
through `progress`). The reply comes back as a comment, on the timeline or in the review thread,
and splits across multiple comments when it runs long (`GITHUB_COMMENT_BODY_MAX_LENGTH`, via
`split_github_comment_body`). If the turn fails, you get a short error comment carrying an error
id.

### Human-in-the-loop (HITL)

GitHub comments have no interactive button or card affordance. A human-in-the-loop (HITL)
`input.requested` event is posted as a comment prompt, and the user's reply comment maps back to
the pending input request. Override the `input.requested` event handler to customize the prompt.

### Proactive sessions

Start a session without an inbound comment invocation from a schedule or another channel's
`to(...)` call. The target requires `owner`, `repo`, and exactly one of `issue_number` or
`pull_request_number`. This sends turn input to the agent; it is not a direct GitHub comment.

For application-managed retries and deduplication across providers, see
[Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md).

### Attachments

Inbound file attachments are not supported on this channel today. Repository contents reach the
agent through the sandbox checkout below, not as message attachments.

### PR context

Summon the agent on a PR and it always sees the diff. PR metadata and the changed-file patch land
in `context`. Large generated files still appear in the list, but their patch body is dropped; add
more paths to the skip list with `pull_request_context`'s excluded-files configuration.

### Sandbox checkout

Before the first model call, the built-in handler checks the relevant ref into `/workspace` on a supported Docker source. It fetches through isolated private Git metadata with placeholder credentials; the real installation token stays in the proxy. Credentials are revoked before the provider fences workspace writers and materializes the tree.

An existing checkout at the supplied immutable SHA needs no credential. Changed targets require an empty workspace or a previously channel-owned clean checkout. Unrelated untracked files are preserved; dirty or conflicting changes refuse checkout. Interrupted writes are repaired before the source resumes. Unknown restoration authority, unsupported isolation, or uncertain cleanup blocks model admission. See [GitHub credential boundaries](../guides/github.md) for image requirements and recovery limits.

### Arbitrary API calls

For anything the channel doesn't wrap, use the low-level GitHub API access exposed on the inbound
context. It carries installation-token auth.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
