---
title: "Durable cross-channel notifications"
description: "Send a notification to another platform without starting an agent turn, using an application-owned outbox for retries and deduplication."
---

`args.to(channel, target).send(...)` (from a schedule handler; `ctx` methods
in other slots work the same way) hands a message to another channel and
starts or resumes an agent session there. adam does not currently provide a
direct cross-channel message queue or provider outbox. To post a notification
without a model call, use the destination platform's API instead. When the
notification must survive a crash, record the intent in an application-owned
outbox before attempting delivery.

An application-owned outbox is the current pattern for durable provider
notifications. It provides at-least-once processing. It does not by itself
guarantee exactly-once delivery: if the provider accepts a request but the
response is lost, the dispatcher cannot know whether to retry. Use a provider
idempotency key when one is available. Otherwise, make duplicates harmless or
reconcile the destination before retrying an ambiguous request.

This pattern posts to Slack in eve's original example (`SLACK_REVIEW_CHANNEL_ID`,
`SLACK_BOT_TOKEN`); the snippets below use a small `SlackApi` trait in place of
a concrete HTTP client so the pattern compiles standalone — swap it for a real
Slack API call in your application.

The complete, compiling source for every snippet on this page is
[`docs/snippets/src/patterns/durable_cross_channel_notifications.rs`](/docs/snippets/src/patterns/durable_cross_channel_notifications.rs).

## Record the notification intent

Attach a platform-specific side effect to that platform's channel rather than
filtering a global hook. A GitHub channel's `"turn.completed"` handler records
one Slack notification per completed GitHub turn:

```rust
pub fn enqueue_review_notification(
    outbox: &NotificationOutbox,
    slack_review_channel_id: &str,
    session_id: &str,
    event: &TurnCompletedData,
    repository_full_name: &str,
) {
    outbox.enqueue(Notification {
        key: format!("github-review:{session_id}:{}", event.turn_id),
        channel_id: slack_review_channel_id.to_string(),
        message: format!("PR review completed for {repository_full_name}."),
        leased_until: None,
    });
}
```

Wired into a channel definition's `events`, this is the same shape as
`e2e/fixtures/hello/agent/channels/webhook.rs`'s `export!`/`define_channel`
call, with a `turn_completed` handler added:

```rust
pub fn github_channel_with_review_notifications(
    outbox: Arc<NotificationOutbox>,
    slack_review_channel_id: String,
) -> adam::channel::compiled_channel::Channel {
    adam::channel::define_channel::define_channel(
        adam::channel::define_channel::ChannelDefinition::<()>::new(Vec::new()).events(
            adam::channel::define_channel::ChannelEvents::default().turn_completed(
                move |data, _channel_ctx, session_ctx| {
                    let outbox = Arc::clone(&outbox);
                    let slack_review_channel_id = slack_review_channel_id.clone();
                    async move {
                        enqueue_review_notification(
                            &outbox,
                            &slack_review_channel_id,
                            &session_ctx.session().id,
                            &data,
                            "acme/widgets",
                        );
                        Ok(())
                    }
                },
            ),
        ),
    )
}
```

(A real GitHub channel wrapper would carry the repository in its own channel
context type instead of a hardcoded string, and would be registered through
`agent/channels/github.rs` with `export!` the same way
`e2e/fixtures/hello/agent/channels/webhook.rs` registers its webhook route.)

`enqueue` must enforce a unique constraint on `key`, for example with
`INSERT ... ON CONFLICT DO NOTHING`. A durable step can re-run after an
interruption, and channel event handlers are at least once. The stable key
prevents those attempts from creating multiple outbox rows.

A channel's `events` handlers run only for sessions owned by that channel. On
built-in channels (adam's own eve/Slack/GitHub/... channel crates), an authored
handler replaces the built-in handler for the same event key; use an event
without a built-in handler or reproduce behavior you intend to replace.

## Claim and deliver pending rows

Use one handler-form schedule as the dispatcher. Claim rows with a lease, call
the provider API, then mark each row complete:

```rust
pub async fn dispatch_pending_notifications(outbox: &NotificationOutbox, slack: &dyn SlackApi) {
    let notifications = outbox.claim(25);
    for notification in notifications {
        match slack
            .post_message(&notification.channel_id, &notification.message)
            .await
        {
            Ok(_provider_message_id) => outbox.complete(&notification.key),
            Err(_error) => outbox.release(&notification.key),
        }
    }
}
```

```rust
adam::schedule! {
    cron: "* * * * *",
    run: |args: ::std::boxed::Box<dyn ScheduleHandlerArgs>| async move {
        let (outbox, slack) = outbox_and_slack();
        args.wait_until(Box::pin(async move {
            dispatch_pending_notifications(&outbox, slack.as_ref()).await;
        }));
        Ok::<(), anyhow::Error>(())
    },
}
```

`wait_until` keeps the cron invocation alive until claiming and delivery
settle.

The storage adapter is application code. It needs these semantics:

- `enqueue` inserts once by the stable operation key.
- `claim` atomically leases pending rows so overlapping dispatchers do not send the same row concurrently.
- `complete` records the provider message ID and marks the row delivered.
- `release` records the error and makes the row eligible after a retry delay.
- Expired leases return to the pending set.

## Handle ambiguous delivery

An error that proves the provider did not accept the request is safe to
retry. A timeout, connection reset, or crash after the request leaves your
process is ambiguous. The provider may have accepted the notification even
though the dispatcher did not record completion.

Handle that window in this order:

1. Pass the outbox key through the provider's idempotency-key option when the API supports one.
2. Otherwise, store a stable marker in provider metadata and query for it before retrying, when the provider offers a reliable lookup.
3. If neither is available, design the notification so a duplicate is safe and visible as the same logical operation.

Do not mark an ambiguous row complete merely to suppress a duplicate; that can
lose a notification the provider never accepted. Do not describe an outbox as
exactly once unless the provider's contract closes this ambiguity window.

If the destination should run the agent rather than receive a notification,
use `args.to(channel, target).send(...)` (see
[Dynamic scheduling](./dynamic-scheduling.md)) instead. That path creates or
resumes a durable session and invokes the model.
