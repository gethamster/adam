//! Snippets for `docs/patterns/durable-cross-channel-notifications.md`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use adam::BoxError;
use adam_protocol::TurnCompletedData;

/// One durably queued notification (`notificationOutbox`'s row shape in eve's example).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    pub key: String,
    pub channel_id: String,
    pub message: String,
    pub leased_until: Option<u64>,
}

/// The storage adapter contract from "Claim and deliver pending rows": `enqueue` inserts once by
/// the stable operation key, `claim` atomically leases pending rows, `complete`/`release` settle
/// a claimed row. The real adapter is application code (Postgres, a durable KV store, ...); this
/// in-memory version exists so the pattern is exercised by `cargo test -p docs-snippets`.
#[derive(Default)]
pub struct NotificationOutbox {
    rows: Mutex<BTreeMap<String, Notification>>,
}

impl NotificationOutbox {
    /// Inserts once by `key`; a second `enqueue` for the same key is a no-op, matching
    /// `INSERT ... ON CONFLICT DO NOTHING`.
    pub fn enqueue(&self, notification: Notification) {
        let mut rows = self.rows.lock().expect("lock");
        rows.entry(notification.key.clone()).or_insert(notification);
    }

    /// Leases up to `limit` unleased rows.
    pub fn claim(&self, limit: usize) -> Vec<Notification> {
        let mut rows = self.rows.lock().expect("lock");
        rows.values_mut()
            .filter(|row| row.leased_until.is_none())
            .take(limit)
            .map(|row| {
                row.leased_until = Some(1);
                row.clone()
            })
            .collect()
    }

    pub fn complete(&self, key: &str) {
        self.rows.lock().expect("lock").remove(key);
    }

    pub fn release(&self, key: &str) {
        if let Some(row) = self.rows.lock().expect("lock").get_mut(key) {
            row.leased_until = None;
        }
    }
}

/// The provider call the dispatcher retries against (`callSlackApi` in eve's example). A real
/// implementation posts to `https://slack.com/api/chat.postMessage`; this trait keeps the pattern
/// compilable without an HTTP client dependency.
#[async_trait::async_trait]
pub trait SlackApi: Send + Sync {
    async fn post_message(&self, channel_id: &str, text: &str) -> Result<String, BoxError>;
}

/// Records one Slack notification per completed turn from `agent/channels/github.rs`'s
/// `"turn.completed"` handler. A channel's `events` handlers run only for sessions that channel
/// owns; scope side effects to the channel that produced them instead of a global hook.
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

/// `agent/channels/github.rs`: wires [`enqueue_review_notification`] into a channel's
/// `"turn.completed"` handler. A channel's `events` handlers run only for sessions that channel
/// owns; scoping the side effect this way (instead of a global hook) is what "Record the
/// notification intent" means by attaching it to the platform's own channel.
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
                            // A real GitHub channel context carries the repository; this generic
                            // `ChannelDefinition::<()>` has no channel-specific context, so the
                            // full name is a placeholder here.
                            "acme/widgets",
                        );
                        Ok(())
                    }
                },
            ),
        ),
    )
}

/// Claims pending rows and delivers each one, from "Claim and deliver pending rows". An error
/// that proves the provider rejected the request is safe to retry (`release`); a timeout or
/// crash after the request left the process is ambiguous — see "Handle ambiguous delivery".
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

/// `agent/schedules/notification-outbox.rs`: one handler-form schedule as the dispatcher, run
/// every minute. `wait_until` keeps the cron invocation alive until claiming and delivery settle.
pub mod notification_outbox_schedule {
    use std::sync::Arc;

    use adam::ScheduleHandlerArgs;

    use super::{NotificationOutbox, SlackApi, dispatch_pending_notifications};

    fn outbox_and_slack() -> (Arc<NotificationOutbox>, Arc<dyn SlackApi>) {
        // Application wiring: a real agent shares one outbox and one Slack client across the
        // channel handler and this schedule.
        struct NoopSlack;
        #[async_trait::async_trait]
        impl SlackApi for NoopSlack {
            async fn post_message(
                &self,
                _channel_id: &str,
                _text: &str,
            ) -> Result<String, adam::BoxError> {
                Ok("ts_0".to_string())
            }
        }
        (Arc::new(NotificationOutbox::default()), Arc::new(NoopSlack))
    }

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
}

#[cfg(test)]
mod tests {
    use adam::{ChannelExport, Export};

    use super::*;

    struct RecordingSlack {
        posted: Mutex<Vec<(String, String)>>,
        fail_channel: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl SlackApi for RecordingSlack {
        async fn post_message(&self, channel_id: &str, text: &str) -> Result<String, BoxError> {
            if self.fail_channel == Some(channel_id) {
                return Err("slack rejected the request".into());
            }
            self.posted
                .lock()
                .expect("lock")
                .push((channel_id.to_string(), text.to_string()));
            Ok("ts_1".to_string())
        }
    }

    #[test]
    fn enqueue_is_idempotent_by_key() {
        let outbox = NotificationOutbox::default();
        let event = TurnCompletedData {
            turn_id: "turn_1".into(),
            sequence: 0,
        };
        enqueue_review_notification(&outbox, "C0123", "session_1", &event, "acme/widgets");
        enqueue_review_notification(&outbox, "C0123", "session_1", &event, "acme/widgets");
        assert_eq!(outbox.claim(10).len(), 1);
    }

    #[tokio::test]
    async fn dispatch_completes_delivered_rows_and_releases_failed_ones() {
        let outbox = NotificationOutbox::default();
        outbox.enqueue(Notification {
            key: "ok".into(),
            channel_id: "C-ok".into(),
            message: "delivered".into(),
            leased_until: None,
        });
        outbox.enqueue(Notification {
            key: "bad".into(),
            channel_id: "C-bad".into(),
            message: "not delivered".into(),
            leased_until: None,
        });
        let slack = RecordingSlack {
            posted: Mutex::new(Vec::new()),
            fail_channel: Some("C-bad"),
        };

        dispatch_pending_notifications(&outbox, &slack).await;

        assert_eq!(slack.posted.lock().expect("lock").len(), 1);
        // The failed row is released (not completed) so a later tick retries it.
        let retried = outbox.claim(10);
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].key, "bad");
    }

    #[test]
    fn schedule_builds_a_schedule_export() {
        assert!(matches!(
            super::notification_outbox_schedule::__adam_default(),
            Export::Schedule(_)
        ));
    }

    #[test]
    fn github_channel_declares_a_turn_completed_handler() {
        let channel = github_channel_with_review_notifications(
            Arc::new(NotificationOutbox::default()),
            "C0123ABC".to_string(),
        );
        assert!(
            channel
                .describe()
                .event_names
                .iter()
                .any(|name| name == "turn.completed")
        );
    }
}
