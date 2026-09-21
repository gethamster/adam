//! Thread-context loading for Slack turns (`public/channels/slack/thread.ts`).

use std::sync::Arc;

use crate::api::{SlackThread, SlackThreadMessage};

/// Boundary for [`load_thread_context_messages`] (`ThreadContextSince`).
///
/// [`ThreadContextSince::ThreadRoot`] returns all prior thread messages;
/// [`ThreadContextSince::LastAgentReply`] returns only messages after the last agent-authored
/// reply; [`ThreadContextSince::Predicate`] returns only messages after the last one it matches.
#[derive(Clone, Default)]
pub enum ThreadContextSince {
    /// `"thread-root"`.
    #[default]
    ThreadRoot,
    /// `"last-agent-reply"`.
    LastAgentReply,
    /// A custom boundary predicate.
    Predicate(Arc<dyn Fn(&SlackThreadMessage) -> bool + Send + Sync>),
}

impl std::fmt::Debug for ThreadContextSince {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ThreadContextSince::ThreadRoot => write!(f, "ThreadContextSince::ThreadRoot"),
            ThreadContextSince::LastAgentReply => write!(f, "ThreadContextSince::LastAgentReply"),
            ThreadContextSince::Predicate(_) => write!(f, "ThreadContextSince::Predicate(..)"),
        }
    }
}

/// Options for [`load_thread_context_messages`] (`LoadThreadContextMessagesOptions`).
#[derive(Clone, Debug, Default)]
pub struct LoadThreadContextMessagesOptions {
    /// Boundary for returned context messages. Defaults to [`ThreadContextSince::ThreadRoot`].
    ///
    /// Use [`ThreadContextSince::LastAgentReply`] to include only user/thread messages since the
    /// last agent-authored Slack reply. Pass [`ThreadContextSince::Predicate`] for custom
    /// boundaries, such as "since the last message that mentioned a particular user".
    pub since: Option<ThreadContextSince>,
}

/// The triggering message's identity, as read by [`load_thread_context_messages`]
/// (the inline object type eve passes as its second argument).
pub struct ThreadContextTriggerMessage<'a> {
    pub thread_ts: &'a str,
    pub ts: &'a str,
}

/// Loads messages that are useful as background context for the current Slack thread turn
/// (`loadThreadContextMessages`).
///
/// Returns an empty array when `message` is the thread root. For thread replies, reuses already
/// loaded thread messages or refreshes the bound Slack thread, then returns messages before the
/// triggering message, filtered by `options`. Formatting and model-message role choice stay with
/// the caller.
pub async fn load_thread_context_messages(
    thread: &SlackThread,
    message: ThreadContextTriggerMessage<'_>,
    options: &LoadThreadContextMessagesOptions,
) -> Vec<SlackThreadMessage> {
    if is_thread_root_message(&message) {
        return Vec::new();
    }

    let mut recent_messages = thread.recent_messages();
    if recent_messages.is_empty() {
        thread.refresh().await;
        recent_messages = thread.recent_messages();
    }

    let current_index = recent_messages
        .iter()
        .position(|entry| entry.ts == message.ts);
    let candidate_messages: &[SlackThreadMessage] = match current_index {
        None => &recent_messages,
        Some(index) => &recent_messages[..index],
    };
    let prior_messages: Vec<SlackThreadMessage> = candidate_messages
        .iter()
        .filter(|entry| entry.thread_ts == message.thread_ts && entry.ts != message.ts)
        .cloned()
        .collect();

    apply_since_boundary(prior_messages, options.since.as_ref())
}

fn is_thread_root_message(message: &ThreadContextTriggerMessage<'_>) -> bool {
    message.thread_ts == message.ts
}

fn find_last_index<T>(items: &[T], predicate: impl Fn(&T) -> bool) -> Option<usize> {
    items.iter().rposition(predicate)
}

fn apply_since_boundary(
    messages: Vec<SlackThreadMessage>,
    since: Option<&ThreadContextSince>,
) -> Vec<SlackThreadMessage> {
    match since.unwrap_or(&ThreadContextSince::ThreadRoot) {
        ThreadContextSince::ThreadRoot => messages,
        ThreadContextSince::LastAgentReply => {
            let last_agent_reply_index = find_last_index(&messages, |entry| entry.is_me);
            match last_agent_reply_index {
                None => messages,
                Some(index) => messages[index + 1..].to_vec(),
            }
        }
        ThreadContextSince::Predicate(predicate) => {
            let last_matching_index = find_last_index(&messages, |entry| predicate(entry));
            match last_matching_index {
                None => messages,
                Some(index) => messages[index + 1..].to_vec(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{SlackBindingInput, SlackTransport, build_slack_binding};
    use adam_protocol::JsonObject;
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn thread_message(thread_ts: &str, ts: &str, text: &str, is_me: bool) -> SlackThreadMessage {
        SlackThreadMessage {
            text: text.to_string(),
            markdown: text.to_string(),
            // The fetched `SlackThread::refresh()` computes `is_me` itself by matching the
            // message author against the binding's bot user id (see `parse_thread_message` in
            // `api.rs`), rather than trusting a wire field — Slack's `conversations.replies`
            // carries no such flag. `thread_with_replies` below wires the binding's
            // `bot_user_id` to `"U_BOT"`, so this helper picks the author id that will make the
            // refreshed message's computed `is_me` match the caller's intent.
            user: Some(if is_me { "U_BOT" } else { "U01" }.to_string()),
            bot_id: None,
            ts: ts.to_string(),
            thread_ts: thread_ts.to_string(),
            is_me,
            raw: JsonObject::new(),
        }
    }

    /// Builds a `SlackThread` whose `refresh()` fetches `conversations.replies` from a wiremock
    /// server, so `recentMessages` starts empty and refresh is directly observable — eve's test
    /// doubles inject `recentMessages` / `refresh` directly, which the Rust `SlackThread` does not
    /// allow from outside the crate. The binding's bot user id is `"U_BOT"`, matching
    /// [`thread_message`]'s convention for authoring an agent-side (`is_me: true`) message.
    async fn thread_with_replies(
        thread_ts: &str,
        replies: &[SlackThreadMessage],
    ) -> (MockServer, SlackThread) {
        let server = MockServer::start().await;
        let messages: Vec<serde_json::Value> = replies
            .iter()
            .map(|message| {
                let mut object = JsonObject::new();
                object.insert("type".to_string(), json!("message"));
                object.insert("ts".to_string(), json!(message.ts));
                object.insert("thread_ts".to_string(), json!(message.thread_ts));
                object.insert("text".to_string(), json!(message.text));
                if let Some(user) = &message.user {
                    object.insert("user".to_string(), json!(user));
                }
                serde_json::Value::Object(object)
            })
            .collect();
        Mock::given(method("POST"))
            .and(path("/conversations.replies"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"ok": true, "messages": messages})),
            )
            .mount(&server)
            .await;

        let transport = SlackTransport::default().with_base_url(server.uri());
        let binding = build_slack_binding(SlackBindingInput {
            bot_token: Some("xoxb-test".into()),
            bot_user_id: Some("U_BOT".to_string()),
            channel_id: "C01".to_string(),
            thread_ts: thread_ts.to_string(),
            transport,
            ..Default::default()
        });
        (server, binding.thread)
    }

    #[tokio::test]
    async fn returns_an_empty_array_without_refreshing_when_the_message_is_the_thread_root() {
        let (_server, thread) = thread_with_replies(
            "1700000000.000001",
            &[thread_message(
                "1700000000.000001",
                "1700000000.000001",
                "root",
                false,
            )],
        )
        .await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000001",
            },
            &LoadThreadContextMessagesOptions::default(),
        )
        .await;
        assert_eq!(result, Vec::new());
        // Must not have refreshed: recentMessages stays empty.
        assert!(thread.recent_messages().is_empty());
    }

    #[tokio::test]
    async fn refreshes_thread_replies_and_returns_prior_messages_by_default() {
        let messages = vec![
            thread_message("1700000000.000001", "1700000000.000001", "root", false),
            thread_message("1700000000.000001", "1700000000.000002", "prior", false),
            thread_message("1700000000.000001", "1700000000.000003", "current", false),
            thread_message("1700000000.000001", "1700000000.000004", "after", false),
            thread_message("1700000000.000009", "1700000000.000010", "wrong", false),
        ];
        let (_server, thread) = thread_with_replies("1700000000.000001", &messages).await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000003",
            },
            &LoadThreadContextMessagesOptions::default(),
        )
        .await;
        assert_eq!(
            result.iter().map(|m| m.text.clone()).collect::<Vec<_>>(),
            vec!["root".to_string(), "prior".to_string(),]
        );
    }

    #[tokio::test]
    async fn reuses_messages_already_loaded_by_another_thread_helper() {
        let messages = vec![
            thread_message("1700000000.000001", "1700000000.000001", "root", false),
            thread_message("1700000000.000001", "1700000000.000002", "prior", false),
            thread_message("1700000000.000001", "1700000000.000003", "current", false),
        ];
        let (server, thread) = thread_with_replies("1700000000.000001", &messages).await;
        // Pre-populate recentMessages via one refresh, then assert a second
        // `load_thread_context_messages` call does not hit the network again.
        thread.refresh().await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000003",
            },
            &LoadThreadContextMessagesOptions::default(),
        )
        .await;
        assert_eq!(
            result.iter().map(|m| m.text.clone()).collect::<Vec<_>>(),
            vec!["root".to_string(), "prior".to_string(),]
        );
        // conversations.replies was mounted with no expectation limit; verifying call count stays
        // at 1 shows the second load did not refresh again.
        assert_eq!(
            server
                .received_requests()
                .await
                .expect("mock server tracks requests")
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn with_since_last_agent_reply_returns_only_messages_after_the_last_agent_reply() {
        let messages = vec![
            thread_message("1700000000.000001", "1700000000.000001", "root", false),
            thread_message(
                "1700000000.000001",
                "1700000000.000002",
                "agent reply",
                true,
            ),
            thread_message("1700000000.000001", "1700000000.000003", "new info", false),
            thread_message("1700000000.000001", "1700000000.000004", "current", false),
        ];
        let (_server, thread) = thread_with_replies("1700000000.000001", &messages).await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000004",
            },
            &LoadThreadContextMessagesOptions {
                since: Some(ThreadContextSince::LastAgentReply),
            },
        )
        .await;
        assert_eq!(
            result.iter().map(|m| m.text.clone()).collect::<Vec<_>>(),
            vec!["new info".to_string()]
        );
    }

    #[tokio::test]
    async fn with_a_since_predicate_returns_only_messages_after_the_custom_boundary() {
        let messages = vec![
            thread_message("1700000000.000001", "1700000000.000001", "root", false),
            thread_message("1700000000.000001", "1700000000.000002", "boundary", false),
            thread_message("1700000000.000001", "1700000000.000003", "new info", false),
            thread_message("1700000000.000001", "1700000000.000004", "current", false),
        ];
        let (_server, thread) = thread_with_replies("1700000000.000001", &messages).await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000004",
            },
            &LoadThreadContextMessagesOptions {
                since: Some(ThreadContextSince::Predicate(Arc::new(|entry| {
                    entry.text == "boundary"
                }))),
            },
        )
        .await;
        assert_eq!(
            result.iter().map(|m| m.text.clone()).collect::<Vec<_>>(),
            vec!["new info".to_string()]
        );
    }

    #[tokio::test]
    async fn with_a_since_predicate_returns_all_prior_messages_when_no_message_matches() {
        let messages = vec![
            thread_message("1700000000.000001", "1700000000.000001", "root", false),
            thread_message("1700000000.000001", "1700000000.000002", "prior", false),
            thread_message("1700000000.000001", "1700000000.000003", "current", false),
        ];
        let (_server, thread) = thread_with_replies("1700000000.000001", &messages).await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000003",
            },
            &LoadThreadContextMessagesOptions {
                since: Some(ThreadContextSince::Predicate(Arc::new(|entry| entry.is_me))),
            },
        )
        .await;
        assert_eq!(
            result.iter().map(|m| m.text.clone()).collect::<Vec<_>>(),
            vec!["root".to_string(), "prior".to_string()]
        );
    }

    #[tokio::test]
    async fn with_a_since_predicate_uses_the_last_matching_message_as_the_boundary() {
        let messages = vec![
            thread_message(
                "1700000000.000001",
                "1700000000.000001",
                "first boundary",
                true,
            ),
            thread_message("1700000000.000001", "1700000000.000002", "older", false),
            thread_message(
                "1700000000.000001",
                "1700000000.000003",
                "last boundary",
                true,
            ),
            thread_message("1700000000.000001", "1700000000.000004", "new info", false),
            thread_message("1700000000.000001", "1700000000.000005", "current", false),
        ];
        let (_server, thread) = thread_with_replies("1700000000.000001", &messages).await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000005",
            },
            &LoadThreadContextMessagesOptions {
                since: Some(ThreadContextSince::Predicate(Arc::new(|entry| entry.is_me))),
            },
        )
        .await;
        assert_eq!(
            result.iter().map(|m| m.text.clone()).collect::<Vec<_>>(),
            vec!["new info".to_string()]
        );
    }

    #[tokio::test]
    async fn with_a_since_predicate_returns_an_empty_array_when_the_last_match_is_adjacent() {
        let messages = vec![
            thread_message("1700000000.000001", "1700000000.000001", "root", false),
            thread_message("1700000000.000001", "1700000000.000002", "boundary", true),
            thread_message("1700000000.000001", "1700000000.000003", "current", false),
        ];
        let (_server, thread) = thread_with_replies("1700000000.000001", &messages).await;

        let result = load_thread_context_messages(
            &thread,
            ThreadContextTriggerMessage {
                thread_ts: "1700000000.000001",
                ts: "1700000000.000003",
            },
            &LoadThreadContextMessagesOptions {
                since: Some(ThreadContextSince::Predicate(Arc::new(|entry| entry.is_me))),
            },
        )
        .await;
        assert_eq!(result, Vec::new());
    }
}
