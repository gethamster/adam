//! Typed history access retaining the bound Slack installation, credentials and app identity.
use super::*;
#[derive(Clone, Debug)]
pub struct SlackThreadHistoryPage {
    pub messages: Vec<SlackThreadMessage>,
    pub next_cursor: Option<String>,
}
impl SlackThread {
    /// Returns newest replies before an exclusive timestamp, without replacing the recent-message cache.
    pub async fn history_before(
        &self,
        before: Option<&str>,
        limit: u32,
    ) -> Result<SlackThreadHistoryPage, BoxError> {
        let thread_ts = self.inner.state.lock().thread_ts.clone();
        if self.inner.channel_id.is_empty() || thread_ts.is_empty() {
            return Err("Slack thread is missing its channel or root timestamp.".into());
        }
        let page = fetch_slack_thread_replies_before(
            &SlackThreadRepliesOptions {
                api: self.inner.api_options(),
                channel: self.inner.channel_id.clone(),
                ts: thread_ts.clone(),
                limit,
            },
            before,
        )
        .await?;
        Ok(SlackThreadHistoryPage {
            messages: page
                .messages
                .into_iter()
                .map(|raw| parse_thread_message(raw, &thread_ts, &self.inner.app_identity))
                .collect(),
            next_cursor: page.next_cursor,
        })
    }
}

impl SlackThread {
    /// Reads one oldest-first native Slack page, preserving this handle's credentials and scope.
    pub async fn history_forward(
        &self,
        cursor: Option<&str>,
        limit: u32,
    ) -> Result<SlackThreadHistoryPage, BoxError> {
        let thread_ts = self.inner.state.lock().thread_ts.clone();
        if self.inner.channel_id.is_empty() || thread_ts.is_empty() {
            return Err("Slack thread is missing its channel or root timestamp.".into());
        }
        let page = crate::chat_adapter_slack::api::fetch_slack_thread_replies_forward(
            &SlackThreadRepliesOptions {
                api: self.inner.api_options(),
                channel: self.inner.channel_id.clone(),
                ts: thread_ts.clone(),
                limit,
            },
            cursor,
        )
        .await?;
        Ok(SlackThreadHistoryPage {
            messages: page
                .messages
                .into_iter()
                .map(|raw| parse_thread_message(raw, &thread_ts, &self.inner.app_identity))
                .collect(),
            next_cursor: page.next_cursor,
        })
    }
}
