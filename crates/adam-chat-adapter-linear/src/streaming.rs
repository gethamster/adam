use crate::{LinearAdapter, LinearError, LinearThreadId, types::chat_error};
use adam_chat_adapter::{
    AdapterPostableMessage, CHAT_STREAM_TEXT_MAX_BYTES, ChatResult, ChatTextStream,
    ChatTextStreamer, RawMessage, ResolvedTextStreamOptions,
};
use async_trait::async_trait;
use futures::StreamExt;

#[async_trait]
impl ChatTextStreamer for LinearAdapter {
    async fn stream_text(
        &self,
        thread_id: &str,
        mut input: ChatTextStream,
        options: ResolvedTextStreamOptions,
    ) -> ChatResult<RawMessage> {
        let thread = LinearThreadId::parse(thread_id).map_err(chat_error)?;
        let interval = std::time::Duration::from_millis(options.update_interval_ms);
        let next = || {
            tokio::time::Instant::now()
                .checked_add(interval)
                .ok_or_else(|| {
                    chat_error(LinearError::Validation(
                        "Linear streaming interval is invalid",
                    ))
                })
        };
        let mut deadline = next()?;
        let mut text = String::new();
        let mut published = String::new();
        let mut anchor = None;
        // Agent activities are append-only; publish their completed response exactly once.
        if thread.session_id.is_none()
            && let Some(placeholder) = options
                .fallback_placeholder
                .unwrap_or_else(|| Some("...".into()))
        {
            anchor = Some(
                self.post(thread_id, AdapterPostableMessage::markdown(&placeholder))
                    .await
                    .map_err(chat_error)?,
            );
            published = placeholder;
        }
        loop {
            let dirty = anchor.is_some() && !text.trim().is_empty() && text != published;
            tokio::select! {
                chunk = input.next() => {
                    let Some(chunk) = chunk else {break};
                    let chunk = chunk.map_err(adam_chat_adapter::ChatAdapterError::Other)?;
                    if chunk.len() > CHAT_STREAM_TEXT_MAX_BYTES.saturating_sub(text.len()) { return Err(chat_error(LinearError::Validation("Linear text stream exceeds size limit"))); }
                    text.push_str(&chunk);
                    if anchor.is_none() && thread.session_id.is_none() && !text.trim().is_empty() {
                        anchor = Some(self.post(thread_id,AdapterPostableMessage::markdown(&text)).await.map_err(chat_error)?);
                        published = text.clone();
                        deadline = next()?;
                    }
                }
                _ = tokio::time::sleep_until(deadline), if dirty => {
                    let target = anchor.as_ref().expect("dirty stream owns an anchor");
                    self.update_comment(&target.thread_id,&target.id,AdapterPostableMessage::markdown(&text)).await.map_err(chat_error)?;
                    published = text.clone();
                    deadline = next()?;
                }
            }
        }
        let text = if text.trim().is_empty() {
            " ".into()
        } else {
            text
        };
        if let Some(anchor) = anchor {
            if text != published {
                self.update_comment(
                    &anchor.thread_id,
                    &anchor.id,
                    AdapterPostableMessage::markdown(text),
                )
                .await
                .map_err(chat_error)?;
            }
            Ok(anchor)
        } else {
            self.post(thread_id, AdapterPostableMessage::markdown(text))
                .await
                .map_err(chat_error)
        }
    }
}
