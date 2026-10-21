//! Receiving-runtime text streaming. Runtime/config bindings never enter serialized payloads.
use crate::{AdapterPostableMessage, BoxError, ChatResult, RawMessage, Thread};
use async_trait::async_trait;
use futures::{Stream, StreamExt};
use std::{pin::Pin, time::Duration};
pub use tokio_util::sync::CancellationToken as TextStreamCancellation;

/// Maximum accumulated UTF-8 text per stream. Overflow errors never publish a truncated answer.
pub const CHAT_STREAM_TEXT_MAX_BYTES: usize = 1024 * 1024;
pub type ChatTextStream = Pin<Box<dyn Stream<Item = Result<String, BoxError>> + Send>>;

/// Nonserialized receiving-bot, thread or per-call options. `None` inherits; `Some(None)`
/// disables the placeholder; `Some(Some(""))` intentionally posts an empty placeholder.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextStreamOptions {
    pub update_interval_ms: Option<u64>,
    pub fallback_placeholder: Option<Option<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTextStreamOptions {
    pub update_interval_ms: u64,
    pub fallback_placeholder: Option<Option<String>>,
}

/// Optional capability selected before any stream attempt. Every failure after selection is
/// terminal for this call, including ambiguous remote effects: it never triggers fallback.
#[async_trait]
pub trait ChatTextStreamer: Send + Sync {
    async fn stream_text(
        &self,
        thread_id: &str,
        input: ChatTextStream,
        options: ResolvedTextStreamOptions,
    ) -> ChatResult<RawMessage>;
}

impl Thread {
    pub async fn post_stream<S>(
        &self,
        stream: S,
        options: TextStreamOptions,
    ) -> Result<RawMessage, BoxError>
    where
        S: Stream<Item = Result<String, BoxError>> + Send + 'static,
    {
        self.post_stream_with_cancellation(stream, options, TextStreamCancellation::new())
            .await
    }

    /// Cancellation/drop stops local consumption and timers. It cannot retract a provider
    /// operation already attempted, so cancelled/failed attempts are never retried here.
    pub async fn post_stream_with_cancellation<S>(
        &self,
        stream: S,
        options: TextStreamOptions,
        cancellation: TextStreamCancellation,
    ) -> Result<RawMessage, BoxError>
    where
        S: Stream<Item = Result<String, BoxError>> + Send + 'static,
    {
        let options = self.resolve_stream_options(options)?;
        let stream = bounded(stream);
        let work = async {
            if let Some(native) = self.adapter.text_streamer() {
                return native
                    .stream_text(&self.id, stream, options)
                    .await
                    .map_err(Into::into);
            }
            fallback(self, stream, options).await
        };
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err("Chat text stream cancelled; provider effects may already have occurred".into()),
            result = work => result,
        }
    }
}

fn bounded<S>(stream: S) -> ChatTextStream
where
    S: Stream<Item = Result<String, BoxError>> + Send + 'static,
{
    Box::pin(futures::stream::try_unfold(
        (Box::pin(stream), 0usize),
        |(mut stream, used)| async move {
            let Some(part) = stream.next().await else {
                return Ok(None);
            };
            // Ready/empty iterators must remain cancellable rather than monopolize one executor turn.
            tokio::task::yield_now().await;
            let part = part?;
            if part.len() > CHAT_STREAM_TEXT_MAX_BYTES.saturating_sub(used) {
                return Err::<_, BoxError>("Chat text stream exceeds size limit".into());
            }
            let size = used + part.len();
            Ok(Some((part, (stream, size))))
        },
    ))
}

fn deadline(interval: Duration) -> Result<tokio::time::Instant, BoxError> {
    tokio::time::Instant::now()
        .checked_add(interval)
        .ok_or_else(|| "Chat streaming interval is out of range".into())
}

async fn fallback(
    thread: &Thread,
    mut stream: ChatTextStream,
    options: ResolvedTextStreamOptions,
) -> Result<RawMessage, BoxError> {
    let interval = Duration::from_millis(options.update_interval_ms);
    let mut next_edit = deadline(interval)?;
    let placeholder = options
        .fallback_placeholder
        .unwrap_or_else(|| Some("...".into()));
    let mut text = String::new();
    let mut visible = false;
    if !thread.adapter.streams_with_edits() {
        while let Some(part) = stream.next().await {
            let part = part?;
            visible |= part.chars().any(|character| !character.is_whitespace());
            text.push_str(&part);
        }
        return thread
            .post(AdapterPostableMessage::markdown(if visible {
                text
            } else {
                " ".into()
            }))
            .await;
    }
    let mut last_content = placeholder.clone().unwrap_or_default();
    let mut anchor = match placeholder {
        Some(placeholder) => Some(
            thread
                .post(AdapterPostableMessage::markdown(placeholder))
                .await?,
        ),
        None => None,
    };
    loop {
        let dirty = anchor.is_some() && visible && text != last_content;
        let tick = async {
            if dirty {
                tokio::time::sleep_until(next_edit).await;
            } else {
                futures::future::pending::<()>().await;
            }
        };
        tokio::select! {
            part = stream.next() => {
                let Some(part) = part else { break; };
                let part = part?;
                visible |= part.chars().any(|character| !character.is_whitespace());
                text.push_str(&part);
                if anchor.is_none() && visible {
                    anchor = Some(thread.post(AdapterPostableMessage::markdown(text.clone())).await?);
                    last_content = text.clone();
                    next_edit = deadline(interval)?;
                }
            }
            _ = tick => {
                let target = anchor.as_ref().expect("dirty stream has an anchor");
                edit(thread, target, &text).await?;
                last_content = text.clone();
                next_edit = deadline(interval)?;
            }
        }
    }
    let Some(anchor) = anchor else {
        return thread
            .post(AdapterPostableMessage::markdown(if visible {
                text
            } else {
                " ".into()
            }))
            .await;
    };
    if visible && text != last_content {
        edit(thread, &anchor, &text).await?;
    }
    Ok(anchor)
}

async fn edit(thread: &Thread, target: &RawMessage, text: &str) -> Result<(), BoxError> {
    // Preserve the provider's returned post target, including legitimate thread rekeying.
    let thread_id = if target.thread_id.is_empty() {
        &thread.id
    } else {
        &target.thread_id
    };
    thread
        .adapter
        .edit_message(
            thread_id,
            &target.id,
            AdapterPostableMessage::markdown(text),
        )
        .await?;
    Ok(())
}
