//! Stops consuming a stream as soon as a failure token cancels
//! (`harness/interruptible-stream.ts`).

use adam_definitions::context::CancelToken;
use futures::Stream;
use futures::StreamExt;

use crate::error::HarnessError;

/// Yields items until the stream ends or `failure` cancels, including while the underlying
/// stream is stalled.
pub fn interrupt_stream_on_failure<T, S>(
    mut stream: S,
    failure: CancelToken,
    on_failure: impl Fn() -> HarnessError + Send + 'static,
) -> impl Stream<Item = Result<T, HarnessError>> + Send
where
    T: Send + 'static,
    S: Stream<Item = Result<T, HarnessError>> + Send + Unpin + 'static,
{
    async_stream::stream! {
        loop {
            if failure.is_cancelled() {
                yield Err(on_failure());
                return;
            }
            let next = tokio::select! {
                biased;
                _ = failure.cancelled() => {
                    yield Err(on_failure());
                    return;
                }
                next = stream.next() => next,
            };
            match next {
                None => return,
                Some(item) => yield item,
            }
        }
    }
}
