//! Native delivery commands and independently readable accepted work.

use adam_protocol::{
    AcceptedDeliveryReceipt, ChannelDeliveryMetadata, DeliveryReceipt, SendCommand,
    SessionAuthContext,
};
use bytes::Bytes;
use futures::stream::BoxStream;

use crate::BoxError;

/// One physical stored stream-27 line per chunk, without transport notifications.
pub type SessionLineStream = BoxStream<'static, Result<Bytes, BoxError>>;

/// Read offset in the modern physical-line namespace, independent of legacy event cursors.
#[derive(Clone, Debug, Default)]
pub struct SessionLineReadOptions {
    pub start_index: Option<i64>,
}

/// Acceptance identity and its separate optional native inbox acknowledgement.
#[derive(Clone, Debug)]
pub struct AcceptedCommand {
    pub receipt: DeliveryReceipt,
    pub acknowledgement: Option<AcceptedDeliveryReceipt>,
}

/// The exact active-turn selector; explicit no-turn cannot be promoted to current-turn.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum CancelTarget {
    #[default]
    Current,
    Exact(String),
    NoTurn,
}

/// Controls have their own delivery outcome, independent of business reply output.
#[derive(Clone, Debug)]
pub enum DeliveryControl {
    Cancel {
        target: CancelTarget,
        task_id: Option<String>,
        tasks: Option<bool>,
    },
    Clear,
    Compact,
    End {
        reason: Option<String>,
    },
}

/// Typed ingress; native source binding and authorization remain the runtime's responsibility.
#[derive(Clone, Debug)]
pub enum DeliveryCommand {
    Send(SendCommand),
    Respond(SendCommand),
    Control {
        action: DeliveryControl,
        auth: Option<Option<SessionAuthContext>>,
        idempotency_key: Option<String>,
        delivery_id: Option<String>,
        delivery: Option<ChannelDeliveryMetadata>,
    },
}

/// Unsupported observations never imply rejection of a previously accepted command.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryRuntimeError {
    #[error("runtime does not support delivery publication")]
    UnsupportedProfile,
    #[error("session has no registered delivery publication baseline")]
    UnsupportedSession,
}

pub use adam_definitions::delivery::{Delivery, DeliveryReadOptions};

/// Optional native caller identity and stable key for a control command.
#[derive(Clone, Debug, Default)]
pub struct DeliveryControlOptions {
    pub auth: Option<Option<SessionAuthContext>>,
    pub idempotency_key: Option<String>,
    pub delivery_id: Option<String>,
}

#[derive(Debug, thiserror::Error)]
#[error("delivery observation was aborted")]
pub struct DeliveryObservationAborted;

/// Accepted in-process work with reusable, independent receipt-bound readers.
#[derive(Clone)]
struct RuntimeDelivery {
    accepted: AcceptedCommand,
    runtime: crate::runtime::SharedRuntime,
}

impl RuntimeDelivery {
    pub fn receipt(&self) -> &DeliveryReceipt {
        &self.accepted.receipt
    }
    pub fn acknowledgement(&self) -> Option<&AcceptedDeliveryReceipt> {
        self.accepted.acknowledgement.as_ref()
    }

    fn lines(
        &self,
        options: DeliveryReadOptions,
    ) -> BoxStream<'static, Result<adam_protocol::MaterializedSessionLine, BoxError>> {
        use futures::{StreamExt, TryStreamExt};
        let runtime = self.runtime.clone();
        let session_id = self.receipt().session_id.clone();
        let signal = options.signal;
        let opening_signal = signal.clone();
        let opening = futures::stream::once(async move {
            let read = runtime.get_session_lines(
                &session_id,
                SessionLineReadOptions {
                    start_index: Some(0),
                },
            );
            if let Some(signal) = opening_signal {
                tokio::select! {
                    biased;
                    _ = signal.cancelled() => Err(Box::new(DeliveryObservationAborted) as BoxError),
                    source = read => source,
                }
            } else {
                read.await
            }
        });
        let source = opening.try_flatten().boxed();
        Box::pin(futures::stream::try_unfold(
            (source, adam_protocol::SessionLineReader::new(0), signal),
            |(mut source, mut reader, signal)| async move {
                let next = if let Some(signal) = &signal {
                    tokio::select! {
                        biased;
                        _ = signal.cancelled() => return Err(Box::new(DeliveryObservationAborted) as BoxError),
                        next = source.next() => next,
                    }
                } else {
                    source.next().await
                };
                let Some(chunk) = next else {
                    return Ok(None);
                };
                let chunk = chunk?;
                if chunk.len() > adam_protocol::session_lines::MAX_SESSION_LINE_BYTES {
                    return Err(adam_protocol::DeliveryReadError::LineTooLarge {
                        bytes: chunk.len(),
                        limit: adam_protocol::session_lines::MAX_SESSION_LINE_BYTES,
                    }
                    .into());
                }
                // The raw source guarantees one physical slot. Malformed data still occupies it.
                let value =
                    serde_json::from_slice(&chunk).unwrap_or(adam_protocol::JsonValue::Null);
                let line = reader.read(value)?;
                Ok(Some((line, (source, reader, signal))))
            },
        ))
    }

    /// Reads through the settlement's entire commit, including later facts on that line.
    pub fn stream(
        &self,
        options: DeliveryReadOptions,
    ) -> BoxStream<'static, Result<adam_protocol::SessionStreamFact, BoxError>> {
        use futures::StreamExt;
        let signal = options.signal.clone();
        let source = self.lines(options);
        let segment = adam_protocol::DeliverySegment::new(self.receipt().clone());
        Box::pin(futures::stream::try_unfold(
            (
                source,
                segment,
                std::collections::VecDeque::new(),
                false,
                signal,
            ),
            |(mut source, mut segment, mut pending, mut done, signal)| async move {
                loop {
                    if signal
                        .as_ref()
                        .is_some_and(adam_definitions::CancelToken::is_cancelled)
                    {
                        return Err(Box::new(DeliveryObservationAborted) as BoxError);
                    }
                    if let Some(fact) = pending.pop_front() {
                        return Ok::<_, BoxError>(Some((
                            fact,
                            (source, segment, pending, done, signal),
                        )));
                    }
                    if done {
                        return Ok(None);
                    }
                    let Some(read) = source.next().await else {
                        segment.finish()?;
                        return Ok(None);
                    };
                    let read = read?;
                    if let (Some(position), Some(line)) = (read.line, read.stored.as_ref()) {
                        if segment.observe_line(position, line)?.is_some() {
                            pending.extend(read.facts);
                        }
                        done = segment.is_complete();
                    }
                }
            },
        ))
    }

    /// Projects this delivery's owning turn while preserving missing versus null output.
    pub async fn result<T: serde::de::DeserializeOwned>(
        &self,
        options: DeliveryReadOptions,
    ) -> Result<adam_protocol::DeliveryResult<T>, BoxError> {
        use futures::StreamExt;
        let mut source = self.lines(options);
        let mut projection =
            adam_protocol::DeliveryProjection::new(self.receipt().session_id.clone());
        let mut segment = adam_protocol::DeliverySegment::new(self.receipt().clone());
        while let Some(read) = source.next().await {
            let read = read?;
            projection.apply_read(&read)?;
            if let (Some(position), Some(line)) = (read.line, read.stored.as_ref()) {
                segment.observe_line(position, line)?;
                if segment.is_complete() {
                    return projection.result(self.receipt()).map_err(Into::into);
                }
            }
        }
        segment.finish()?;
        Err(adam_protocol::DeliveryReadError::Incomplete.into())
    }
}

/// Builds the native handle after the runtime has accepted the command and issued its receipt.
pub fn create_delivery(
    accepted: AcceptedCommand,
    runtime: crate::runtime::SharedRuntime,
) -> Result<Delivery, BoxError> {
    Delivery::from_backend(std::sync::Arc::new(RuntimeDelivery { accepted, runtime }))
}

impl adam_definitions::delivery::DeliveryBackend for RuntimeDelivery {
    fn receipt(&self) -> &DeliveryReceipt {
        RuntimeDelivery::receipt(self)
    }
    fn acknowledgement(&self) -> Option<&AcceptedDeliveryReceipt> {
        RuntimeDelivery::acknowledgement(self)
    }
    fn stream(
        &self,
        options: DeliveryReadOptions,
    ) -> BoxStream<'static, Result<adam_protocol::SessionStreamFact, BoxError>> {
        RuntimeDelivery::stream(self, options)
    }
    fn result(
        &self,
        options: DeliveryReadOptions,
    ) -> crate::BoxFuture<
        '_,
        Result<adam_protocol::DeliveryResult<adam_protocol::JsonValue>, BoxError>,
    > {
        Box::pin(RuntimeDelivery::result::<adam_protocol::JsonValue>(
            self, options,
        ))
    }
}

#[cfg(test)]
mod history_reader_tests;
