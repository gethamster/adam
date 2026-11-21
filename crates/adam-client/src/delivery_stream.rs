//! Stream 27 transport with complete-line cursors, independent reads, and reconnects.

use std::pin::Pin;
use std::time::Duration;

use adam_protocol::delivery::DeliveryReadError;
use adam_protocol::message::{
    EVE_SESSION_ID_HEADER, EVE_STREAM_TAIL_INDEX_HEADER, EVE_STREAM_VERSION_HEADER,
};
use adam_protocol::routes::create_eve_session_stream_route_path;
use adam_protocol::session_lines::{
    MaterializedSessionLine, SessionLineDecoder, SessionLineReader, SessionTransportRecord,
};
use futures::{Stream, StreamExt};

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::client_error::ClientError;
use crate::open_stream::{StreamReconnectPolicy, resolve_stream_reconnect_policy};
use crate::transport::{TransportError, TransportRequest};

/// Errors observing accepted work never authorize a replacement command.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryObservationError {
    #[error(transparent)]
    Projection(#[from] DeliveryReadError),
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("delivery read was aborted")]
    Aborted,
    #[error("peer did not provide session stream version 27")]
    UnsupportedPeer,
    #[error("stream response does not belong to the fixed session")]
    SessionMismatch,
    #[error("bounded session read requires a valid line tail")]
    MissingTail,
    #[error("stream disconnected before the bounded read reached its tail")]
    Disconnected,
}

/// Options for a single independent observation.
#[derive(Clone, Default)]
pub struct DeliveryReadOptions {
    pub signal: Option<CancelSignal>,
}

/// Options for reading a modern session, with a separate durable line namespace.
#[derive(Clone)]
pub struct DeliveryStreamOptions {
    pub start_index: Option<i64>,
    pub follow: bool,
    pub signal: Option<CancelSignal>,
    pub headers: Option<Vec<(String, String)>>,
    /// Disable reconnect only when the caller owns recovery.
    pub reconnect: bool,
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
    pub resolve_reconnect_policy: Option<crate::open_stream::ReconnectPolicyResolver>,
    pub resolve_headers: Option<crate::types::PerRequestHeadersResolver>,
    pub on_caught_up: Option<crate::open_stream::CaughtUpCallback>,
}

impl Default for DeliveryStreamOptions {
    fn default() -> Self {
        Self {
            start_index: None,
            follow: true,
            signal: None,
            headers: None,
            reconnect: true,
            stream_reconnect_policy: None,
            resolve_reconnect_policy: None,
            resolve_headers: None,
            on_caught_up: None,
        }
    }
}

pub type DeliveryLineStream =
    Pin<Box<dyn Stream<Item = Result<MaterializedSessionLine, DeliveryObservationError>> + Send>>;
pub type DeliveryFactStream = Pin<
    Box<
        dyn Stream<
                Item = Result<
                    adam_protocol::session_lines::SessionStreamFact,
                    DeliveryObservationError,
                >,
            > + Send,
    >,
>;

pub(crate) fn require_active(
    signal: Option<&CancelSignal>,
) -> Result<(), DeliveryObservationError> {
    if signal.is_some_and(CancelSignal::is_cancelled) {
        Err(DeliveryObservationError::Aborted)
    } else {
        Ok(())
    }
}

/// Overrides user headers case-insensitively, so profile selection cannot become ambiguous.
pub(crate) fn profile_headers(mut headers: Vec<(String, String)>) -> Vec<(String, String)> {
    headers.retain(|(name, _)| !name.eq_ignore_ascii_case(EVE_STREAM_VERSION_HEADER));
    headers.push((EVE_STREAM_VERSION_HEADER.into(), "27".into()));
    headers
}

/// Reads one source slot at a time, including unknown lines that materialize no facts.
pub(crate) fn follow_lines(
    context: SessionContext,
    session_id: String,
    start: i64,
    options: DeliveryStreamOptions,
) -> DeliveryLineStream {
    Box::pin(async_stream::try_stream! {
        require_active(options.signal.as_ref())?;
        const MAX_SAFE: i64 = 9_007_199_254_740_991;
        if !(-MAX_SAFE..=MAX_SAFE).contains(&start) {
            Err(DeliveryReadError::InvalidLine("startIndex exceeds safe integer range".into()))?;
        }
        let mut next = start;
        let mut bound: Option<i64> = None;
        let mut caught_up = false;
        let wants_tail = !options.follow || options.on_caught_up.is_some();
        let resolve_policy = || {
            let selected = if !options.reconnect { Some(StreamReconnectPolicy::Disabled) }
                else if let Some(resolve) = &options.resolve_reconnect_policy { resolve() }
                else { options.stream_reconnect_policy.clone() };
            resolve_stream_reconnect_policy(selected.as_ref(), false)
        };
        let policy = resolve_policy();
        let mut failures = 0_u64;
        let mut open_failures = 0_u64;
        let mut delay = policy.stream_idle_reconnect_policy.base_delay_ms;
        let mut open_delay = policy.stream_open_reconnect_policy.base_delay_ms;
        loop {
            let policy = resolve_policy();
            require_active(options.signal.as_ref())?;
            let mut query = vec![("startIndex", next.to_string())];
            if (wants_tail || next < 0) && bound.is_none() {
                query.push(("includeTailIndex", "1".into()));
            }
            let params: Vec<_> = query.iter().map(|(key, value)| (*key, value.as_str())).collect();
            let path = create_eve_session_stream_route_path(&session_id);
            let url = crate::url::create_client_url(&context.host, &path, Some(&params));
            let per_request = options.resolve_headers.as_ref().and_then(|resolve| resolve()).or_else(|| options.headers.clone());
            let headers = profile_headers(context.resolve_headers(per_request).await);
            require_active(options.signal.as_ref())?;
            let mut request = TransportRequest::get(url).headers(headers).redirect(context.redirect);
            if let Some(signal) = &options.signal { request = request.signal(signal.clone()); }
            let mut open_error = None;
            let response = match context.transport.send(request).await {
                Ok(response) => Some(response),
                Err(error) if error.is_stream_disconnect() => {
                    open_error = Some(DeliveryObservationError::Transport(error));
                    None
                },
                Err(error) => Err(error)?,
            };
            let mut ended = false;
            let mut leased = false;
            if let Some(response) = response {
                if !(200..300).contains(&response.status) {
                    let status = response.status;
                    let headers = response.headers.clone();
                    let text = response.text().await?;
                    let error = ClientError::new(status, text, headers);
                    let retryable = policy.retryable_error_statuses.contains(&status)
                        && !matches!(error.code.as_deref(), Some("session_version_unsupported" | "DELIVERY_PROFILE_UNSUPPORTED" | "DELIVERY_SESSION_UNSUPPORTED" | "DELIVERY_INVALID_INPUT" | "DELIVERY_NOT_AUTHORIZED"));
                    if !retryable { Err(error)?; }
                    else { open_error = Some(DeliveryObservationError::Client(error)); }
                } else {
                    open_failures = 0;
                    open_delay = policy.stream_open_reconnect_policy.base_delay_ms;
                    if response.header(EVE_STREAM_VERSION_HEADER) != Some("27") {
                        Err(DeliveryObservationError::UnsupportedPeer)?;
                    }
                    if response.header(EVE_SESSION_ID_HEADER) != Some(session_id.as_str()) {
                        Err(DeliveryObservationError::SessionMismatch)?;
                    }
                    if (wants_tail || next < 0) && bound.is_none() {
                        bound = response.header(EVE_STREAM_TAIL_INDEX_HEADER)
                            .and_then(|value| value.parse::<i64>().ok())
                            .filter(|tail| (-1..=MAX_SAFE).contains(tail));
                        let tail = bound.ok_or(DeliveryObservationError::MissingTail)?;
                        if next < 0 { next = (tail + 1 + next).max(0); }
                    }
                    if !caught_up && bound.is_some_and(|tail| next > tail) {
                        caught_up = true;
                        if let Some(callback) = &options.on_caught_up { callback(); }
                    }
                    if !options.follow && bound.is_some_and(|tail| next > tail) { return; }
                    let mut reader = SessionLineReader::new(next as u64);
                    let mut decoder = SessionLineDecoder::default();
                    let mut body = response.body;
                    loop {
                        let idle = context.sleeper.sleep(Duration::from_secs(30));
                        futures::pin_mut!(idle);
                        let chunk = if let Some(signal) = &options.signal {
                            let next = tokio::select! {
                                biased;
                                _ = signal.cancelled() => Err(DeliveryObservationError::Aborted),
                                chunk = body.next() => Ok(chunk),
                                _ = &mut idle => break,
                            };
                            next?
                        } else {
                            tokio::select! {
                                biased;
                                chunk = body.next() => chunk,
                                _ = &mut idle => break,
                            }
                        };
                        let Some(chunk) = chunk else { break; };
                        let bytes = match chunk {
                            Ok(bytes) => bytes,
                            Err(error) if error.is_stream_disconnect() => break,
                            Err(error) => Err(error)?,
                        };
                        for value in decoder.push(&bytes)? {
                            let read = reader.read(value)?;
                            next = i64::try_from(read.next_line).map_err(|_| DeliveryReadError::InvalidLine("line cursor overflow".into()))?;
                            if read.line.is_some() {
                                failures = 0;
                                delay = policy.stream_idle_reconnect_policy.base_delay_ms;
                            }
                            match &read.transport {
                                Some(SessionTransportRecord::LeaseEnded) => leased = true,
                                Some(SessionTransportRecord::StreamEnded) => ended = true,
                                _ => {}
                            }
                            yield read;
                            if !caught_up && bound.is_some_and(|tail| next > tail) {
                                caught_up = true;
                                if let Some(callback) = &options.on_caught_up { callback(); }
                            }
                            if !options.follow && bound.is_some_and(|tail| next > tail) { return; }
                            if ended || leased { break; }
                        }
                        if ended || leased { break; }
                    }
                    // A transport can cut through a line. Its partial bytes have no coverage;
                    // discard them and reopen at the last complete source slot.
                }
            }
            require_active(options.signal.as_ref())?;
            if ended { return; }
            let policy = resolve_policy();
            if policy.stream_idle_reconnect_policy.max_attempts == 0 && open_error.is_none() { return; }
            if leased { continue; }
            let (wait_ms, opening) = if let Some(error) = open_error {
                open_failures += 1;
                if open_failures >= policy.stream_open_reconnect_policy.max_attempts { Err(error)?; }
                (open_delay, true)
            } else {
                if policy.stream_idle_reconnect_policy.max_attempts == 0 { return; }
                failures += 1;
                if failures >= policy.stream_idle_reconnect_policy.max_attempts {
                    Err(DeliveryObservationError::Disconnected)?;
                }
                (delay, false)
            };
            let sleep = context.sleeper.sleep(Duration::from_millis(wait_ms));
            futures::pin_mut!(sleep);
            if let Some(signal) = &options.signal {
                let completed = tokio::select! {
                    _ = signal.cancelled() => Err(DeliveryObservationError::Aborted),
                    _ = &mut sleep => Ok(()),
                };
                completed?;
            } else { sleep.await; }
            if opening { open_delay = open_delay.saturating_mul(2).min(policy.stream_open_reconnect_policy.max_delay_ms); }
            else { delay = delay.saturating_mul(2).min(policy.stream_idle_reconnect_policy.max_delay_ms); }
        }
    })
}
