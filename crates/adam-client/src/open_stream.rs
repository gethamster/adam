//! Opens and follows one session's durable event stream, transparently reconnecting with
//! eve's exact retry/backoff/lease policy (`client/open-stream.ts`).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use adam_protocol::message::{
    EVE_STREAM_CONTROL_VERSION_QUERY, EVE_STREAM_TAIL_INDEX_HEADER, EVE_STREAM_VERSION_HEADER,
    StreamEvent,
};
use adam_protocol::stream_version::{StreamVersionError, read_message_stream_version};
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};

use crate::cancel::CancelSignal;
use crate::client_error::ClientError;
use crate::clock::Sleeper;
use crate::ndjson::{NdjsonItem, NdjsonOptions, read_ndjson_stream};
use crate::transport::{ByteStream, HttpTransport, RedirectPolicy, TransportRequest};

/// The idle read timeout eve's client applies by default (`client/open-stream.ts`).
pub const DEFAULT_STREAM_READ_IDLE_TIMEOUT_MS: u64 = 15_000;

/// Retry and backoff settings for one kind of stream reconnection.
#[derive(Clone, Copy, Debug, Default)]
pub struct StreamReconnectRetryPolicy {
    pub base_delay_ms: Option<u64>,
    pub max_attempts: Option<u64>,
    pub max_delay_ms: Option<u64>,
}

/// Configurable policy used when automatic stream reconnection is enabled.
#[derive(Clone, Debug, Default)]
pub struct ResolvedStreamReconnectPolicyOptions {
    pub stream_open_reconnect_policy: Option<StreamReconnectRetryPolicy>,
    pub stream_idle_reconnect_policy: Option<StreamReconnectRetryPolicy>,
    pub retryable_error_statuses: Option<Vec<u16>>,
}

/// Automatic stream reconnection configuration (`{ reconnect: false }` disables it entirely).
#[derive(Clone, Debug)]
pub enum StreamReconnectPolicy {
    Configured(ResolvedStreamReconnectPolicyOptions),
    Disabled,
}

impl Default for StreamReconnectPolicy {
    fn default() -> Self {
        StreamReconnectPolicy::Configured(ResolvedStreamReconnectPolicyOptions::default())
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RetryPolicy {
    pub(crate) base_delay_ms: u64,
    pub(crate) max_attempts: u64,
    pub(crate) max_delay_ms: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct Resolved {
    pub(crate) retryable_error_statuses: HashSet<u16>,
    pub(crate) stream_idle_reconnect_policy: RetryPolicy,
    pub(crate) stream_open_reconnect_policy: RetryPolicy,
}

fn default_resolved() -> Resolved {
    Resolved {
        retryable_error_statuses: [404u16, 409, 425, 500, 502, 503, 504].into_iter().collect(),
        stream_idle_reconnect_policy: RetryPolicy {
            base_delay_ms: 250,
            max_attempts: 5,
            max_delay_ms: 4_000,
        },
        stream_open_reconnect_policy: RetryPolicy {
            base_delay_ms: 250,
            max_attempts: 12,
            max_delay_ms: 5_000,
        },
    }
}

fn no_reconnect_resolved() -> Resolved {
    let mut resolved = default_resolved();
    resolved.stream_idle_reconnect_policy.max_attempts = 0;
    resolved.stream_open_reconnect_policy.max_attempts = 1;
    resolved
}

fn resolve_retry_policy(
    policy: Option<StreamReconnectRetryPolicy>,
    defaults: RetryPolicy,
) -> RetryPolicy {
    let policy = policy.unwrap_or_default();
    RetryPolicy {
        base_delay_ms: policy.base_delay_ms.unwrap_or(defaults.base_delay_ms),
        max_attempts: policy.max_attempts.unwrap_or(defaults.max_attempts),
        max_delay_ms: policy.max_delay_ms.unwrap_or(defaults.max_delay_ms),
    }
}

pub(crate) fn resolve_stream_reconnect_policy(
    policy: Option<&StreamReconnectPolicy>,
    keep_alive: bool,
) -> Resolved {
    match policy {
        Some(StreamReconnectPolicy::Disabled) => no_reconnect_resolved(),
        None => {
            let mut resolved = default_resolved();
            if keep_alive {
                resolved.stream_idle_reconnect_policy.max_attempts = u64::MAX;
            }
            resolved
        }
        Some(StreamReconnectPolicy::Configured(configured)) => {
            let defaults = default_resolved();
            let mut idle_defaults = defaults.stream_idle_reconnect_policy;
            if keep_alive {
                idle_defaults.max_attempts = u64::MAX;
            }
            Resolved {
                retryable_error_statuses: configured
                    .retryable_error_statuses
                    .clone()
                    .map(|v| v.into_iter().collect())
                    .unwrap_or_else(|| defaults.retryable_error_statuses.clone()),
                stream_idle_reconnect_policy: resolve_retry_policy(
                    configured.stream_idle_reconnect_policy,
                    idle_defaults,
                ),
                stream_open_reconnect_policy: resolve_retry_policy(
                    configured.stream_open_reconnect_policy,
                    defaults.stream_open_reconnect_policy,
                ),
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OpenStreamError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    StreamVersion(#[from] StreamVersionError),
    #[error("request was aborted")]
    Aborted,
    #[error(
        "stream({{ follow: false }}) requires the server to report the {EVE_STREAM_TAIL_INDEX_HEADER} header. The agent may be running an older eve version."
    )]
    MissingTailIndex,
    #[error(
        "stream({{ follow: false }}) requires a nonnegative startIndex; a tail-relative cursor cannot be bounded."
    )]
    NegativeStartIndexWithoutFollow,
    #[error("{0}")]
    Other(String),
}

pub type HeaderResolver = Arc<dyn Fn() -> BoxFuture<'static, Vec<(String, String)>> + Send + Sync>;
pub type ReconnectPolicyResolver = Arc<dyn Fn() -> Option<StreamReconnectPolicy> + Send + Sync>;
pub type CaughtUpCallback = Arc<dyn Fn() + Send + Sync>;

/// One opened stream connection.
pub struct OpenedStream {
    pub body: ByteStream,
    /// `Some` when leased mode (`?streamControlVersion=1`) is active for this connection.
    pub control_version: bool,
    pub stream_version: adam_protocol::stream_version::MessageStreamVersion,
    pub tail_index: Option<i64>,
}

pub struct OpenStreamInput {
    pub host: String,
    pub route_path: String,
    pub start_index: i64,
    pub request_tail_index: bool,
    pub keep_alive: bool,
    pub resolve_headers: HeaderResolver,
    pub redirect: RedirectPolicy,
    pub signal: Option<CancelSignal>,
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
}

/// Opens one stream response body, retrying transient failures with capped exponential backoff.
pub async fn open_stream_body(
    input: OpenStreamInput,
    transport: &dyn HttpTransport,
    sleeper: &dyn Sleeper,
) -> Result<OpenedStream, OpenStreamError> {
    let retry_policy =
        resolve_stream_reconnect_policy(input.stream_reconnect_policy.as_ref(), input.keep_alive);
    let open_retry_policy = retry_policy.stream_open_reconnect_policy;
    let mut last_status: Option<u16> = None;
    let mut last_body: Option<String> = None;
    let mut last_headers: Vec<(String, String)> = Vec::new();
    let mut retry_delay_ms = open_retry_policy.base_delay_ms;

    let control_version =
        input.start_index >= 0 && retry_policy.stream_idle_reconnect_policy.max_attempts > 0;
    let mut search_params: Vec<(&str, String)> = Vec::new();
    if control_version {
        search_params.push((EVE_STREAM_CONTROL_VERSION_QUERY, "1".to_string()));
    }
    if input.start_index != 0 {
        search_params.push(("startIndex", input.start_index.to_string()));
    }
    if input.request_tail_index {
        search_params.push(("includeTailIndex", "1".to_string()));
    }
    let search_params: Vec<(&str, &str)> = search_params
        .iter()
        .map(|(k, v)| (*k, v.as_str()))
        .collect();

    let mut attempt: u64 = 0;
    while attempt < open_retry_policy.max_attempts {
        if input
            .signal
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(OpenStreamError::Aborted);
        }

        let url = crate::url::create_client_url(
            &input.host,
            &input.route_path,
            if search_params.is_empty() {
                None
            } else {
                Some(&search_params)
            },
        );

        let headers = (input.resolve_headers)().await;
        if input
            .signal
            .as_ref()
            .is_some_and(CancelSignal::is_cancelled)
        {
            return Err(OpenStreamError::Aborted);
        }

        let mut request = TransportRequest::get(&url)
            .headers(headers)
            .redirect(input.redirect);
        if let Some(signal) = &input.signal {
            request = request.signal(signal.clone());
        }

        let response = match transport.send(request).await {
            Ok(response) => response,
            Err(error) => {
                let aborted = input
                    .signal
                    .as_ref()
                    .is_some_and(CancelSignal::is_cancelled);
                if aborted
                    || !error.is_stream_disconnect()
                    || attempt == open_retry_policy.max_attempts - 1
                {
                    return Err(OpenStreamError::Other(error.to_string()));
                }
                sleeper.sleep(Duration::from_millis(retry_delay_ms)).await;
                retry_delay_ms = (retry_delay_ms * 2).min(open_retry_policy.max_delay_ms);
                attempt += 1;
                continue;
            }
        };

        if (200..300).contains(&response.status) {
            let stream_version =
                read_message_stream_version(response.header(EVE_STREAM_VERSION_HEADER))?;
            let tail_index = parse_tail_index_header(response.header(EVE_STREAM_TAIL_INDEX_HEADER));
            return Ok(OpenedStream {
                body: response.body,
                control_version,
                stream_version,
                tail_index,
            });
        }

        last_status = Some(response.status);
        last_headers = response.headers.clone();
        let status = response.status;
        let body_text = response.text().await.unwrap_or_default();
        last_body = Some(body_text.clone());

        let error = ClientError::new(status, body_text, last_headers.clone());
        if error.stranded_session().is_some()
            || error.code.as_deref() == Some("session_version_unsupported")
            || !retry_policy.retryable_error_statuses.contains(&status)
        {
            return Err(error.into());
        }

        if attempt < open_retry_policy.max_attempts - 1 {
            sleeper.sleep(Duration::from_millis(retry_delay_ms)).await;
            retry_delay_ms = (retry_delay_ms * 2).min(open_retry_policy.max_delay_ms);
        }
        attempt += 1;
    }

    Err(ClientError::new(
        last_status.unwrap_or(0),
        last_body.unwrap_or_else(|| "Failed to open message stream.".to_string()),
        last_headers,
    )
    .into())
}

fn parse_tail_index_header(raw: Option<&str>) -> Option<i64> {
    let raw = raw?;
    if raw.is_empty() {
        return None;
    }
    let mut chars = raw.chars();
    let first = chars.next()?;
    if !(first == '-' || first.is_ascii_digit()) {
        return None;
    }
    if !chars.clone().all(|c| c.is_ascii_digit()) {
        return None;
    }
    raw.parse::<i64>().ok()
}

pub struct FollowStreamInput {
    pub host: String,
    pub route_path: String,
    pub start_index: i64,
    pub follow: Option<bool>,
    pub keep_alive: bool,
    pub resolve_headers: HeaderResolver,
    pub redirect: RedirectPolicy,
    pub signal: Option<CancelSignal>,
    pub stream_reconnect_policy: Option<StreamReconnectPolicy>,
    pub resolve_reconnect_policy: Option<ReconnectPolicyResolver>,
    pub on_caught_up: Option<CaughtUpCallback>,
    /// Test override for the idle-read timeout normally fixed at
    /// [`DEFAULT_STREAM_READ_IDLE_TIMEOUT_MS`].
    pub stream_read_idle_timeout_ms: Option<u64>,
}

/// Follows a session's durable event stream from an absolute cursor, transparently reconnecting
/// whenever the transport ends. See `client/open-stream.ts::followStreamIterable`.
pub fn follow_stream_iterable(
    input: FollowStreamInput,
    transport: Arc<dyn HttpTransport>,
    sleeper: Arc<dyn Sleeper>,
) -> impl Stream<Item = Result<StreamEvent, OpenStreamError>> {
    async_stream::try_stream! {
        if input.follow == Some(false) && input.start_index < 0 {
            Err(OpenStreamError::NegativeStartIndexWithoutFollow)?;
        }

        let original_start_index = input.start_index;
        let resolve_policy = || -> Option<StreamReconnectPolicy> {
            match &input.resolve_reconnect_policy {
                Some(resolver) => resolver(),
                None => input.stream_reconnect_policy.clone(),
            }
        };

        let mut idle_retry_policy = resolve_stream_reconnect_policy(resolve_policy().as_ref(), input.keep_alive)
            .stream_idle_reconnect_policy;
        let mut start_index = input.start_index;
        let mut reconnect_delay_ms = idle_retry_policy.base_delay_ms;
        let mut idle_reconnects: u64 = 0;
        let mut initial_connection = true;
        let mut tail_index: Option<i64> = None;
        let mut caught_up = false;
        let bounded = input.follow == Some(false);
        let wants_tail_index = bounded || input.on_caught_up.is_some();

        loop {
            let retry_policy = resolve_stream_reconnect_policy(resolve_policy().as_ref(), input.keep_alive);
            idle_retry_policy = retry_policy.stream_idle_reconnect_policy;

            let connection = open_stream_body(
                OpenStreamInput {
                    host: input.host.clone(),
                    route_path: input.route_path.clone(),
                    start_index,
                    request_tail_index: wants_tail_index && tail_index.is_none(),
                    keep_alive: input.keep_alive,
                    resolve_headers: input.resolve_headers.clone(),
                    redirect: input.redirect,
                    signal: input.signal.clone(),
                    stream_reconnect_policy: Some(
                        input
                            .stream_reconnect_policy
                            .clone()
                            .unwrap_or(StreamReconnectPolicy::Configured(Default::default())),
                    ),
                },
                transport.as_ref(),
                sleeper.as_ref(),
            )
            .await;

            let connection = match connection {
                Ok(connection) => connection,
                Err(OpenStreamError::Aborted) => return,
                Err(error) => {
                    if input.signal.as_ref().is_some_and(CancelSignal::is_cancelled) {
                        return;
                    }
                    Err(error)?;
                    unreachable!()
                }
            };

            if wants_tail_index && tail_index.is_none() {
                tail_index = connection.tail_index;
                if tail_index.is_none() {
                    Err(OpenStreamError::MissingTailIndex)?;
                }
            }

            if !caught_up && tail_index.is_some_and(|t| start_index > t) {
                caught_up = true;
                if let Some(cb) = &input.on_caught_up {
                    cb();
                }
            }
            if bounded && tail_index.is_some_and(|t| start_index > t) {
                return;
            }

            let mut delivered_event = false;
            let mut lease_ended = false;
            let ndjson = read_ndjson_stream(
                connection.body,
                NdjsonOptions {
                    control_version: connection.control_version,
                    idle_timeout: Some(Duration::from_millis(
                        input.stream_read_idle_timeout_ms.unwrap_or(DEFAULT_STREAM_READ_IDLE_TIMEOUT_MS),
                    )),
                    stream_version: connection.stream_version,
                    signal: input.signal.clone(),
                },
                sleeper.clone(),
            );
            futures::pin_mut!(ndjson);

            let mut stream_error: Option<crate::ndjson::NdjsonError> = None;
            let mut stop = false;
            while let Some(item) = ndjson.next().await {
                match item {
                    Ok(NdjsonItem::LeaseEnded) => {
                        lease_ended = true;
                    }
                    Ok(NdjsonItem::Event(event)) => {
                        start_index += 1;
                        delivered_event = true;
                        reconnect_delay_ms = idle_retry_policy.base_delay_ms;
                        idle_reconnects = 0;
                        yield event;

                        if !caught_up && tail_index.is_some_and(|t| start_index > t) {
                            caught_up = true;
                            if let Some(cb) = &input.on_caught_up {
                                cb();
                            }
                        }
                        if bounded && tail_index.is_some_and(|t| start_index > t) {
                            stop = true;
                            break;
                        }
                    }
                    Err(error) => {
                        if !error.is_stream_disconnect() {
                            stream_error = Some(error);
                        }
                        break;
                    }
                }
            }
            if let Some(error) = stream_error {
                Err(OpenStreamError::Other(error.to_string()))?;
            }
            if stop {
                return;
            }

            idle_retry_policy = resolve_stream_reconnect_policy(resolve_policy().as_ref(), input.keep_alive)
                .stream_idle_reconnect_policy;
            if input.signal.as_ref().is_some_and(CancelSignal::is_cancelled)
                || original_start_index < 0
                || idle_retry_policy.max_attempts == 0
            {
                return;
            }

            if lease_ended {
                continue;
            }

            if !delivered_event && !initial_connection {
                idle_reconnects += 1;
                if idle_reconnects >= idle_retry_policy.max_attempts {
                    return;
                }
            }

            initial_connection = false;
            sleeper.sleep(Duration::from_millis(reconnect_delay_ms)).await;
            if input.signal.as_ref().is_some_and(CancelSignal::is_cancelled) {
                return;
            }
            reconnect_delay_ms = (reconnect_delay_ms * 2).min(idle_retry_policy.max_delay_ms);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::FakeSleeper;
    use crate::transport::{ScriptedResponse, ScriptedTransport};

    fn no_headers() -> HeaderResolver {
        Arc::new(|| Box::pin(async { Vec::new() }))
    }

    #[test]
    fn default_policy_matches_eves_documented_defaults() {
        let resolved = resolve_stream_reconnect_policy(None, false);
        assert_eq!(resolved.stream_open_reconnect_policy.base_delay_ms, 250);
        assert_eq!(resolved.stream_open_reconnect_policy.max_attempts, 12);
        assert_eq!(resolved.stream_open_reconnect_policy.max_delay_ms, 5_000);
        assert_eq!(resolved.stream_idle_reconnect_policy.base_delay_ms, 250);
        assert_eq!(resolved.stream_idle_reconnect_policy.max_attempts, 5);
        assert_eq!(resolved.stream_idle_reconnect_policy.max_delay_ms, 4_000);
        let mut expected: Vec<u16> = vec![404, 409, 425, 500, 502, 503, 504];
        let mut actual: Vec<u16> = resolved.retryable_error_statuses.into_iter().collect();
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }

    #[test]
    fn reconnect_false_disables_retries_but_allows_one_open_attempt() {
        let resolved =
            resolve_stream_reconnect_policy(Some(&StreamReconnectPolicy::Disabled), false);
        assert_eq!(resolved.stream_open_reconnect_policy.max_attempts, 1);
        assert_eq!(resolved.stream_idle_reconnect_policy.max_attempts, 0);
    }

    #[test]
    fn keep_alive_makes_idle_reconnects_unbounded_by_default() {
        let resolved = resolve_stream_reconnect_policy(None, true);
        assert_eq!(resolved.stream_idle_reconnect_policy.max_attempts, u64::MAX);
    }

    #[tokio::test]
    async fn open_stream_body_retries_a_retryable_status_with_capped_exponential_backoff() {
        let transport = ScriptedTransport::new(vec![
            ScriptedResponse::text(503, "unavailable"),
            ScriptedResponse::text(503, "unavailable"),
            ScriptedResponse::text(200, "")
                .header("x-eve-stream-version", "25")
                .header("x-eve-stream-tail-index", "0"),
        ]);
        let sleeper = FakeSleeper::new();
        let result = open_stream_body(
            OpenStreamInput {
                host: "https://agent.example.com".into(),
                route_path: "/eve/v1/session/s1/stream".into(),
                start_index: 0,
                request_tail_index: false,
                keep_alive: false,
                resolve_headers: no_headers(),
                redirect: RedirectPolicy::Follow,
                signal: None,
                stream_reconnect_policy: None,
            },
            &transport,
            &sleeper,
        )
        .await;
        assert!(result.is_ok());
        // Two retries: base delay 250ms, then doubled to 500ms.
        assert_eq!(
            sleeper.recorded().await,
            vec![Duration::from_millis(250), Duration::from_millis(500)]
        );
    }

    #[tokio::test]
    async fn open_stream_body_does_not_retry_a_non_retryable_status() {
        for (status, body) in [
            (401, "unauthorized"),
            (
                410,
                r#"{"ok":false,"code":"session_expired","error":"Session history is no longer available."}"#,
            ),
        ] {
            let transport = ScriptedTransport::new(vec![ScriptedResponse::text(status, body)]);
            let sleeper = FakeSleeper::new();
            let result = open_stream_body(
                OpenStreamInput {
                    host: "https://agent.example.com".into(),
                    route_path: "/eve/v1/session/s1/stream".into(),
                    start_index: 0,
                    request_tail_index: false,
                    keep_alive: false,
                    resolve_headers: no_headers(),
                    redirect: RedirectPolicy::Follow,
                    signal: None,
                    stream_reconnect_policy: None,
                },
                &transport,
                &sleeper,
            )
            .await;
            let error = match result {
                Err(error) => error,
                Ok(_) => panic!("expected nonretryable HTTP failure"),
            };
            assert!(matches!(&error, OpenStreamError::Client(e) if e.status == status));
            if let OpenStreamError::Client(error) = error {
                assert_eq!(
                    error.code.as_deref(),
                    (status == 410).then_some("session_expired")
                );
            }
            assert_eq!(sleeper.call_count(), 0);
        }
    }

    #[tokio::test]
    async fn terminal_session_revision_errors_stop_before_retrying_a_stream_open() {
        for code in ["session_stranded", "session_version_unsupported"] {
            let body=serde_json::json!({"ok":false,"code":code,"error":"Start a new session.","eveVersion":"older-release"}).to_string();
            let transport = ScriptedTransport::new(vec![
                ScriptedResponse::text(409, &body),
                ScriptedResponse::text(200, "").header("x-eve-stream-version", "25"),
            ]);
            let sleeper = FakeSleeper::new();
            let result = open_stream_body(
                OpenStreamInput {
                    host: "https://agent.example.com".into(),
                    route_path: "/eve/v1/session/s1/stream".into(),
                    start_index: 0,
                    request_tail_index: false,
                    keep_alive: true,
                    resolve_headers: no_headers(),
                    redirect: RedirectPolicy::Follow,
                    signal: None,
                    stream_reconnect_policy: None,
                },
                &transport,
                &sleeper,
            )
            .await;
            assert!(
                matches!(result,Err(OpenStreamError::Client(ref error)) if error.status==409&&error.code.as_deref()==Some(code)),
                "{code} must remain terminal"
            );
            assert_eq!(transport.requests.lock().await.len(), 1);
            assert_eq!(sleeper.call_count(), 0);
        }
    }

    #[tokio::test]
    async fn open_stream_body_exhausts_retries_and_surfaces_the_last_error() {
        let responses: Vec<_> = (0..12)
            .map(|_| ScriptedResponse::text(500, "boom"))
            .collect();
        let transport = ScriptedTransport::new(responses);
        let sleeper = FakeSleeper::new();
        let result = open_stream_body(
            OpenStreamInput {
                host: "https://agent.example.com".into(),
                route_path: "/eve/v1/session/s1/stream".into(),
                start_index: 0,
                request_tail_index: false,
                keep_alive: false,
                resolve_headers: no_headers(),
                redirect: RedirectPolicy::Follow,
                signal: None,
                stream_reconnect_policy: None,
            },
            &transport,
            &sleeper,
        )
        .await;
        assert!(matches!(result, Err(OpenStreamError::Client(e)) if e.status == 500));
        // 12 open attempts => 11 sleeps between them, capped at 5s.
        assert_eq!(sleeper.call_count(), 11);
        assert_eq!(
            sleeper.recorded().await.last(),
            Some(&Duration::from_millis(5_000))
        );
    }

    #[tokio::test]
    async fn follow_stream_iterable_yields_events_and_stops_after_a_terminal_event() {
        let transport = ScriptedTransport::new(vec![ScriptedResponse::ndjson(
            200,
            vec![("x-eve-stream-version".into(), "25".into())],
            vec![
                r#"{"type":"turn.started","data":{"sequence":1,"turnId":"t1"},"meta":{"at":"2026-01-01T00:00:00Z"}}"#,
                r#"{"type":"session.completed","meta":{"at":"2026-01-01T00:00:01Z"}}"#,
            ],
        )]);
        let sleeper = Arc::new(FakeSleeper::new());
        let transport: Arc<dyn HttpTransport> = Arc::new(transport);
        let stream = follow_stream_iterable(
            FollowStreamInput {
                host: "https://agent.example.com".into(),
                route_path: "/eve/v1/session/s1/stream".into(),
                start_index: 0,
                follow: None,
                keep_alive: true,
                resolve_headers: no_headers(),
                redirect: RedirectPolicy::Follow,
                signal: None,
                stream_reconnect_policy: None,
                resolve_reconnect_policy: None,
                on_caught_up: None,
                stream_read_idle_timeout_ms: Some(60_000),
            },
            transport,
            sleeper,
        );
        futures::pin_mut!(stream);
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            let event = event.unwrap();
            let boundary = event.is_current_turn_boundary_event();
            events.push(event);
            // Mirrors how every real caller (`ClientSession`) consumes this stream: it stops
            // pulling once it observes a turn/session boundary rather than exhausting the
            // iterator, so `follow_stream_iterable` never gets asked to reconnect past one.
            if boundary {
                break;
            }
        }
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type(), "turn.started");
        assert_eq!(events[1].event_type(), "session.completed");
    }
}

/// Ports of eve `client/open-stream.test.ts`. "cancels an opened response body when the stream
/// follower closes" is JS `ReadableStream.cancel` bookkeeping; in Rust dropping the body closes it.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::clock::FakeSleeper;
    use crate::transport::{ScriptedResponse, ScriptedTransport};
    use adam_protocol::message::{EVE_STREAM_CONTROL_VERSION, EVE_STREAM_LEASE_ENDED_CONTROL};
    use std::sync::Mutex;

    fn no_headers() -> HeaderResolver {
        Arc::new(|| Box::pin(async { Vec::new() }))
    }
    fn versioned(body: impl Into<String>) -> ScriptedResponse {
        ScriptedResponse::text(200, body).header(EVE_STREAM_VERSION_HEADER, "25")
    }
    fn query(url: &str, key: &str) -> Option<String> {
        let (_, search) = url.split_once('?')?;
        search.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (k == key).then(|| v.to_string())
        })
    }
    fn input(start_index: i64) -> FollowStreamInput {
        FollowStreamInput {
            host: "https://agent.example".into(),
            route_path: "/eve/v1/session/session_1/stream".into(),
            start_index,
            follow: None,
            keep_alive: false,
            resolve_headers: no_headers(),
            redirect: RedirectPolicy::Follow,
            signal: None,
            stream_reconnect_policy: None,
            resolve_reconnect_policy: None,
            on_caught_up: None,
            stream_read_idle_timeout_ms: Some(60_000),
        }
    }
    async fn drain(
        input: FollowStreamInput,
        transport: Arc<ScriptedTransport>,
    ) -> Vec<StreamEvent> {
        let stream = follow_stream_iterable(input, transport, Arc::new(FakeSleeper::new()));
        futures::pin_mut!(stream);
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.unwrap());
        }
        events
    }

    #[tokio::test]
    async fn a_live_follower_stops_after_a_stranded_reconnect_and_preserves_its_error() {
        let body=serde_json::json!({"code":"session_stranded","error":"Start a new session.","eveVersion":"old-release"}).to_string();
        let transport = Arc::new(ScriptedTransport::new(vec![
            versioned("\n"),
            ScriptedResponse::text(409, body).header("x-request-id", "stranded-request"),
            versioned("\n"),
        ]));
        let sleeper = Arc::new(FakeSleeper::new());
        let stream = follow_stream_iterable(input(0), transport.clone(), sleeper.clone());
        futures::pin_mut!(stream);
        let error = stream.next().await.unwrap().unwrap_err();
        match error {
            OpenStreamError::Client(error) => {
                assert_eq!(
                    error.stranded_session().unwrap().eve_version.as_deref(),
                    Some("old-release")
                );
                assert_eq!(error.header("x-request-id"), Some("stranded-request"));
            }
            other => panic!("expected stranded HTTP error: {other}"),
        }
        assert!(stream.next().await.is_none());
        assert_eq!(transport.requests.lock().await.len(), 2);
        assert_eq!(sleeper.call_count(), 1);
    }

    #[tokio::test]
    async fn advertises_support_for_versioned_stream_controls() {
        let transport = ScriptedTransport::new(vec![versioned("\n")]);
        let opened = open_stream_body(
            OpenStreamInput {
                host: "https://agent.example".into(),
                route_path: "/eve/v1/session/session_1/stream".into(),
                start_index: 0,
                request_tail_index: false,
                keep_alive: false,
                resolve_headers: no_headers(),
                redirect: RedirectPolicy::Follow,
                signal: None,
                stream_reconnect_policy: None,
            },
            &transport,
            &FakeSleeper::new(),
        )
        .await
        .unwrap();
        drop(opened);
        let requests = transport.requests.lock().await;
        assert_eq!(
            query(&requests[0].url, EVE_STREAM_CONTROL_VERSION_QUERY).as_deref(),
            Some(EVE_STREAM_CONTROL_VERSION)
        );
    }

    #[tokio::test]
    async fn honors_explicit_idle_retry_limits_even_while_following_continuously() {
        let transport = Arc::new(ScriptedTransport::with_handler(|_| versioned("\n")));
        let mut follow = input(0);
        follow.keep_alive = true;
        follow.resolve_reconnect_policy = Some(Arc::new(|| {
            Some(StreamReconnectPolicy::Configured(
                ResolvedStreamReconnectPolicyOptions {
                    stream_idle_reconnect_policy: Some(StreamReconnectRetryPolicy {
                        max_attempts: Some(1),
                        base_delay_ms: Some(0),
                        max_delay_ms: None,
                    }),
                    ..Default::default()
                },
            ))
        }));
        assert!(drain(follow, transport.clone()).await.is_empty());
        assert_eq!(transport.requests.lock().await.len(), 2);
    }

    #[tokio::test]
    async fn does_not_request_a_lease_when_it_cannot_renew() {
        let cases: Vec<(i64, Option<StreamReconnectPolicy>)> = vec![
            (-1, None),
            (0, Some(StreamReconnectPolicy::Disabled)),
            (
                0,
                Some(StreamReconnectPolicy::Configured(
                    ResolvedStreamReconnectPolicyOptions {
                        stream_idle_reconnect_policy: Some(StreamReconnectRetryPolicy {
                            max_attempts: Some(0),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )),
            ),
        ];
        for (start_index, policy) in cases {
            let transport = Arc::new(ScriptedTransport::with_handler(|_| versioned("\n")));
            let mut follow = input(start_index);
            follow.stream_reconnect_policy = policy;
            assert!(drain(follow, transport.clone()).await.is_empty());
            let requests = transport.requests.lock().await;
            assert_eq!(requests.len(), 1, "startIndex={start_index}");
            assert_eq!(
                query(&requests[0].url, EVE_STREAM_CONTROL_VERSION_QUERY),
                None,
                "startIndex={start_index}"
            );
        }
    }

    #[tokio::test]
    async fn resumes_from_the_event_cursor_across_leases_without_gaps_or_duplicates() {
        for follow in [true, false] {
            let events: Vec<serde_json::Value> = (0..7)
                .map(|index| {
                    serde_json::json!({
                        "type": "message.appended",
                        "data": {"messageDelta": index.to_string(), "sequence": 0, "stepIndex": 0, "turnId": "turn_1"},
                        "meta": {"id": format!("evt_{index}"), "at": "2026-09-15T00:00:00.000Z"},
                    })
                })
                .collect();
            let cursors = Arc::new(Mutex::new(Vec::<usize>::new()));
            let tails = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
            let (handler_events, handler_cursors, handler_tails) =
                (events.clone(), cursors.clone(), tails.clone());
            let transport = Arc::new(ScriptedTransport::with_handler(move |request| {
                assert_eq!(
                    query(&request.url, EVE_STREAM_CONTROL_VERSION_QUERY).as_deref(),
                    Some(EVE_STREAM_CONTROL_VERSION)
                );
                let cursor: usize =
                    query(&request.url, "startIndex").map_or(0, |value| value.parse().unwrap());
                handler_cursors.lock().unwrap().push(cursor);
                let tail = query(&request.url, "includeTailIndex");
                handler_tails.lock().unwrap().push(tail.clone());
                assert!(handler_cursors.lock().unwrap().len() <= 3);
                let records: Vec<String> = handler_events
                    .iter()
                    .skip(cursor)
                    .take(2)
                    .map(|event| event.to_string())
                    .collect();
                let mut response = versioned(format!(
                    "\n{}\n\n{}\n",
                    records.join("\n\n"),
                    serde_json::to_string(&EVE_STREAM_LEASE_ENDED_CONTROL).unwrap()
                ));
                if tail.is_some() {
                    response = response.header(
                        EVE_STREAM_TAIL_INDEX_HEADER,
                        (handler_events.len() - 1).to_string(),
                    );
                }
                response
            }));
            let mut options = input(1);
            options.follow = Some(follow);
            let stream = follow_stream_iterable(options, transport, Arc::new(FakeSleeper::new()));
            futures::pin_mut!(stream);
            let mut received = Vec::new();
            while let Some(event) = stream.next().await {
                received.push(serde_json::to_value(event.unwrap()).unwrap());
                if follow && received.len() == events.len() - 1 {
                    break;
                }
            }

            assert_eq!(received, events[1..].to_vec(), "follow={follow}");
            assert_eq!(*cursors.lock().unwrap(), vec![1, 3, 5], "follow={follow}");
            let expected_tails = if follow {
                vec![None, None, None]
            } else {
                vec![Some("1".to_string()), None, None]
            };
            assert_eq!(*tails.lock().unwrap(), expected_tails, "follow={follow}");
        }
    }

    #[tokio::test]
    async fn renews_an_explicitly_ended_lease_without_charging_the_idle_budget() {
        let abort = CancelSignal::new();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (handler_abort, handler_connections) = (abort.clone(), connections.clone());
        let transport = Arc::new(ScriptedTransport::with_handler(move |_| {
            let count = handler_connections.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if count == 8 {
                handler_abort.cancel();
            }
            versioned(format!(
                "{}\n",
                serde_json::to_string(&EVE_STREAM_LEASE_ENDED_CONTROL).unwrap()
            ))
        }));
        let mut follow = input(0);
        follow.signal = Some(abort);
        let stream = follow_stream_iterable(follow, transport, Arc::new(FakeSleeper::new()));
        futures::pin_mut!(stream);
        while let Some(event) = stream.next().await {
            // No durable events are expected; an abort may surface as an error item.
            if let Ok(event) = event {
                panic!("unexpected event {event:?}");
            }
        }
        assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 8);
    }
}
