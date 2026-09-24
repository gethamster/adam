//! Port of eve's `cli/dev/tui/mcp-connection-status.ts` + `mcp-connection-status.test.ts`.
//!
//! eve reaches for the platform `fetch()` directly; adam-client's [`adam_client::transport`] is
//! the seam this module uses instead (see the crate's HTTP/agent access guidance — this request
//! shape, an MCP `initialize` handshake against an arbitrary third-party endpoint, is not one
//! `adam_client::Client` exposes, since `Client` is bound to one eve host's `/eve/v1` routes).
//! `CONNECTION_CATALOG` (eve's `#setup/scaffold/index.js`) is adam's `adam_catalog::catalog()`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_client::cancel::CancelSignal;
use adam_client::transport::{HttpTransport, ReqwestTransport, TransportRequest};

use crate::env::Sleeper;
use crate::remote_connection_types::RemoteFuture;

/// eve's `DEFAULT_PROBE_INTERVAL_MS`.
pub const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_millis(60_000);

/// Probes one MCP endpoint (eve's `McpConnectionProbe`).
///
/// Resolves to `None` when the endpoint is reachable, or a human-readable reason when it is not.
pub trait McpConnectionProbe: Send + Sync {
    /// Probes `url`.
    fn probe(&self, url: String, cancel: CancelSignal) -> RemoteFuture<'_, Option<String>>;
}

/// The production [`McpConnectionProbe`] (eve's `probeMcpConnection`): an MCP `initialize`
/// handshake over HTTP. A `2xx`, `401`, or `403` response counts as reachable — eve's comment:
/// an authorization challenge still proves the endpoint exists and speaks HTTP, it just means
/// this session's credentials do not (yet) work.
pub struct HttpMcpConnectionProbe {
    transport: Arc<dyn HttpTransport>,
}

impl Default for HttpMcpConnectionProbe {
    fn default() -> Self {
        Self {
            transport: Arc::new(ReqwestTransport::default()),
        }
    }
}

impl HttpMcpConnectionProbe {
    /// A probe backed by a custom transport (tests use a scripted one).
    #[must_use]
    pub fn new(transport: Arc<dyn HttpTransport>) -> Self {
        Self { transport }
    }
}

impl McpConnectionProbe for HttpMcpConnectionProbe {
    fn probe(&self, url: String, cancel: CancelSignal) -> RemoteFuture<'_, Option<String>> {
        Box::pin(async move {
            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": "eve-connection-probe",
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": "eve", "version": "connection-probe" },
                },
            })
            .to_string();
            let request = TransportRequest::post(url.clone())
                .header("Accept", "application/json, text/event-stream")
                .header("Content-Type", "application/json")
                .header("MCP-Protocol-Version", "2025-03-26")
                // `bytes` is not a direct dependency of this crate (only `adam-client` depends on
                // it); `Vec<u8> -> Bytes` via `Into` avoids naming the crate at all.
                .body(body.into_bytes().into())
                .signal(cancel);
            match self.transport.send(request).await {
                Ok(response) => {
                    let status = response.status;
                    if (200..300).contains(&status) || status == 401 || status == 403 {
                        None
                    } else {
                        Some(format!("{url} is not reachable (HTTP {status})."))
                    }
                }
                Err(error) => Some(format!("{url} is not reachable ({error}).")),
            }
        })
    }
}

/// Owns the dev TUI's cached per-connection MCP reachability warnings (eve's
/// `McpConnectionStatusTracker`).
pub trait McpConnectionStatusTracker: Send + Sync {
    /// The current cached warnings, keyed by connection slug.
    fn current(&self) -> BTreeMap<String, String>;
    /// Fire-and-forget re-probe of every catalog MCP connection; superseded probes are discarded.
    fn refresh(&self);
    /// Stops future changes and the periodic probe.
    fn dispose(&self);
}

/// Constructor options for [`create_mcp_connection_status_tracker`] (eve's
/// `McpConnectionStatusTrackerOptions`).
pub struct McpConnectionStatusTrackerOptions {
    /// Receives the full warning map on every change.
    pub on_change: Box<dyn Fn(BTreeMap<String, String>) + Send + Sync>,
    /// The probe implementation.
    pub probe: Arc<dyn McpConnectionProbe>,
    /// How often to re-probe automatically.
    pub interval: Duration,
    /// The timer source for the automatic interval.
    pub sleeper: Arc<dyn Sleeper>,
}

struct Inner {
    options: McpConnectionStatusTrackerOptions,
    disabled: Mutex<BTreeMap<String, String>>,
    disposed: AtomicBool,
    epoch: AtomicU64,
    probe_abort: Mutex<Option<CancelSignal>>,
}

impl Inner {
    fn emit(&self, reasons: BTreeMap<String, String>) {
        *self.disabled.lock().unwrap() = reasons.clone();
        (self.options.on_change)(reasons);
    }
}

/// The production [`McpConnectionStatusTracker`].
pub struct DevelopmentMcpConnectionStatusTracker {
    inner: Arc<Inner>,
}

/// Creates the [`McpConnectionStatusTracker`] for one dev TUI session (eve's
/// `createMcpConnectionStatusTracker`). Starts the periodic re-probe immediately; the initial
/// (boot) probe is the caller's own `refresh()` call, matching eve (`setInterval` alone does not
/// probe at t=0).
#[must_use]
pub fn create_mcp_connection_status_tracker(
    options: McpConnectionStatusTrackerOptions,
) -> DevelopmentMcpConnectionStatusTracker {
    let inner = Arc::new(Inner {
        options,
        disabled: Mutex::new(BTreeMap::new()),
        disposed: AtomicBool::new(false),
        epoch: AtomicU64::new(0),
        probe_abort: Mutex::new(None),
    });
    let interval_inner = Arc::clone(&inner);
    tokio::spawn(async move {
        loop {
            interval_inner
                .options
                .sleeper
                .sleep(interval_inner.options.interval)
                .await;
            if interval_inner.disposed.load(Ordering::SeqCst) {
                return;
            }
            DevelopmentMcpConnectionStatusTracker {
                inner: Arc::clone(&interval_inner),
            }
            .refresh();
        }
    });
    DevelopmentMcpConnectionStatusTracker { inner }
}

impl McpConnectionStatusTracker for DevelopmentMcpConnectionStatusTracker {
    fn current(&self) -> BTreeMap<String, String> {
        self.inner.disabled.lock().unwrap().clone()
    }

    fn refresh(&self) {
        let inner = Arc::clone(&self.inner);
        if inner.disposed.load(Ordering::SeqCst) {
            return;
        }
        if let Some(previous) = inner.probe_abort.lock().unwrap().take() {
            previous.cancel();
        }
        let probe_signal = CancelSignal::new();
        *inner.probe_abort.lock().unwrap() = Some(probe_signal.clone());
        let current_epoch = inner.epoch.fetch_add(1, Ordering::SeqCst) + 1;

        let urls: Vec<(String, String)> = adam_catalog::catalog()
            .connections()
            .filter_map(|entry| {
                let url = entry.connection.as_ref()?.mcp.as_ref()?.url.clone();
                Some((entry.slug.clone(), url))
            })
            .collect();

        tokio::spawn(async move {
            let probes = urls.into_iter().map(|(slug, url)| {
                let probe = Arc::clone(&inner.options.probe);
                let signal = probe_signal.clone();
                async move { (slug, probe.probe(url, signal).await) }
            });
            let results = futures::future::join_all(probes).await;
            if inner.disposed.load(Ordering::SeqCst)
                || current_epoch != inner.epoch.load(Ordering::SeqCst)
            {
                return;
            }
            let reasons: BTreeMap<String, String> = results
                .into_iter()
                .filter_map(|(slug, reason)| reason.map(|reason| (slug, reason)))
                .collect();
            inner.emit(reasons);
        });
    }

    fn dispose(&self) {
        if self.inner.disposed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.inner.epoch.fetch_add(1, Ordering::SeqCst);
        if let Some(signal) = self.inner.probe_abort.lock().unwrap().take() {
            signal.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_client::transport::{TransportError, TransportResponse};
    use std::sync::Mutex as StdMutex;

    struct ScriptedTransport {
        responses: Mutex<BTreeMap<String, u16>>,
    }

    #[async_trait::async_trait]
    impl HttpTransport for ScriptedTransport {
        async fn send(
            &self,
            request: TransportRequest,
        ) -> Result<TransportResponse, TransportError> {
            let status = *self
                .responses
                .lock()
                .unwrap()
                .get(&request.url)
                .unwrap_or(&404);
            Ok(TransportResponse {
                status,
                headers: Vec::new(),
                body: Box::pin(futures::stream::empty()),
            })
        }
    }

    #[tokio::test]
    async fn treats_an_authorization_response_as_a_reachable_endpoint() {
        let mut responses = BTreeMap::new();
        responses.insert("https://mcp.notion.com/mcp".to_string(), 401u16);
        let probe = HttpMcpConnectionProbe::new(Arc::new(ScriptedTransport {
            responses: Mutex::new(responses),
        }));
        let result = probe
            .probe(
                "https://mcp.notion.com/mcp".to_string(),
                CancelSignal::new(),
            )
            .await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn reports_the_observed_status_for_an_unreachable_endpoint() {
        let mut responses = BTreeMap::new();
        responses.insert("https://mcp.datadoghq.com/api/mcp".to_string(), 404u16);
        let probe = HttpMcpConnectionProbe::new(Arc::new(ScriptedTransport {
            responses: Mutex::new(responses),
        }));
        let result = probe
            .probe(
                "https://mcp.datadoghq.com/api/mcp".to_string(),
                CancelSignal::new(),
            )
            .await;
        assert_eq!(
            result,
            Some("https://mcp.datadoghq.com/api/mcp is not reachable (HTTP 404).".to_string())
        );
    }

    struct NeverSleeper;
    impl Sleeper for NeverSleeper {
        fn sleep(
            &self,
            _duration: Duration,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(std::future::pending())
        }
    }

    struct MapProbe(BTreeMap<String, Option<String>>);
    impl McpConnectionProbe for MapProbe {
        fn probe(&self, url: String, _cancel: CancelSignal) -> RemoteFuture<'_, Option<String>> {
            let result = self.0.get(&url).cloned().unwrap_or(None);
            Box::pin(async move { result })
        }
    }

    #[tokio::test]
    async fn probes_and_caches_the_current_warning_set() {
        // The real catalog is used (no seam for it, matching eve, which imports the real
        // `CONNECTION_CATALOG`). This asserts the tracker's own generation/caching behavior
        // rather than depending on the catalog's exact entries: any catalog MCP connection whose
        // probe returns a reason ends up in `current()`, and a clean re-probe clears it.
        let first = adam_catalog::catalog().connections().find_map(|entry| {
            Some((
                entry.slug.clone(),
                entry.connection.as_ref()?.mcp.as_ref()?.url.clone(),
            ))
        });
        let Some((slug, url)) = first else {
            // No MCP-backed catalog connection in this build; nothing to exercise.
            return;
        };
        let mut down = BTreeMap::new();
        down.insert(
            url.clone(),
            Some(format!("{url} is not reachable (HTTP 404).")),
        );
        let snapshots = Arc::new(StdMutex::new(Vec::new()));
        let snapshots_for_closure = Arc::clone(&snapshots);
        let tracker = create_mcp_connection_status_tracker(McpConnectionStatusTrackerOptions {
            on_change: Box::new(move |reasons| snapshots_for_closure.lock().unwrap().push(reasons)),
            probe: Arc::new(MapProbe(down)),
            interval: DEFAULT_PROBE_INTERVAL,
            sleeper: Arc::new(NeverSleeper),
        });

        tracker.refresh();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        // `current()` is keyed by catalog *slug*, matching eve's `disabledConnectionReasons`
        // (e.g. `{ datadog: "..." }`), not by URL.
        assert_eq!(
            tracker.current().get(&slug).map(String::as_str),
            Some(format!("{url} is not reachable (HTTP 404).")).as_deref()
        );

        let tracker = create_mcp_connection_status_tracker(McpConnectionStatusTrackerOptions {
            on_change: Box::new(|_| {}),
            probe: Arc::new(MapProbe(BTreeMap::new())),
            interval: DEFAULT_PROBE_INTERVAL,
            sleeper: Arc::new(NeverSleeper),
        });
        tracker.refresh();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(tracker.current().is_empty());
    }

    /// A [`Sleeper`] whose `sleep()` resolves only when the test explicitly releases its gate,
    /// letting a test drive the tracker's automatic periodic re-probe deterministically (no wall
    /// clock, matching eve's fake timers).
    struct GatedSleeper {
        gate: tokio::sync::Notify,
    }

    impl GatedSleeper {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                gate: tokio::sync::Notify::new(),
            })
        }
    }

    impl Sleeper for GatedSleeper {
        fn sleep(
            &self,
            _duration: Duration,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            Box::pin(self.gate.notified())
        }
    }

    /// Reports `down_reason` for its url until `available` flips, then reachable (eve's mutable
    /// `datadogAvailable` closure variable).
    struct FlippableProbe {
        down_reason: BTreeMap<String, String>,
        available: Arc<AtomicBool>,
    }

    impl McpConnectionProbe for FlippableProbe {
        fn probe(&self, url: String, _cancel: CancelSignal) -> RemoteFuture<'_, Option<String>> {
            let reason = self.down_reason.get(&url).cloned();
            let available = Arc::clone(&self.available);
            Box::pin(async move {
                if available.load(Ordering::SeqCst) {
                    None
                } else {
                    reason
                }
            })
        }
    }

    /// `probes at boot and refreshes the cached warning during the session`.
    #[tokio::test]
    async fn probes_at_boot_and_refreshes_the_cached_warning_during_the_session() {
        let Some((slug, url)) = adam_catalog::catalog().connections().find_map(|entry| {
            Some((
                entry.slug.clone(),
                entry.connection.as_ref()?.mcp.as_ref()?.url.clone(),
            ))
        }) else {
            // No MCP-backed catalog connection in this build; nothing to exercise.
            return;
        };
        let mut down_reason = BTreeMap::new();
        down_reason.insert(url.clone(), format!("{url} is not reachable (HTTP 404)."));
        let available = Arc::new(AtomicBool::new(false));
        let sleeper = GatedSleeper::new();
        let snapshots = Arc::new(StdMutex::new(Vec::new()));
        let snapshots_for_closure = Arc::clone(&snapshots);
        let tracker = create_mcp_connection_status_tracker(McpConnectionStatusTrackerOptions {
            on_change: Box::new(move |reasons| snapshots_for_closure.lock().unwrap().push(reasons)),
            probe: Arc::new(FlippableProbe {
                down_reason,
                available: Arc::clone(&available),
            }),
            interval: DEFAULT_PROBE_INTERVAL,
            sleeper: Arc::clone(&sleeper) as Arc<dyn Sleeper>,
        });

        // The boot probe is the caller's own `refresh()` call (`setInterval` alone does not probe
        // at t=0).
        tracker.refresh();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            tracker.current().get(&slug).map(String::as_str),
            Some(format!("{url} is not reachable (HTTP 404).")).as_deref()
        );
        assert_eq!(snapshots.lock().unwrap().len(), 1);

        // The endpoint recovers, then the interval elapses: the periodic re-probe picks it up
        // without another manual `refresh()` call.
        available.store(true, Ordering::SeqCst);
        sleeper.gate.notify_one();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(tracker.current().is_empty());
        assert_eq!(snapshots.lock().unwrap().len(), 2);

        tracker.dispose();
    }

    #[tokio::test]
    async fn dispose_stops_future_changes() {
        let snapshots = Arc::new(StdMutex::new(Vec::new()));
        let snapshots_for_closure = Arc::clone(&snapshots);
        let tracker = create_mcp_connection_status_tracker(McpConnectionStatusTrackerOptions {
            on_change: Box::new(move |reasons| snapshots_for_closure.lock().unwrap().push(reasons)),
            probe: Arc::new(MapProbe(BTreeMap::new())),
            interval: DEFAULT_PROBE_INTERVAL,
            sleeper: Arc::new(NeverSleeper),
        });
        tracker.dispose();
        tracker.refresh();
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(snapshots.lock().unwrap().is_empty());
    }
}
