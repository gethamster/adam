//! Submits task activity to its sink without affecting the observed session
//! (`execution/submit-activity.ts`).
//!
//! adam-session projects background-task activity (`emitTaskActivityStep`, and the parent's
//! `recordTerminalTaskViewsStep` settlement) but owns no outbound HTTP transport; this is the
//! process [`TaskActivitySubmitter`] the subagent tier installs at boot.

use std::sync::Arc;
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_protocol::ActivitySinkV1;
use adam_protocol::activity::{ActivityEventV1, parse_activity_batch_v1};
use adam_session::tasks::child::TaskActivitySubmitter;
use adam_workflow::Engine;
use chrono::{DateTime, Utc};

use crate::callback_step::send_session_callback_request;
use crate::http::RemoteHttp;

/// eve's `ACTIVITY_SUBMIT_TIMEOUT_MS`.
pub const ACTIVITY_SUBMIT_TIMEOUT: Duration = Duration::from_millis(2_000);

/// Posts one versioned activity batch per submission and swallows every failure.
pub struct HttpTaskActivitySubmitter {
    engine: Arc<Engine>,
    http: Arc<dyn RemoteHttp>,
    timeout: Duration,
}

impl HttpTaskActivitySubmitter {
    /// A submitter stamping activity with `engine`'s clock and posting through `http`.
    pub fn new(engine: Arc<Engine>, http: Arc<dyn RemoteHttp>) -> Self {
        HttpTaskActivitySubmitter {
            engine,
            http,
            timeout: ACTIVITY_SUBMIT_TIMEOUT,
        }
    }

    /// Overrides the per-request timeout (eve's `AbortSignal.timeout`).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl TaskActivitySubmitter for HttpTaskActivitySubmitter {
    fn now(&self) -> DateTime<Utc> {
        self.engine.now()
    }

    fn submit<'a>(
        &'a self,
        sink: &'a ActivitySinkV1,
        events: Vec<ActivityEventV1>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(submit_activity(
            self.http.as_ref(),
            self.timeout,
            sink,
            events,
        ))
    }
}

/// `submitActivity`: validates the batch, posts it, and logs any failure once at warning level.
pub async fn submit_activity(
    http: &dyn RemoteHttp,
    timeout: Duration,
    sink: &ActivitySinkV1,
    events: Vec<ActivityEventV1>,
) {
    if events.is_empty() {
        return;
    }
    let body = serde_json::json!({ "events": events, "version": 1 });
    let Some(batch) = parse_activity_batch_v1(&body) else {
        return;
    };
    let body = match serde_json::to_value(&batch) {
        Ok(body) => body,
        Err(_) => return,
    };
    // Submission runs inside a step (never a workflow body), so a wall-clock deadline is sound.
    #[allow(clippy::disallowed_methods)]
    let posted = tokio::time::timeout(
        timeout,
        send_session_callback_request(http, &sink.url, &body, false),
    )
    .await;
    if !matches!(&posted, Ok(Ok(response)) if response.ok()) {
        tracing::warn!(target: "eve::execution.activity-submit", "activity sink request failed");
    }
}

#[cfg(test)]
mod tests {
    //! Port of `execution/submit-activity.test.ts`.

    use super::*;
    use crate::http::testing::FakeRemoteHttp;
    use crate::http::{HttpError, HttpRequest, HttpResponse, HttpResult};
    use adam_protocol::activity::{ActivityVersion1, ActivityWorkIdentityV1, ActivityWorkKind};
    use serde_json::json;

    fn event() -> ActivityEventV1 {
        ActivityEventV1::WorkStarted {
            event_id: "root:session:turn:started".into(),
            started_at: "now".into(),
            work: ActivityWorkIdentityV1 {
                extra: Default::default(),
                call_id: None,
                id: "root:session:turn".into(),
                kind: ActivityWorkKind::RootTurn,
                label: None,
                name: None,
                parent_id: None,
                root_session_id: "session".into(),
                root_turn_id: "turn".into(),
                session_id: None,
                turn_id: None,
            },
        }
    }

    fn sink() -> ActivitySinkV1 {
        ActivitySinkV1 {
            url: "https://agent.example.com/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456"
                .into(),
            version: ActivityVersion1,
        }
    }

    /// Never answers, so only the timeout can end the request.
    struct HangingHttp;

    impl RemoteHttp for HangingHttp {
        fn send<'a>(&'a self, _request: HttpRequest) -> BoxFuture<'a, HttpResult<HttpResponse>> {
            Box::pin(std::future::pending())
        }
    }

    // "logs a %s failure once at warning severity and does not fail the session"
    #[tokio::test]
    async fn an_http_failure_does_not_fail_the_session() {
        let http = FakeRemoteHttp::constant(404, "");
        submit_activity(&http, ACTIVITY_SUBMIT_TIMEOUT, &sink(), vec![event()]).await;
        assert_eq!(http.requests().len(), 1);
    }

    #[tokio::test]
    async fn a_transport_failure_does_not_fail_the_session() {
        let http = FakeRemoteHttp::responding(|_| Err(HttpError::new("activity delivery failed")));
        submit_activity(&http, ACTIVITY_SUBMIT_TIMEOUT, &sink(), vec![event()]).await;
        assert_eq!(http.requests().len(), 1);
    }

    #[tokio::test]
    async fn a_timeout_does_not_fail_the_session() {
        submit_activity(
            &HangingHttp,
            Duration::from_millis(5),
            &sink(),
            vec![event()],
        )
        .await;
    }

    #[tokio::test]
    async fn does_nothing_without_events() {
        let http = FakeRemoteHttp::constant(202, "");
        submit_activity(&http, ACTIVITY_SUBMIT_TIMEOUT, &sink(), Vec::new()).await;
        assert!(http.requests().is_empty());
    }

    #[tokio::test]
    async fn posts_one_versioned_batch_and_swallows_transport_failure() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let http = FakeRemoteHttp::responding(move |_| {
            if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                Ok(HttpResponse {
                    status: 202,
                    body: String::new(),
                })
            } else {
                Err(HttpError::new("network failure"))
            }
        });
        submit_activity(&http, ACTIVITY_SUBMIT_TIMEOUT, &sink(), vec![event()]).await;
        submit_activity(&http, ACTIVITY_SUBMIT_TIMEOUT, &sink(), vec![event()]).await;
        let requests = http.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].url, sink().url);
        let body: serde_json::Value =
            serde_json::from_str(requests[0].body.as_deref().unwrap()).unwrap();
        assert_eq!(
            body,
            json!({
                "events": [{
                    "eventId": "root:session:turn:started",
                    "kind": "work.started",
                    "startedAt": "now",
                    "work": {
                        "id": "root:session:turn",
                        "kind": "root-turn",
                        "rootSessionId": "session",
                        "rootTurnId": "turn",
                    },
                }],
                "version": 1,
            })
        );
    }
}
