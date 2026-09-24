//! Minimal `POST /eve/v1/session` route harness for
//! `forwarded_principal_eve_ports.rs` (eve's `public/channels/eve-forwarded-principal.integration.test.ts`).
//!
//! `adam-channel-eve` cannot depend on `adam-session` (`xtask check-deps`'s `CHANNEL_FORBIDDEN`
//! rule: a channel crate must not depend on the session tier, even in `dev-dependencies` — that
//! exemption only covers the named per-crate allowlists, not this blanket rule), so the deeper
//! "route into `build_run_context`" port that test needs cannot live in `adam-channel-eve`'s own
//! test binary the way `crates/adam-channel-eve/tests/eve_channel/forwarded.rs` does. `adam-session`
//! already depends on `adam-channel` and `adam-connections` normally, and nothing forbids it from
//! reaching into `adam-channel-eve` as a dev-only, test-exercising dependency (the same shape
//! `adam-axum`'s tests already use against `adam-channel-eve`), so this harness — a trimmed copy of
//! `adam-channel-eve/tests/eve_channel/support.rs`'s `Harness`, keeping only what the create route
//! needs — lives here instead.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::BoxError;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::Channel;
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::{RouteSessionCreator, RouteSessionInput, TypeMap};
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
use adam_channel::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_eve::{EveChannelInput, eve_channel};
use adam_protocol::{
    GetEventStreamOptions, SessionAuthContext, SessionCommand, SessionCommandResult,
};
use async_trait::async_trait;
use futures::StreamExt as _;
use http::Method;
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};

/// An auth callback that always authenticates `auth`.
pub fn returning(auth: SessionAuthContext) -> adam_channel_auth::AuthFn {
    adam_channel_auth::AuthFn::new(move |_| {
        let auth = auth.clone();
        async move { Ok(Some(auth)) }
    })
}

/// Builds a `SessionAuthContext` from its wire JSON.
pub fn auth_context(value: JsonValue) -> SessionAuthContext {
    serde_json::from_value(value).expect("valid SessionAuthContext")
}

pub fn json_request(url: &str, body: &str) -> ChannelRequest {
    ChannelRequest::new(Method::POST, url.parse().unwrap())
        .with_header("content-type", "application/json")
        .with_body(body.to_string())
}

pub fn body_json(response: &ChannelResponse) -> JsonValue {
    response.body_json::<JsonValue>().expect("JSON body")
}

/// A [`Runtime`] this harness never actually calls: the create route creates sessions through
/// [`RouteSessionCreator`], not the runtime object directly.
#[derive(Default)]
struct UnusedRuntime;

#[async_trait]
impl Runtime for UnusedRuntime {
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
        Err("unused by the create-route harness".into())
    }
    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("unused by the create-route harness".into())
    }
    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("unused by the create-route harness".into())
    }
    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(None)
    }
    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        Err("unused by the create-route harness".into())
    }
    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Err("unused by the create-route harness".into())
    }
}

/// One `eve_channel(input)` wired to record every create-route run input, the way
/// `adam-channel-eve`'s own `Harness` does (eve's `createSession` mock).
pub struct Harness {
    pub channel: Channel,
    runtime: Arc<UnusedRuntime>,
    created: Arc<Mutex<Vec<RouteSessionInput>>>,
}

impl Harness {
    pub fn new(input: EveChannelInput) -> Self {
        Self {
            channel: eve_channel(input),
            runtime: Arc::new(UnusedRuntime),
            created: Arc::default(),
        }
    }

    fn args(&self) -> RouteHandlerArgs {
        let runtime: Arc<dyn Runtime> = self.runtime.clone();
        let operations = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: self.channel.adapter.clone(),
            channel_name: "eve".to_string(),
            metadata: None,
            runtime: runtime.clone(),
            turn_policy: self.channel.turn_policy,
        });
        let mut extensions = TypeMap::default();
        let created = self.created.clone();
        extensions.insert(RouteSessionCreator::new(move |input: RouteSessionInput| {
            let created = created.clone();
            async move {
                created.lock().push(input);
                Ok(RunHandle {
                    session_id: "test-session-id".to_string(),
                    events: futures::stream::empty().boxed(),
                })
            }
        }));
        RouteHandlerArgs {
            from: operations.from,
            resolve_session: operations.resolve_session,
            attach_session: create_attach_session_fn(
                runtime.clone(),
                SessionHandleMetadata::default(),
            ),
            to: create_cross_channel_to_fn(runtime, Vec::new()),
            params: BTreeMap::new(),
            wait_until: Arc::new(|_| {}),
            request_ip: Some("127.0.0.1".to_string()),
            extensions,
        }
    }

    /// Fires `POST /eve/v1/session` with a JSON body and header list, and returns the captured
    /// create-route run input (panics if the route did not accept and create a session).
    pub async fn create(
        &self,
        body: &JsonValue,
        headers: &[(&'static str, &str)],
    ) -> RouteSessionInput {
        let route = self
            .channel
            .routes
            .iter()
            .find_map(|route| match route {
                RouteDefinition::Http(http) if http.path == "/eve/v1/session" => Some(http),
                _ => None,
            })
            .expect("no POST /eve/v1/session route");
        let request = headers.iter().fold(
            json_request(
                "https://receiver.example.com/eve/v1/session",
                &body.to_string(),
            ),
            |request, (name, value)| request.with_header(name, value),
        );
        let response = (route.handler)(request, self.args())
            .await
            .expect("route handler returns a response");
        assert_eq!(
            response.status,
            http::StatusCode::ACCEPTED,
            "unexpected response: {}",
            json!(body_json(&response))
        );
        self.created.lock()[0].clone()
    }
}

/// The dispatcher-owned `RunInput` the given create-route input completes into, the way eve's
/// test spreads `{ adapter: { kind: "eve" }, channelName: "eve", ...options }`.
pub fn into_run_input(options: RouteSessionInput) -> RunInput {
    options.into_run_input(ChannelAdapter::bare("eve"), Some("eve".to_string()), None)
}
