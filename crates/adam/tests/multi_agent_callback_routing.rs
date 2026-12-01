//! Port of `execution/multi-agent-callback-routing.scenario.test.ts`: the deployment-shaped
//! callback loop for a multi-agent workspace (eve issue #839).
//!
//! Two named parent agents are mounted behind per-agent public route prefixes (`/eve/support`,
//! `/eve/billing`), exactly as a workspace deploy mounts them. The test wires the real pieces
//! end to end over live HTTP:
//!
//! 1. eve drives an emulation of Vercel's route engine from the generated Build Output config.
//!    adam's workspace deploy has a real router in that seat — the workspace gateway
//!    (`adam_host::workspace_gateway`, what `serve --workspace` puts on the public address) — so
//!    the deployment origin here *is* that gateway, with nothing simulated;
//! 2. the parent mints callback URLs through the real code paths: the remote-subagent session
//!    callback ([`start_remote_agent_session`]) and the connection hook URL ([`get_hook_url`]),
//!    over the callback base the member resolves from its public route prefix
//!    ([`resolve_workflow_callback_base_url_from`], eve's `EVE_PUBLIC_ROUTE_PREFIX` read);
//! 3. the remote side validates the callback metadata with the real create-session parser
//!    ([`parse_session_callback`]) and posts the settled turn through the real delivery path
//!    ([`resolve_initial_turn_caller`] → [`create_settled_turn_result`] → [`post_turn_callback`],
//!    eve's `notifyTurnCallerStep`);
//! 4. each parent service only serves its own prefix-stripped `/eve/v1/*` callback routes —
//!    anything else 404s, matching production.
//!
//! eve's suite shares one deployment across its cases and relies on their order for "keeps each
//! parent's callbacks on its own service"; Rust tests are independent, so that case drives both
//! agents' traffic itself on a fresh deployment.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use adam_channel::session_callback::{SessionCallbackParseResult, parse_session_callback};
use adam_context::keys::SESSION_ID_KEY;
use adam_context::{ContextContainer, share, with_context};
use adam_harness::authorization::{CALLBACK_BASE_URL_KEY, auth_hook_token, get_hook_url};
use adam_harness::types::HarnessSession;
use adam_host::workspace_gateway::{WorkspaceMount, serve_workspace_gateway};
use adam_protocol::routes::{
    create_eve_callback_route_path, create_eve_connection_callback_route_path, join_eve_route_path,
};
use adam_protocol::{JsonObject, JsonValue, RuntimeAgentDispatchRequest, TurnReplyTo};
use adam_runtime::types::ResolvedRuntimeRemoteAgentNode;
use adam_session::workflow_callback_url::resolve_workflow_callback_base_url_from;
use adam_subagents::callback_step::fire_session_callback;
use adam_subagents::http::ReqwestRemoteHttp;
use adam_subagents::invocation::SubagentParentContext;
use adam_subagents::parent_notification::{
    SettledTurnNotification, TurnLifecycle, create_settled_turn_result, post_turn_callback,
    resolve_initial_turn_caller,
};
use adam_subagents::remote_dispatch::{StartRemoteAgentSession, start_remote_agent_session};
use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde_json::json;

const AUTHORIZATION_ATTEMPT_ID: &str = "attempt-linear";

/// `DEPLOYMENT_AGENTS`: name and public route prefix (eve's Vercel service name is the gateway
/// mount here).
const DEPLOYMENT_AGENTS: [(&str, &str); 2] =
    [("support", "/eve/support"), ("billing", "/eve/billing")];

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedServiceRequest {
    method: String,
    service_path: String,
}

type Recorded = Arc<Mutex<Vec<RecordedServiceRequest>>>;

struct ServiceState {
    name: &'static str,
    requests: Recorded,
}

/// One parent service: records every request the gateway routes to it, and serves only its own
/// prefix-stripped framework callback routes.
async fn parent_service(
    State(state): State<Arc<ServiceState>>,
    request: Request,
) -> impl IntoResponse {
    let method = request.method().to_string();
    let service_path = request.uri().path().to_string();
    state.requests.lock().unwrap().push(RecordedServiceRequest {
        method: method.clone(),
        service_path: service_path.clone(),
    });
    let session_id = format!("{}-session", state.name);
    let callback_token = format!("{session_id}:callback-token");
    let serves_path = (method == "POST"
        && service_path == create_eve_callback_route_path(&callback_token))
        || (method == "GET"
            && service_path
                == create_eve_connection_callback_route_path(
                    "linear",
                    AUTHORIZATION_ATTEMPT_ID,
                    &auth_hook_token(&session_id),
                ));
    if !serves_path {
        return StatusCode::NOT_FOUND.into_response();
    }
    axum::Json(json!({ "ok": true })).into_response()
}

async fn listen(router: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    address
}

struct Deployment {
    origin: String,
    remote_agent_origin: String,
    service_requests: BTreeMap<&'static str, Recorded>,
    create_session_bodies: Arc<Mutex<Vec<JsonValue>>>,
    http: ReqwestRemoteHttp,
}

impl Deployment {
    async fn start() -> Self {
        let mut service_requests = BTreeMap::new();
        let mut mounts = Vec::new();
        for (name, _) in DEPLOYMENT_AGENTS {
            let requests: Recorded = Arc::default();
            let state = Arc::new(ServiceState {
                name,
                requests: Arc::clone(&requests),
            });
            let upstream = listen(Router::new().fallback(parent_service).with_state(state)).await;
            service_requests.insert(name, requests);
            mounts.push(WorkspaceMount {
                name: name.to_string(),
                upstream,
            });
        }
        // Deployment origin: the workspace gateway routes public paths to each member's
        // prefix-stripped `/eve/v1/*`; unrouted paths (a bare `/eve/v1` included) 404.
        let gateway = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", gateway.local_addr().unwrap());
        tokio::spawn(serve_workspace_gateway(
            gateway,
            mounts,
            std::future::pending(),
        ));

        // Remote subagent: records the create-session body and returns the eve channel's
        // canonical accepted response.
        let create_session_bodies: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let bodies = Arc::clone(&create_session_bodies);
        let remote = listen(Router::new().fallback(move |body: axum::Json<JsonValue>| {
            let bodies = Arc::clone(&bodies);
            async move {
                bodies.lock().unwrap().push(body.0);
                (
                    StatusCode::ACCEPTED,
                    axum::Json(json!({
                        "ok": true,
                        "sessionId": "remote-session-1",
                        "status": "accepted",
                    })),
                )
            }
        }))
        .await;

        Self {
            origin,
            remote_agent_origin: format!("http://{remote}"),
            service_requests,
            create_session_bodies,
            http: ReqwestRemoteHttp::new(reqwest::Client::new()),
        }
    }

    fn service_requests(&self, name: &str) -> Vec<RecordedServiceRequest> {
        self.service_requests[name].lock().unwrap().clone()
    }

    /// `stubAgentRuntimeEnvironment` + `resolveWorkflowCallbackBaseUrl(deploymentOrigin)`: the
    /// callback base an agent deployed behind `public_route_prefix` resolves.
    fn callback_base_url(&self, public_route_prefix: Option<&str>) -> String {
        resolve_workflow_callback_base_url_from(&self.origin, None, public_route_prefix)
    }

    /// `mintRemoteAgentCallback`: dispatches a remote subagent from `agent_name`'s session and
    /// returns the callback the remote received plus the remote session id.
    async fn mint_remote_agent_callback(
        &self,
        agent_name: &str,
        public_route_prefix: Option<&str>,
    ) -> (JsonObject, String) {
        let session_id = format!("{agent_name}-session");
        let callback_token = format!("{session_id}:callback-token");
        let body_count_before = self.create_session_bodies.lock().unwrap().len();

        let mut input = JsonObject::new();
        input.insert("message".into(), json!("run the report"));
        let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
            call_id: format!("call-{agent_name}"),
            description: "delegate research".into(),
            input,
            name: "research".into(),
            node_id: "agent/agents/research.ts".into(),
            remote_agent_name: "research".into(),
        };
        let remote = ResolvedRuntimeRemoteAgentNode {
            remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
            name: "research".into(),
            node_id: "agent/agents/research.ts".into(),
            description: "remote research agent".into(),
            auth: None,
            forward_principal: false,
            headers: None,
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: self.remote_agent_origin.clone(),
            source: adam_definitions::source_ref::ModuleSourceRef::new(
                "agent/agents/research.ts",
                "agent/agents/research",
            ),
        };
        let session = HarnessSession {
            continuation_token: format!("{session_id}:continuation"),
            session_id: session_id.clone(),
            ..Default::default()
        };
        let parent = SubagentParentContext {
            continuation_token: Some(callback_token),
            ..Default::default()
        };
        let callback_base_url = self.callback_base_url(public_route_prefix);
        let remote_session = start_remote_agent_session(
            &self.http,
            StartRemoteAgentSession {
                capabilities: None,
                before_dispatch: None,
                action: &action,
                auth: None,
                callback_base_url: Some(&callback_base_url),
                origin_audience: None,
                activity_observer: None,
                initiator_auth: None,
                operation_id: None,
                parent: Some(&parent),
                remote: &remote,
                session: &session,
                task_id: None,
            },
        )
        .await
        .expect("the remote accepts the session");

        let bodies = self.create_session_bodies.lock().unwrap();
        assert_eq!(bodies.len(), body_count_before + 1);
        let callback = bodies[body_count_before]["callback"]
            .as_object()
            .cloned()
            .expect("callback metadata");
        (callback, remote_session.session_id)
    }

    /// The remote conversation's first settled turn, delivered to the caller that created it
    /// (`resolveInitialTurnCallerStep` + `notifyTurnCallerStep`).
    async fn notify_turn_caller(
        &self,
        serialized_context: &JsonObject,
        lifecycle: TurnLifecycle,
        settled: SettledTurnNotification,
    ) -> Result<(), String> {
        let caller = resolve_initial_turn_caller(serialized_context)?.expect("a turn caller");
        let result = create_settled_turn_result(&caller, lifecycle, &settled);
        let TurnReplyTo::Callback { url, .. } = &caller.reply_to else {
            panic!("a callback-addressed caller");
        };
        post_turn_callback(&self.http, url, &result, "remote-session-1").await
    }

    /// `delivers the remote-subagent settled turn for <agent> through its public mount`.
    async fn delivers_the_remote_subagent_settled_turn(&self, name: &str, prefix: &str) {
        let (callback, remote_session_id) =
            self.mint_remote_agent_callback(name, Some(prefix)).await;
        let callback_token = format!("{name}-session:callback-token");

        assert_eq!(remote_session_id, "remote-session-1");
        assert_eq!(
            callback["url"],
            json!(format!(
                "{}{}",
                self.origin,
                join_eve_route_path(prefix, &create_eve_callback_route_path(&callback_token))
            ))
        );

        // Remote-side create-session validation (`channels/eve`): the prefixed URL must parse,
        // or the remote rejects with HTTP 400.
        assert!(matches!(
            parse_session_callback(&JsonValue::Object(callback.clone())),
            SessionCallbackParseResult::Ok(_)
        ));

        // The remote conversation's first settled turn must reach the parent service through
        // the deployment router and succeed.
        let mut session_callback = callback.clone();
        session_callback.insert("callId".into(), json!(format!("call-{name}")));
        session_callback.insert("subagentName".into(), json!("research"));
        let mut serialized_context = JsonObject::new();
        serialized_context.insert(
            "eve.sessionCallback".into(),
            JsonValue::Object(session_callback),
        );
        self.notify_turn_caller(
            &serialized_context,
            TurnLifecycle::Parked,
            SettledTurnNotification {
                output: json!("report done"),
                ..Default::default()
            },
        )
        .await
        .expect("the settled turn is delivered");

        assert!(
            self.service_requests(name)
                .contains(&RecordedServiceRequest {
                    method: "POST".into(),
                    service_path: create_eve_callback_route_path(&callback_token),
                })
        );
    }

    /// `resolves the connection hook URL for <agent> through its public mount`.
    async fn resolves_the_connection_hook_url(&self, name: &str, prefix: &str) {
        let session_id = format!("{name}-session");
        let mut container = ContextContainer::new();
        container.set(&SESSION_ID_KEY, session_id.clone());
        container.set(&CALLBACK_BASE_URL_KEY, self.callback_base_url(Some(prefix)));
        let ctx = share(container);

        let hook_url = with_context(&ctx, || get_hook_url("linear", AUTHORIZATION_ATTEMPT_ID))
            .expect("a hook URL");
        let service_path = create_eve_connection_callback_route_path(
            "linear",
            AUTHORIZATION_ATTEMPT_ID,
            &auth_hook_token(&session_id),
        );
        assert_eq!(
            hook_url,
            format!(
                "{}{}",
                self.origin,
                join_eve_route_path(prefix, &service_path)
            )
        );

        // The IdP redirect follows this URL from the user's browser.
        let response = reqwest::get(&hook_url).await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert!(
            self.service_requests(name)
                .contains(&RecordedServiceRequest {
                    method: "GET".into(),
                    service_path,
                })
        );
    }
}

// Loopback callbacks belong to a dev server. Give only the child test process that flag.
fn local_dev_child(test: &str) -> bool {
    if std::env::var("ADAM_CALLBACK_TEST_CHILD").as_deref() == Ok(test) {
        return false;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("ADAM_CALLBACK_TEST_CHILD", test)
        .env("ADAM_DEV", "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

#[tokio::test]
async fn delivers_the_remote_subagent_settled_turn_for_support_through_its_public_mount() {
    if local_dev_child(
        "delivers_the_remote_subagent_settled_turn_for_support_through_its_public_mount",
    ) {
        return;
    }
    let deployment = Deployment::start().await;
    deployment
        .delivers_the_remote_subagent_settled_turn("support", "/eve/support")
        .await;
}

#[tokio::test]
async fn delivers_the_remote_subagent_settled_turn_for_billing_through_its_public_mount() {
    if local_dev_child(
        "delivers_the_remote_subagent_settled_turn_for_billing_through_its_public_mount",
    ) {
        return;
    }
    let deployment = Deployment::start().await;
    deployment
        .delivers_the_remote_subagent_settled_turn("billing", "/eve/billing")
        .await;
}

#[tokio::test]
async fn resolves_the_connection_hook_url_for_support_through_its_public_mount() {
    if local_dev_child("resolves_the_connection_hook_url_for_support_through_its_public_mount") {
        return;
    }
    let deployment = Deployment::start().await;
    deployment
        .resolves_the_connection_hook_url("support", "/eve/support")
        .await;
}

#[tokio::test]
async fn resolves_the_connection_hook_url_for_billing_through_its_public_mount() {
    if local_dev_child("resolves_the_connection_hook_url_for_billing_through_its_public_mount") {
        return;
    }
    let deployment = Deployment::start().await;
    deployment
        .resolves_the_connection_hook_url("billing", "/eve/billing")
        .await;
}

#[tokio::test]
async fn keeps_each_parents_callbacks_on_its_own_service() {
    if local_dev_child("keeps_each_parents_callbacks_on_its_own_service") {
        return;
    }
    let deployment = Deployment::start().await;
    for (name, prefix) in DEPLOYMENT_AGENTS {
        deployment
            .delivers_the_remote_subagent_settled_turn(name, prefix)
            .await;
        deployment
            .resolves_the_connection_hook_url(name, prefix)
            .await;
    }
    // All traffic must have stayed on the minting agent's own service: support paths only on
    // support, billing paths only on billing.
    for (name, _) in DEPLOYMENT_AGENTS {
        let requests = deployment.service_requests(name);
        assert!(!requests.is_empty());
        for request in requests {
            assert!(
                request.service_path.contains(&format!("{name}-session")),
                "{name}: {request:?}"
            );
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Delivery-failure logging. eve spies on `console.error`; adam logs through `tracing`, so the
// case installs a thread-local subscriber that records each event's message and fields.
// ---------------------------------------------------------------------------------------------

type Captured = Arc<Mutex<Vec<BTreeMap<String, String>>>>;

struct CaptureSubscriber {
    events: Captured,
}

struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

impl tracing::field::Visit for FieldVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = BTreeMap::new();
        fields.insert("target".to_string(), event.metadata().target().to_string());
        fields.insert("level".to_string(), event.metadata().level().to_string());
        event.record(&mut FieldVisitor(&mut fields));
        self.events.lock().unwrap().push(fields);
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Clone, Copy, Debug)]
enum DeliveryKind {
    SessionCompleted,
    TurnCompleted,
    TurnFailed,
}

impl DeliveryKind {
    fn wire(self) -> &'static str {
        match self {
            Self::SessionCompleted => "session.completed",
            Self::TurnCompleted => "turn.completed",
            Self::TurnFailed => "turn.failed",
        }
    }
}

/// `logs %s delivery failures when the public route prefix is absent`.
async fn logs_delivery_failures_when_the_public_route_prefix_is_absent(kind: DeliveryKind) {
    let deployment = Deployment::start().await;
    let events: Captured = Arc::default();
    let _guard = tracing::subscriber::set_default(CaptureSubscriber {
        events: Arc::clone(&events),
    });

    let (callback, _) = deployment.mint_remote_agent_callback("support", None).await;

    // Without the prefix the minted URL targets the bare /eve/v1 path that nothing serves in
    // multi-agent mode — the exact production failure.
    assert_eq!(
        callback["url"],
        json!(format!(
            "{}{}",
            deployment.origin,
            create_eve_callback_route_path("support-session:callback-token")
        ))
    );
    let mut session_callback = callback.clone();
    session_callback.insert("callId".into(), json!("call-support"));
    session_callback.insert("subagentName".into(), json!("research"));
    session_callback.insert("taskId".into(), json!("task-support"));
    let mut serialized_context = JsonObject::new();
    serialized_context.insert("eve.sessionId".into(), json!("remote-session-1"));
    serialized_context.insert(
        "eve.sessionCallback".into(),
        JsonValue::Object(session_callback),
    );

    let delivered = match kind {
        DeliveryKind::SessionCompleted => {
            fire_session_callback(
                &deployment.http,
                &serialized_context,
                Some(&json!("report done")),
                None,
                None,
            )
            .await
        }
        DeliveryKind::TurnCompleted | DeliveryKind::TurnFailed => {
            let settled = if matches!(kind, DeliveryKind::TurnFailed) {
                SettledTurnNotification {
                    output: json!({ "message": "private failure" }),
                    is_error: true,
                    usage: None,
                }
            } else {
                SettledTurnNotification {
                    output: json!("report done"),
                    ..Default::default()
                }
            };
            deployment
                .notify_turn_caller(&serialized_context, TurnLifecycle::Terminal, settled)
                .await
        }
    };
    let error = delivered.expect_err("the bare /eve/v1 callback is not served");
    assert!(error.contains("callback failed with HTTP 404"), "{error}");

    let captured = events.lock().unwrap().clone();
    let failures: Vec<_> = captured
        .iter()
        .filter(|fields| {
            fields.get("message").map(String::as_str) == Some("callback delivery failed")
        })
        .collect();
    assert_eq!(failures.len(), 1, "{captured:#?}");
    let failure = failures[0];
    let field = |name: &str| failure.get(name).map(String::as_str);
    assert_eq!(field("target"), Some("eve::execution.session-callback"));
    assert_eq!(field("level"), Some("ERROR"));
    assert_eq!(field("kind"), Some(kind.wire()));
    assert_eq!(field("call_id"), Some("call-support"));
    assert_eq!(field("callback_origin"), Some(deployment.origin.as_str()));
    assert_eq!(field("callback_path"), Some("/eve/v1/callback/[redacted]"));
    assert_eq!(field("status_code"), Some("404"));
    // eve inspects every `console.error` call; the error-level events are adam's equivalent.
    let errors: Vec<_> = captured
        .iter()
        .filter(|fields| fields.get("level").map(String::as_str) == Some("ERROR"))
        .collect();
    let logged = format!("{errors:?}");
    assert!(!logged.contains("callback-token"), "{logged}");
    assert!(!logged.contains("private"), "{logged}");
}

#[tokio::test]
async fn logs_session_completed_delivery_failures_when_the_public_route_prefix_is_absent() {
    if local_dev_child(
        "logs_session_completed_delivery_failures_when_the_public_route_prefix_is_absent",
    ) {
        return;
    }
    logs_delivery_failures_when_the_public_route_prefix_is_absent(DeliveryKind::SessionCompleted)
        .await;
}

#[tokio::test]
async fn logs_turn_completed_delivery_failures_when_the_public_route_prefix_is_absent() {
    if local_dev_child(
        "logs_turn_completed_delivery_failures_when_the_public_route_prefix_is_absent",
    ) {
        return;
    }
    logs_delivery_failures_when_the_public_route_prefix_is_absent(DeliveryKind::TurnCompleted)
        .await;
}

#[tokio::test]
async fn logs_turn_failed_delivery_failures_when_the_public_route_prefix_is_absent() {
    if local_dev_child("logs_turn_failed_delivery_failures_when_the_public_route_prefix_is_absent")
    {
        return;
    }
    logs_delivery_failures_when_the_public_route_prefix_is_absent(DeliveryKind::TurnFailed).await;
}
