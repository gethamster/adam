//! Actual ask hooks, authenticated Eve answer acceptance, static forwarding and SQLite replay.
mod bundle;
mod fixture;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::http::{ChannelRequest, ChannelResponse, ResponseBody};
use adam_channel::routes::{RouteDefinition, RouteHandler, RouteHandlerArgs};
use adam_channel_auth::AuthFn;
use adam_channel_eve::EveChannelInput;
use adam_channel_eve::framework_routes::FrameworkRouteHandlers;
use adam_definitions::BoxFuture;
use adam_protocol::{
    InputResponse, JsonValue, RemoteWorkflowAnswerTarget, ResponderIdentity, TaskInboundAnswerInput,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::with_bundled_compiled_artifacts;
use adam_session::tasks::child::deliver_task_input_responses_step;
use adam_session::tasks::child::notify::remote_task_input_delivery;
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::http::{
    HttpRequest, HttpResponse, HttpResult, RedirectPolicy, RemoteHttp, ReqwestRemoteHttp,
};
use adam_subagents::proxied_deliver::ProxiedDeliverTransport;
use adam_subagents::runtime::{SubagentChildRuntime, install_subagent_runtime};
use http::{Method, StatusCode};
use parking_lot::Mutex;
use serde_json::json;

use super::support::Harness;
use fixture::{Ask, CAPABILITY, OPERATION, actor};

const PATH: &str = "/eve/v1/task-input/:token";

fn input_auth(trusted: bool) -> AuthFn {
    AuthFn::new(|request| async move {
        Ok(match request.header("authorization") {
            Some("Bearer fixture-router") => Some(actor("router")),
            Some("Bearer answerer") => Some(actor("answerer")),
            _ => None,
        })
    })
    .with_workflow_responder_forwarding(move |_, caller| {
        let allow = trusted && caller.principal_id == "router";
        async move { Ok(Some(allow)) }
    })
}

struct AnswerRoute {
    handler: RouteHandler,
    args: RouteHandlerArgs,
}
impl AnswerRoute {
    fn new(ask: &Ask, trusted: bool) -> Self {
        let harness = Harness::new(EveChannelInput::new(vec![input_auth(trusted)]));
        let handler = harness
            .channel
            .routes
            .iter()
            .find_map(|route| match route {
                RouteDefinition::Http(route) if route.path == PATH => Some(route.handler.clone()),
                _ => None,
            })
            .unwrap();
        let mut args = harness.args(BTreeMap::from([("token".into(), CAPABILITY.into())]));
        args.extensions.insert(FrameworkRouteHandlers {
            task_input: Some(adam_subagents::task_input_route::task_input_route_handler(
                ask.engine.clone(),
            )),
            ..Default::default()
        });
        Self { handler, args }
    }
    async fn send(&self, body: JsonValue, authorization: Option<&str>) -> ChannelResponse {
        let request = ChannelRequest::new(
            Method::POST,
            answer_url("https://remote.test").parse().unwrap(),
        )
        .with_json_body(&body);
        let request = match authorization {
            Some(value) => request.with_header("authorization", value),
            None => request,
        };
        (self.handler)(request, self.args.clone()).await.unwrap()
    }
}

fn answer_url(base: &str) -> String {
    adam_subagents::remote_route_url::create_remote_agent_route_url(
        base,
        &adam_protocol::routes::create_eve_task_input_route_path(CAPABILITY),
    )
    .unwrap()
}

fn response() -> InputResponse {
    InputResponse {
        option_id: Some("yes".into()),
        request_id: "question-1".into(),
        text: Some("Ship it".into()),
    }
}

fn task_answer(reply: &str) -> TaskInboundAnswerInput {
    TaskInboundAnswerInput {
        forwarding_id: None,
        workflow_responder: None,
        remote_target: None,
        auth: Some(serde_json::to_value(actor("answerer")).unwrap()),
        child_continuation_token: reply.into(),
        child_session_inbox: None,
        child_response_url: None,
        input_responses: vec![response()],
        kind: Default::default(),
        task_id: "task-1".into(),
    }
}

#[tokio::test]
async fn direct_task_answer_returns_verified_public_responder_after_cold_replay() {
    let mut ask = Ask::parked().await;
    ask.reopen().await;
    // The task controller forwards accepted delivery provenance, rather than the workflow requester.
    let request = ChannelRequest::new(Method::POST, "https://local.test/answer".parse().unwrap())
        .with_header("authorization", "Bearer answerer");
    let accepted = match adam_channel_auth::route_auth(&request, &[input_auth(false)])
        .await
        .unwrap()
    {
        adam_channel::http::Outcome::Value(auth) => auth,
        _ => panic!("fixture answerer rejected"),
    };
    let mut answer = task_answer(&ask.reply);
    answer.auth = Some(serde_json::to_value(accepted).unwrap());
    deliver_task_input_responses_step(
        &ask.engine,
        "parent",
        None,
        &answer,
        Some("body"),
        &["question-1".into()],
    )
    .await
    .unwrap();
    ask.reopen().await;
    ask.result(Some("answerer")).await;
}

#[tokio::test]
async fn authenticated_local_http_answer_is_proxied_to_ask_without_changing_requester() {
    let mut ask = Ask::parked().await;
    ask.reopen().await;
    let route = AnswerRoute::new(&ask, false);
    let body = json!({"inputResponses":[{"requestId":"question-1","text":"yes","responder":{"principalId":"forged"}}]});
    assert_eq!(
        route.send(body, Some("Bearer answerer")).await.status,
        StatusCode::ACCEPTED
    );
    let delivery = ask.accepted_delivery().await;
    assert_eq!(
        delivery.workflow_responder.as_ref().unwrap().principal_id,
        "answerer"
    );
    ask.proxy(delivery).await;
    ask.reopen().await;
    ask.result(Some("answerer")).await;
}

#[tokio::test]
async fn capability_and_forged_forwarding_never_fabricate_authenticated_answerers() {
    let ask = Ask::parked().await;
    let route = AnswerRoute::new(&ask, false);
    let claim = ResponderIdentity::from(&actor("victim"));
    assert_eq!(
        route
            .send(
                json!({"inputResponses":[response()],"responder":claim}),
                Some("Bearer fixture-router")
            )
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(route.send(json!({"inputResponses":[response()],"responder":{"authenticator":"x","principalId":"victim","principalType":"user","attributes":{"secret":"x"}}}),Some("Bearer fixture-router")).await.status,StatusCode::BAD_REQUEST);
    // Neither rejected assertion consumed the pending input hook.
    assert_eq!(
        route
            .send(json!({"inputResponses":[response()]}), None)
            .await
            .status,
        StatusCode::ACCEPTED
    );
    let delivery = ask.accepted_delivery().await;
    assert!(delivery.workflow_responder.is_none());
    ask.proxy(delivery).await;
    ask.result(None).await;
}

struct Bridge {
    route: AnswerRoute,
    requests: Mutex<Vec<HttpRequest>>,
}

/// Inspects the retained descriptor at the real parent router's transport boundary.
struct OwnerCheckedTransport(Arc<SubagentChildRuntime>);
impl ProxiedDeliverTransport for OwnerCheckedTransport {
    fn send_task_answer<'a>(
        &'a self,
        _: &'a str,
        _: TaskInboundAnswerInput,
    ) -> BoxFuture<
        'a,
        adam_session::error::SessionResult<adam_subagents::proxied_deliver::TaskAnswerDelivery>,
    > {
        unreachable!("direct remote child")
    }
    fn resume_answer_hook<'a>(
        &'a self,
        _: &'a str,
        _: Vec<InputResponse>,
    ) -> BoxFuture<'a, adam_session::error::SessionResult<()>> {
        unreachable!("remote child")
    }
    fn resume_child_inbox<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a adam_protocol::inbox::SessionInboxAddress>,
        _: adam_protocol::DeliverHookPayload,
    ) -> BoxFuture<
        'a,
        adam_session::error::SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>,
    > {
        unreachable!("remote child")
    }
    fn post_remote_answers<'a>(
        &'a self,
        _: &'a str,
        _: Vec<InputResponse>,
    ) -> BoxFuture<
        'a,
        adam_session::error::SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>,
    > {
        unreachable!("attributed transport required")
    }
    fn post_remote_answers_with_responder<'a>(
        &'a self,
        parent_session_id: &'a str,
        url: &'a str,
        responses: Vec<InputResponse>,
        responder: Option<ResponderIdentity>,
        child_token: &'a str,
        target: Option<RemoteWorkflowAnswerTarget>,
    ) -> BoxFuture<
        'a,
        adam_session::error::SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>,
    > {
        assert_eq!(
            target
                .as_ref()
                .and_then(|target| target.owner_node_id.as_deref()),
            Some(adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID)
        );
        self.0.post_remote_answers_with_responder(
            parent_session_id,
            url,
            responses,
            responder,
            child_token,
            target,
        )
    }
}

#[tokio::test]
async fn remote_proxy_binds_credentials_to_the_retained_parent_runtime_node() {
    use adam_context::{ContextContainer, serialize_context};
    use adam_harness::handles::store::{
        AgentAddress, AgentHandle, AgentIdentity, CredentialResolverRef, write_handles,
    };
    use adam_harness::proxy_input_requests::{ProxyInputRequest, upsert_proxy_input_requests};
    use adam_harness::types::HarnessSession;
    use adam_protocol::{
        DeliverHookPayload, DeliverPayload, InputRequestKind, SubagentInputRequestOwner,
    };
    let ask = Ask::parked().await;
    let bridge = Arc::new(Bridge {
        route: AnswerRoute::new(&ask, true),
        requests: Mutex::new(Vec::new()),
    });
    let runtime = SubagentChildRuntime::new(
        SubagentTierConfig::new(
            ask.engine.clone(),
            RuntimeCompiledArtifactsSource::bundled(),
        )
        .with_http(bridge),
    );
    let parent = upsert_proxy_input_requests(
        &HarnessSession {
            session_id: "parent-session".into(),
            continuation_token: "parent-token".into(),
            ..Default::default()
        },
        &[(
            "question-1".into(),
            ProxyInputRequest {
                input_source: None,
                remote_interaction: None,
                request_owner: Some(SubagentInputRequestOwner {
                    call_id: "call-child".into(),
                    child_session_id: "remote-child".into(),
                    turn_id: "child-turn".into(),
                }),
                answer_hook: None,
                batch: None,
                child_continuation_token: OPERATION.into(),
                child_session_inbox: None,
                child_request_id: None,
                child_response_url: Some(answer_url("https://remote.test")),
                kind: InputRequestKind::Question,
                question: None,
                task_id: None,
            },
        )],
        OPERATION,
    );
    let parent = write_handles(
        &parent,
        vec![AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "ag_child:1".into(),
                name: "child".into(),
                node_id: "child".into(),
            },
            operation_id: "operation-child".into(),
            call_id: Some("call-child".into()),
            owner_id: "workflow-owner".into(),
            address: AgentAddress::Remote {
                session_id: "remote-child".into(),
                url: "https://remote.test".into(),
                callback_base_url: "https://parent.test".into(),
                credential_resolver: Some(CredentialResolverRef {
                    resolver_id: Some("child".into()),
                }),
            },
        }],
    )
    .unwrap();
    let resolutions = Arc::new(AtomicUsize::new(0));
    with_bundled_compiled_artifacts(
        bundle::bundle("https://remote.test", resolutions.clone()),
        None,
        async {
            let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
                &RuntimeCompiledArtifactsSource::bundled(),
                None,
            )
            .await
            .unwrap();
            let mut context = ContextContainer::new();
            context.set(&adam_runtime::runtime_context_keys::BUNDLE_KEY, bundle);
            let serialized = serialize_context(&context).unwrap();
            let request =
                ChannelRequest::new(Method::POST, "https://parent.test/answer".parse().unwrap())
                    .with_header("authorization", "Bearer answerer");
            let adam_channel::http::Outcome::Value(auth) =
                adam_channel_auth::route_auth(&request, &[input_auth(false)])
                    .await
                    .unwrap()
            else {
                panic!("verified answerer")
            };
            let delivery = DeliverHookPayload {
                auth: Some(Some(auth)),
                payloads: vec![DeliverPayload {
                    input_responses: Some(vec![response()]),
                    ..Default::default()
                }],
                ..Default::default()
            };
            adam_subagents::proxied_deliver::route_proxied_deliver(
                &OwnerCheckedTransport(runtime),
                &serialized,
                &adam_session::durable_session_store::create_durable_session_state(&parent),
                delivery,
                &[],
                std::sync::Arc::new(|_input| {
                    Box::pin(async {
                        Ok(
                            adam_session::child_session_runtime::SessionEventPublicationResult {
                                transition: Default::default(),
                                cancelled: false,
                            },
                        )
                    })
                }),
            )
            .await
            .unwrap();
        },
    )
    .await;
    assert_eq!(resolutions.load(Ordering::SeqCst), 1);
    let delivery = ask.accepted_delivery().await;
    ask.proxy(delivery).await;
    ask.result(Some("answerer")).await;
}
impl RemoteHttp for Bridge {
    fn send<'a>(&'a self, request: HttpRequest) -> BoxFuture<'a, HttpResult<HttpResponse>> {
        Box::pin(async move {
            assert_eq!(request.redirect, RedirectPolicy::Error);
            let mut inbound = ChannelRequest::new(Method::POST, request.url.parse().unwrap())
                .with_body(request.body.clone().unwrap_or_default());
            for (key, value) in &request.headers {
                inbound.headers.insert(
                    http::header::HeaderName::from_bytes(key.as_bytes()).unwrap(),
                    http::HeaderValue::from_str(value).unwrap(),
                );
            }
            self.requests.lock().push(request);
            let response = (self.route.handler)(inbound, self.route.args.clone())
                .await
                .unwrap();
            let ResponseBody::Bytes(bytes) = response.body else {
                panic!("buffered response")
            };
            Ok(HttpResponse {
                status: response.status.as_u16(),
                body: String::from_utf8(bytes.to_vec()).unwrap(),
            })
        })
    }
}

#[tokio::test]
async fn static_remote_controller_authenticates_forwarder_and_replays_public_answer() {
    let mut ask = Ask::parked().await;
    ask.reopen().await;
    let bridge = Arc::new(Bridge {
        route: AnswerRoute::new(&ask, true),
        requests: Mutex::new(Vec::new()),
    });
    install_subagent_runtime(
        SubagentTierConfig::new(
            ask.engine.clone(),
            RuntimeCompiledArtifactsSource::bundled(),
        )
        .with_http(bridge.clone()),
    );
    let remote = remote_task_input_delivery().unwrap();
    let resolutions = Arc::new(AtomicUsize::new(0));
    let mut answer = task_answer(OPERATION);
    answer.child_response_url = Some(answer_url("https://remote.test"));
    answer.remote_target = Some(RemoteWorkflowAnswerTarget {
        parent_session_id: None,
        child_session_id: None,
        call_id: None,
        owner_node_id: Some(adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into()),
        name: "child".into(),
        url: "https://remote.test".into(),
        resolver_id: "child".into(),
    });
    with_bundled_compiled_artifacts(
        bundle::bundle("https://remote.test", resolutions.clone()),
        None,
        deliver_task_input_responses_step(
            &ask.engine,
            "parent",
            Some(remote.as_ref()),
            &answer,
            None,
            &["question-1".into()],
        ),
    )
    .await
    .unwrap();
    assert_eq!(resolutions.load(Ordering::SeqCst), 1);
    {
        let requests = bridge.requests.lock();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].headers["authorization"],
            "Bearer fixture-router"
        );
        assert!(
            !requests[0]
                .body
                .as_ref()
                .unwrap()
                .contains("never-forward-private-canary")
        );
    }
    ask.reopen().await;
    let delivery = ask.accepted_delivery().await;
    ask.proxy(delivery).await;
    ask.reopen().await;
    ask.result(Some("answerer")).await;
}

#[tokio::test]
async fn static_forwarding_refuses_destination_drift_before_credentials_and_redirect_delivery() {
    let ask = Ask::parked().await;
    let resolutions = Arc::new(AtomicUsize::new(0));
    let bridge = Arc::new(Bridge {
        route: AnswerRoute::new(&ask, true),
        requests: Mutex::new(Vec::new()),
    });
    let runtime = SubagentChildRuntime::new(
        SubagentTierConfig::new(
            ask.engine.clone(),
            RuntimeCompiledArtifactsSource::bundled(),
        )
        .with_http(bridge.clone()),
    );
    let target = RemoteWorkflowAnswerTarget {
        parent_session_id: None,
        child_session_id: None,
        call_id: None,
        owner_node_id: Some(adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into()),
        name: "child".into(),
        url: "https://remote.test".into(),
        resolver_id: "child".into(),
    };
    with_bundled_compiled_artifacts(
        bundle::bundle("https://remote.test", resolutions.clone()),
        None,
        async {
            for url in [
                format!("https://foreign.test/eve/v1/task-input/{CAPABILITY}"),
                format!("https://remote.test/other/{CAPABILITY}"),
                format!("https://remote.test/eve/v1/task-input/{CAPABILITY}?redirect=foreign"),
            ] {
                assert!(
                    runtime
                        .post_remote_answers_with_responder(
                            "parent",
                            &url,
                            vec![response()],
                            Some(ResponderIdentity::from(&actor("answerer"))),
                            OPERATION,
                            Some(target.clone())
                        )
                        .await
                        .is_err()
                );
            }
            for mismatch in [
                RemoteWorkflowAnswerTarget {
                    owner_node_id: None,
                    ..target.clone()
                },
                RemoteWorkflowAnswerTarget {
                    owner_node_id: Some("missing-parent-owner".into()),
                    ..target.clone()
                },
                RemoteWorkflowAnswerTarget {
                    name: "other".into(),
                    ..target.clone()
                },
                RemoteWorkflowAnswerTarget {
                    url: "https://foreign.test".into(),
                    ..target.clone()
                },
                RemoteWorkflowAnswerTarget {
                    resolver_id: "dynamic-opening-step".into(),
                    ..target.clone()
                },
            ] {
                assert!(
                    runtime
                        .post_remote_answers_with_responder(
                            "parent",
                            &answer_url(&mismatch.url),
                            vec![response()],
                            Some(ResponderIdentity::from(&actor("answerer"))),
                            OPERATION,
                            Some(mismatch)
                        )
                        .await
                        .is_err()
                );
            }
        },
    )
    .await;
    assert_eq!(resolutions.load(Ordering::SeqCst), 0);
    assert!(bridge.requests.lock().is_empty());

    let origin = wiremock::MockServer::start().await;
    let foreign = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(
            wiremock::ResponseTemplate::new(307)
                .insert_header("location", format!("{}/foreign", foreign.uri())),
        )
        .mount(&origin)
        .await;
    let runtime = SubagentChildRuntime::new(
        SubagentTierConfig::new(
            ask.engine.clone(),
            RuntimeCompiledArtifactsSource::bundled(),
        )
        .with_http(Arc::new(ReqwestRemoteHttp::default())),
    );
    let target = RemoteWorkflowAnswerTarget {
        parent_session_id: None,
        child_session_id: None,
        call_id: None,
        owner_node_id: Some(adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into()),
        name: "child".into(),
        url: origin.uri(),
        resolver_id: "child".into(),
    };
    let url = answer_url(&origin.uri());
    let result = with_bundled_compiled_artifacts(
        bundle::bundle(&origin.uri(), resolutions.clone()),
        None,
        runtime.post_remote_answers_with_responder(
            "parent",
            &url,
            vec![response()],
            Some(ResponderIdentity::from(&actor("answerer"))),
            OPERATION,
            Some(target),
        ),
    )
    .await;
    assert!(result.is_err(), "redirect must be refused");
    let requests = origin.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].headers["authorization"],
        "Bearer fixture-router"
    );
    assert!(
        foreign.received_requests().await.unwrap().is_empty(),
        "foreign destination received no credentials or answer"
    );
}
