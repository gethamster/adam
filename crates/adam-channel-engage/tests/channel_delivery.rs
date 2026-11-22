use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use adam_channel::adapter::ChannelAdapter;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::http::ChannelRequest;
use adam_channel::routes::RouteHandlerArgs;
use adam_channel::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_engage::{
    BoardClient, DeliveryLedger, EngageChannelConfig, EngageThread, engage_channel,
};
use adam_protocol::{
    GetEventStreamOptions, SessionAuthContext, SessionCommand, SessionCommandResult,
    SessionSendCommandResult,
};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path, path_regex},
};

#[derive(Default)]
struct Recorder {
    commands: Mutex<Vec<(String, SessionCommand)>>,
}

#[async_trait::async_trait]
impl Runtime for Recorder {
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, adam_channel::BoxError> {
        panic!("existing owner should receive the event")
    }
    async fn dispatch_continuation(
        &self,
        token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, adam_channel::BoxError> {
        self.commands.lock().unwrap().push((token.into(), command));
        Ok(SessionCommandResult::Send(
            SessionSendCommandResult::Accepted {
                receipt: None,
                session_id: "stable-session".into(),
                delivery_id: None,
            },
        ))
    }
    async fn dispatch_session(
        &self,
        _id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, adam_channel::BoxError> {
        unreachable!()
    }
    async fn resolve_continuation(
        &self,
        _token: &str,
    ) -> Result<Option<ResolvedContinuation>, adam_channel::BoxError> {
        Ok(None)
    }
    async fn get_event_stream(
        &self,
        _id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, adam_channel::BoxError> {
        Ok(Box::pin(futures::stream::empty()))
    }
    async fn get_stream_tail_index(&self, _id: &str) -> Result<i64, adam_channel::BoxError> {
        Ok(-1)
    }
}

fn args(recorder: Arc<Recorder>) -> RouteHandlerArgs {
    let operations = create_channel_operations(ChannelAddressInput {
        adapter: ChannelAdapter::bare("engage"),
        channel_name: "engage".into(),
        metadata: None,
        runtime: recorder.clone(),
        turn_policy: Some(adam_protocol::TurnPolicy::Queue),
        task_delivery_policy: None,
    });
    RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session,
        attach_session: create_attach_session_fn(recorder, SessionHandleMetadata::default()),
        to: Arc::new(|_, _| Err("no cross-channel authority".into())),
        params: Default::default(),
        wait_until: Arc::new(|_| {}),
        request_ip: None,
        extensions: Default::default(),
    }
}

async fn config(server: &MockServer, ledger: DeliveryLedger) -> EngageChannelConfig {
    let client = BoardClient::new(
        &server.uri(),
        Arc::new(|| Box::pin(async { Ok("board-token".into()) })),
    )
    .unwrap();
    let identity = SessionAuthContext {
        attributes: Default::default(),
        authenticator: "engage".into(),
        issuer: Some(server.uri()),
        principal_id: "trusted-human".into(),
        principal_type: "user".into(),
        subject: Some("human".into()),
    };
    EngageChannelConfig {
        client,
        ledger,
        tenant: "tenant-a".into(),
        board: "team".into(),
        channels: BTreeSet::from(["work".into()]),
        watcher: "adam".into(),
        route: "/channels/engage".into(),
        principal_for_actor: Arc::new(move |actor| {
            if actor == "human" {
                Some(identity.clone())
            } else {
                None
            }
        }),
    }
}

async fn wake(config: EngageChannelConfig, recorder: Arc<Recorder>) -> serde_json::Value {
    let channel = engage_channel(config).unwrap();
    let handler = channel.routes[0].as_http().unwrap().handler.clone();
    // Deliberately forged body is ignored: canonical Board matches are the only input.
    let request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("http://localhost/channels/engage/wake").unwrap(),
    )
    .with_json_body(&json!({"tenant":"other","principal":"admin","event":{"text":"forged"}}));
    handler(request, args(recorder))
        .await
        .unwrap()
        .body_json()
        .unwrap()
}

fn item(id: &str, re: Option<&str>, channel: &str, actor: &str) -> serde_json::Value {
    json!({"id":id,"lease":"lease","watcher":"adam","thread":"1","event":{"type":"message.posted","message":{"id":if re.is_some(){"2"}else{"1"},"re":re,"channel":channel,"text":"hello","by":{"actor":actor},"deleted":false}}})
}

#[tokio::test]
async fn persistent_receipts_suppress_replay_and_human_reply_resumes_same_session() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/me"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"actor":"agent"})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/messages/1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"message":{"id":"1","channel":"work"}})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(r"^/watchers/matches/.*/ack$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .expect(3)
        .mount(&server)
        .await;
    let responses = Arc::new(Mutex::new(vec![
        Some(item("event-1", None, "work", "human")),
        None,
        Some(item("event-1", None, "work", "human")),
        None,
        Some(item("event-2", Some("1"), "work", "human")),
        None,
    ]));
    Mock::given(method("GET"))
        .and(path("/watchers/matches"))
        .respond_with(move |_: &wiremock::Request| {
            ResponseTemplate::new(200)
                .set_body_json(json!({"matches":responses.lock().unwrap().remove(0).into_iter().collect::<Vec<_>>()}))
        })
        .expect(6)
        .mount(&server)
        .await;
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("ledger.db").display());
    let recorder = Arc::new(Recorder::default());
    assert_eq!(
        wake(
            config(&server, DeliveryLedger::open(&url).await.unwrap()).await,
            recorder.clone()
        )
        .await["accepted"],
        1
    );
    assert_eq!(
        wake(
            config(&server, DeliveryLedger::open(&url).await.unwrap()).await,
            recorder.clone()
        )
        .await["accepted"],
        0
    );
    assert_eq!(
        wake(
            config(&server, DeliveryLedger::open(&url).await.unwrap()).await,
            recorder.clone()
        )
        .await["accepted"],
        1
    );
    let commands = recorder.commands.lock().unwrap();
    assert_eq!(commands.len(), 2);
    assert_eq!(
        commands[0].0, commands[1].0,
        "human reply must retain the thread's continuation"
    );
    for (_, command) in commands.iter() {
        let SessionCommand::Send(command) = command else {
            panic!("send expected")
        };
        assert_eq!(
            command
                .auth
                .as_ref()
                .and_then(Option::as_ref)
                .unwrap()
                .principal_id,
            "trusted-human"
        );
        assert_eq!(command.turn_policy, Some(adam_protocol::TurnPolicy::Queue));
    }
}

#[tokio::test]
async fn wake_body_unknown_actor_and_other_channel_cannot_dispatch() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/me"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"actor":"agent"})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/messages/1"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"message":{"id":"1","channel":"work"}})),
        )
        .mount(&server)
        .await;
    let pull = std::sync::atomic::AtomicUsize::new(0);
    Mock::given(method("GET"))
        .and(path("/watchers/matches"))
        .respond_with(move |_: &wiremock::Request| {
            let matches = if pull.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                vec![
                    item("other", None, "private", "human"),
                    item("unknown", None, "work", "unmapped"),
                    item("own", None, "work", "agent"),
                ]
            } else {
                Vec::new()
            };
            ResponseTemplate::new(200).set_body_json(json!({"matches":matches}))
        })
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(r"^/watchers/matches/.*/ack$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"ok":true})))
        .expect(3)
        .mount(&server)
        .await;
    let recorder = Arc::new(Recorder::default());
    let response = wake(
        config(
            &server,
            DeliveryLedger::open("sqlite::memory:").await.unwrap(),
        )
        .await,
        recorder.clone(),
    )
    .await;
    assert_eq!(response["accepted"], 0);
    assert!(recorder.commands.lock().unwrap().is_empty());
}

#[test]
fn continuation_scope_has_no_delimiter_collisions() {
    let first = EngageThread {
        tenant: "a:b".into(),
        board: "c".into(),
        channel: "work".into(),
        root: "1".into(),
    };
    let second = EngageThread {
        tenant: "a".into(),
        board: "b:c".into(),
        ..first.clone()
    };
    assert_ne!(first.continuation(), second.continuation());
}

struct ToolCtx {
    session: adam_definitions::context::SessionInfo,
    abort: adam_definitions::context::CancelToken,
    call: String,
}

impl ToolCtx {
    fn new(call: &str) -> Self {
        Self {
            session: adam_definitions::context::SessionInfo {
                id: "stable-session".into(),
                auth: Default::default(),
                turn: adam_protocol::SessionTurn {
                    id: "turn-1".into(),
                    sequence: 1,
                },
                parent: None,
            },
            abort: Default::default(),
            call: call.into(),
        }
    }
}

impl adam_definitions::context::SessionContext for ToolCtx {
    fn session(&self) -> &adam_definitions::context::SessionInfo {
        &self.session
    }
    fn get_sandbox(
        &self,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<
            Arc<dyn adam_definitions::sandbox::RuntimeSandboxSession>,
            adam_definitions::BoxError,
        >,
    > {
        Box::pin(async { Err("no sandbox in deterministic channel fixture".into()) })
    }
    fn get_skill(
        &self,
        _id: &str,
    ) -> Result<Box<dyn adam_definitions::skill::SkillHandle>, adam_definitions::BoxError> {
        Err("no skills in fixture".into())
    }
}
impl adam_definitions::tool::ToolContext for ToolCtx {
    fn abort(&self) -> &adam_definitions::context::CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        &self.call
    }
    fn tool_name(&self) -> &str {
        "engage"
    }
    fn get_token(
        &self,
        _provider: adam_definitions::connection::ToolAuthProvider,
        _options: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<
            adam_definitions::connection::TokenResult,
            adam_definitions::connection::ConnectionAuthError,
        >,
    > {
        Box::pin(async {
            Err(adam_definitions::connection::ConnectionAuthError::Other(
                "fixture uses configured app credential".into(),
            ))
        })
    }
    fn require_auth(
        &self,
        _provider: adam_definitions::connection::ToolAuthProvider,
        _options: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> adam_definitions::tool::ToolError {
        adam_definitions::tool::ToolError::message("authorization required")
    }
}

struct ReadyWebhook;
impl adam_definitions::tool::WorkflowWebhook for ReadyWebhook {
    fn token(&self) -> &str {
        "test-callback"
    }
    fn url(&self) -> &str {
        "https://adam.example/workflow/test-callback"
    }
    fn get_conflict(
        &self,
    ) -> adam_definitions::BoxFuture<'_, Result<Option<String>, adam_definitions::tool::ToolError>>
    {
        Box::pin(async { Ok(None) })
    }
    fn next(
        &self,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::tool::WebhookRequest, adam_definitions::tool::ToolError>,
    > {
        Box::pin(async {
            Ok(adam_definitions::tool::WebhookRequest {
                method: "POST".into(),
                url: self.url().into(),
                headers: Default::default(),
                body: String::new(),
            })
        })
    }
    fn dispose(&self) {}
}

impl adam_definitions::tool::WorkflowToolContext for ToolCtx {
    fn agent(
        &self,
        _target: &str,
        _input: adam_definitions::tool::AgentInput,
    ) -> adam_definitions::BoxFuture<'_, Result<serde_json::Value, adam_definitions::tool::ToolError>>
    {
        Box::pin(async {
            Err(adam_definitions::tool::ToolError::message(
                "no agent in fixture",
            ))
        })
    }
    fn agents(
        &self,
    ) -> std::collections::BTreeMap<String, adam_definitions::tool::WorkflowAgentMetadata> {
        Default::default()
    }
    fn ask(
        &self,
        _request: adam_definitions::tool::ToolInputRequest,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::tool::ToolInputResponse, adam_definitions::tool::ToolError>,
    > {
        Box::pin(async {
            Err(adam_definitions::tool::ToolError::message(
                "no question in fixture",
            ))
        })
    }
    fn sleep(
        &self,
        _ms: u64,
    ) -> adam_definitions::BoxFuture<'_, Result<(), adam_definitions::tool::ToolError>> {
        Box::pin(async { Ok(()) })
    }
    fn create_webhook(
        &self,
        _options: adam_definitions::tool::WebhookOptions,
    ) -> Result<Box<dyn adam_definitions::tool::WorkflowWebhook>, adam_definitions::tool::ToolError>
    {
        Ok(Box::new(ReadyWebhook))
    }
    fn step(
        &self,
        _name: &str,
        input: serde_json::Value,
        body: adam_definitions::tool::WorkflowStepFn,
    ) -> adam_definitions::BoxFuture<'_, Result<serde_json::Value, adam_definitions::tool::ToolError>>
    {
        body(input)
    }
}

#[tokio::test]
async fn waiting_on_a_reply_registers_the_canonical_root_for_channel_wakes() {
    use adam_channel_engage::tools::EngageTools;
    use sha2::{Digest, Sha256};
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/messages/2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"message":{"id":"1","channel":"work"},"replies":[{"id":"2","re":"1"}]}),
        ))
        .mount(&server)
        .await;
    let directory = tempfile::tempdir().unwrap();
    let ledger_url = format!("sqlite://{}", directory.path().join("ledger.db").display());
    let ledger = DeliveryLedger::open(&ledger_url).await.unwrap();
    let client = BoardClient::new(
        &server.uri(),
        Arc::new(|| Box::pin(async { Ok("board-token".into()) })),
    )
    .unwrap();
    let root_key = format!(
        "adam:{}",
        hex::encode(Sha256::digest(
            serde_json::to_vec(&[client.url(), "1"]).unwrap()
        ))
    );
    let tools = EngageTools::new(client, ledger, BTreeSet::from(["work".into()])).unwrap();
    let result = tools.wait("2", &ToolCtx::new("wait")).await.unwrap();
    assert_eq!(result["message"]["id"], "1");
    let pool = sqlx::SqlitePool::connect(&ledger_url).await.unwrap();
    let registered: String = sqlx::query_scalar("SELECT thread FROM engage_waiters")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        registered, root_key,
        "channel notifications always use the root, even when wait receives a reply ID"
    );
}

#[tokio::test]
async fn renew_keeps_capability_private_and_updates_its_deadline_on_live_and_cached_calls() {
    use adam_channel_engage::tools::EngageTools;
    use wiremock::matchers::body_json;
    for include_claim in [true, false] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/messages/1"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"message":{"id":"1","channel":"work"}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST")).and(path("/tasks/1/claim"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"task":{"id":"1"},"claim":{"epoch":1,"token":"private-task-token","until":"2026-11-21T20:00:00Z"}})))
        .mount(&server).await;
        let mut renewal = json!({"task":{"id":"1"},"until":"2026-11-21T20:15:00Z"});
        if include_claim {
            renewal["claim"] =
                json!({"epoch":1,"token":"private-task-token","until":"2026-11-21T20:15:00Z"});
        }
        Mock::given(method("POST"))
            .and(path("/tasks/1/renew"))
            .and(body_json(
                json!({"epoch":1,"token":"private-task-token","lease":900}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(renewal))
            .expect(1)
            .mount(&server)
            .await;
        let directory = tempfile::tempdir().unwrap();
        let ledger_url = format!("sqlite://{}", directory.path().join("ledger.db").display());
        let ledger = DeliveryLedger::open(&ledger_url).await.unwrap();
        let client = BoardClient::new(
            &server.uri(),
            Arc::new(|| Box::pin(async { Ok("board-token".into()) })),
        )
        .unwrap();
        let tools = EngageTools::new(client, ledger, BTreeSet::from(["work".into()])).unwrap();
        let claim = tools.claim("1", 900, &ToolCtx::new("claim")).await.unwrap();
        assert!(claim.get("claim").is_none());
        for _ in 0..2 {
            let renew = tools
                .task_action("1", "renew", None, Some(900), &ToolCtx::new("renew"))
                .await
                .unwrap();
            assert!(
                renew.get("claim").is_none(),
                "renew result must not disclose task capability"
            );
            assert!(!renew.to_string().contains("private-task-token"));
        }
        let pool = sqlx::SqlitePool::connect(&ledger_url).await.unwrap();
        let stored: String =
            sqlx::query_scalar("SELECT capability FROM engage_claims WHERE id='1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&stored).unwrap()["until"],
            "2026-11-21T20:15:00Z"
        );
        let cached: String = sqlx::query_scalar("SELECT result FROM engage_operations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            !cached.contains("private-task-token"),
            "operation history must stay public"
        );
    }
}

/// Uses the real Engage HTTP service and native channel/tool code, with a deterministic Adam
/// runtime boundary in place of a paid model call. Run only against a disposable Board.
#[tokio::test]
#[ignore = "requires ENGAGE_E2E_URL pointing at a disposable running Engage service"]
#[expect(
    clippy::disallowed_methods,
    reason = "test configuration is read outside a durable workflow"
)]
async fn real_engage_task_to_adam_tools_proof_completion_and_human_continuation() {
    let base = std::env::var("ENGAGE_E2E_URL").expect("ENGAGE_E2E_URL");
    let token = std::env::var("ENGAGE_E2E_TOKEN").unwrap_or_default();
    let source: adam_channel_engage::TokenSource = Arc::new(move || {
        let token = token.clone();
        Box::pin(async move { Ok(token) })
    });
    let human = BoardClient::new(&base, source.clone()).unwrap();
    let agent = BoardClient::new(&base, source.clone())
        .unwrap()
        .with_profile("adam")
        .unwrap();
    let rival = BoardClient::new(&base, source)
        .unwrap()
        .with_profile("rival")
        .unwrap();
    let actor = human.me().await.unwrap()["actor"]
        .as_str()
        .unwrap()
        .to_string();
    let channel = format!("adam-e2e-{}", uuid::Uuid::new_v4().simple());
    let channels = BTreeSet::from([channel.clone()]);
    agent
        .register_watcher(&json!({"url":null,"watch":{"adam":{"tail":channel}}}))
        .await
        .unwrap();
    let identity = SessionAuthContext {
        attributes: Default::default(),
        authenticator: "engage".into(),
        issuer: Some(base),
        principal_id: "fixture-human".into(),
        principal_type: "user".into(),
        subject: Some(actor.clone()),
    };
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("ledger.db").display());
    let ledger = DeliveryLedger::open(&url).await.unwrap();
    let config = EngageChannelConfig {
        client: agent.clone(),
        ledger: ledger.clone(),
        tenant: "fixture".into(),
        board: "disposable".into(),
        channels: channels.clone(),
        watcher: "adam".into(),
        route: "/channels/engage".into(),
        principal_for_actor: Arc::new(move |candidate| {
            if candidate == actor {
                Some(identity.clone())
            } else {
                None
            }
        }),
    };
    let created=human.create_task(&json!({"channel":channel,"text":"Verify the deterministic Engage integration and post proof"})).await.unwrap();
    let task = created["task"]["id"]
        .as_str()
        .or_else(|| created["message"]["id"].as_str())
        .or_else(|| created["id"].as_str())
        .expect("task ID")
        .to_string();
    let recorder = Arc::new(Recorder::default());
    for _ in 0..12 {
        wake(config.clone(), recorder.clone()).await;
        if !recorder.commands.lock().unwrap().is_empty() {
            break;
        }
    }
    assert_eq!(
        recorder.commands.lock().unwrap().len(),
        1,
        "task-ready must dispatch one Adam input"
    );
    let tools =
        adam_channel_engage::tools::EngageTools::new(agent.clone(), ledger, channels).unwrap();
    let claim = tools
        .claim(&task, 900, &ToolCtx::new("claim"))
        .await
        .unwrap();
    assert!(
        claim.get("claim").is_none(),
        "capability must never reach the model"
    );
    assert!(
        rival
            .claim_task(&task, &json!({"lease":900}))
            .await
            .is_err(),
        "only one worker may claim"
    );
    let proof = tools
        .reply(
            &task,
            "Proof: actual Engage HTTP → native Adam continuation → typed claim and reply tools.",
            &ToolCtx::new("proof"),
        )
        .await
        .unwrap();
    assert!(proof.get("id").is_some() || proof.get("message").is_some());
    tools
        .task_action(&task, "renew", None, Some(900), &ToolCtx::new("renew"))
        .await
        .unwrap();
    tools
        .task_action(
            &task,
            "complete",
            Some("Deterministic integration verified"),
            None,
            &ToolCtx::new("complete"),
        )
        .await
        .unwrap();
    assert_eq!(
        human.read_thread(&task).await.unwrap()["message"]["task"]["state"],
        "completed"
    );
    human
        .reply(
            &task,
            "Thanks; continue in this conversation.",
            &format!("followup-{task}"),
        )
        .await
        .unwrap();
    let mut reopened = config;
    reopened.ledger = DeliveryLedger::open(&url).await.unwrap();
    for _ in 0..20 {
        wake(reopened.clone(), recorder.clone()).await;
        if recorder.commands.lock().unwrap().len() > 1 {
            break;
        }
    }
    let commands = recorder.commands.lock().unwrap();
    assert_eq!(commands.len(), 2, "human followup must dispatch once");
    assert_eq!(
        commands[0].0, commands[1].0,
        "reopened ledger preserves same Adam session address"
    );
}
