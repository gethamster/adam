use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolInputRequest, ToolOutcome};
use adam_harness::proxy_input_requests::{
    AnswerHookRoute, ProxyInputRequest, upsert_proxy_input_requests,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{
    DeliverHookPayload, InputRequestKind, JsonValue, SessionAuth, SessionAuthContext, SessionTurn,
    WorkflowToolExecution, WorkflowToolRunOutcome, WorkflowToolRunOwner,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session_inbox::address::session_inbox_hook_token;
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::body::execute_workflow_body;
use adam_session::tools::workflow::types::{WorkflowToolRunInput, WorkflowToolRunSession};
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::runtime::SubagentChildRuntime;
use adam_workflow::{
    Engine, EngineConfig, HookOptions, SqliteStore, StartOptions, WorkflowRegistry,
};
use serde_json::json;

pub(super) const OPERATION: &str = "eve:eve:op:0123456789abcdef0123456789abcdef";
pub(super) const CAPABILITY: &str = "eve:task-input:0123456789abcdef0123456789abcdef";

pub(super) fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({"attributes":{"private":"never-forward-private-canary"},"authenticator":"verified","issuer":"fixture","principalId":id,"principalType":"user"})).unwrap()
}

pub(super) fn engine(store: Arc<SqliteStore>, registry: WorkflowRegistry) -> Arc<Engine> {
    Engine::new(
        store,
        registry,
        EngineConfig {
            park_after: Duration::ZERO,
            ..EngineConfig::for_deployment("workflow-responder")
        },
    )
}

/// A real authored ask, its owner request and a session input hook in a reopenable journal.
pub(super) struct Ask {
    pub engine: Arc<Engine>,
    pub store: Arc<SqliteStore>,
    pub registry: WorkflowRegistry,
    pub db: tempfile::TempDir,
    pub reply: String,
}

impl Ask {
    pub async fn parked() -> Self {
        adam_subagents::workflow_delegate::install_workflow_agent_delegate();
        let db = tempfile::tempdir().unwrap();
        let store = Arc::new(
            SqliteStore::open(db.path().join("journal.db"))
                .await
                .unwrap(),
        );
        let registry = WorkflowRegistry::new();
        registry.register_fn("owner", |ctx, _| {
            Box::pin(async move {
                ctx.create_hook(HookOptions {
                    token: Some("owner-inbox".into()),
                    ..Default::default()
                })
                .next()
                .await
            })
        });
        registry.register_fn("input", |ctx, _| {
            Box::pin(async move {
                ctx.create_hook(HookOptions {
                    token: Some(session_inbox_hook_token(OPERATION)),
                    metadata: Some(json!({"sessionId":"requester-session"})),
                    ..Default::default()
                })
                .next()
                .await
            })
        });
        register_workflow(
            "responder-ask",
            Arc::new(|_, ctx| {
                Box::pin(async move {
                    let before = ctx.session().auth.clone();
                    let answer = ctx
                        .ask(ToolInputRequest {
                            allow_freeform: Some(true),
                            display: None,
                            options: None,
                            prompt: "Approve this?".into(),
                        })
                        .await?;
                    assert_eq!(
                        ctx.session().auth,
                        before,
                        "answerer must not replace requester auth"
                    );
                    Ok(ToolOutcome::Value(
                        json!({"answer":answer,"requester":ctx.session().auth.current,"initiator":ctx.session().auth.initiator}),
                    ))
                })
            }),
        );
        registry.register_fn("body", |ctx, _| {
            Box::pin(async move {
                let input = WorkflowToolRunInput {
                    channel_context: None,
                    agents: BTreeMap::new(),
                    call_id: "call-1".into(),
                    execute_input: None,
                    hook_token: "control".into(),
                    input: Default::default(),
                    owner: WorkflowToolRunOwner {
                        inbox: "owner-inbox".into(),
                    },
                    session: WorkflowToolRunSession {
                        auth: SessionAuth {
                            current: Some(actor("requester")),
                            initiator: Some(actor("initiator")),
                        },
                        id: "requester-session".into(),
                        parent: None,
                        turn: SessionTurn {
                            id: "turn-1".into(),
                            sequence: 0,
                        },
                    },
                    step_index: 0,
                    tool_name: "review".into(),
                    workflow_id: "responder-ask".into(),
                    execution: WorkflowToolExecution::Blocking,
                    task_id: None,
                    initial_view: None,
                    activity_observer: None,
                };
                match execute_workflow_body(&ctx, &input, CancelToken::new())
                    .await
                    .outcome
                {
                    WorkflowToolRunOutcome::Completed { output } => Ok(output),
                    outcome => panic!("ask failed: {outcome:?}"),
                }
            })
        });
        let engine = engine(store.clone(), registry.clone());
        for name in ["owner", "input", "body"] {
            engine
                .start(
                    name,
                    JsonValue::Null,
                    StartOptions {
                        run_id: Some(name.into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            engine.drive(name).await.unwrap();
        }
        engine.drive("owner").await.unwrap();
        let request = engine.get_run("owner").return_value().await.unwrap();
        assert_eq!(request["request"]["kind"], "ask");
        let reply = request["replyTo"].as_str().unwrap().into();
        Self {
            engine,
            store,
            registry,
            db,
            reply,
        }
    }

    pub async fn reopen(&mut self) {
        self.store.pool().close().await;
        let store = Arc::new(
            SqliteStore::open(self.db.path().join("journal.db"))
                .await
                .unwrap(),
        );
        self.engine = engine(store.clone(), self.registry.clone());
        self.store = store;
    }

    pub async fn accepted_delivery(&self) -> DeliverHookPayload {
        self.engine.drive("input").await.unwrap();
        let command = self.engine.get_run("input").return_value().await.unwrap();
        assert!(
            command.get("auth").is_none(),
            "remote report must not manufacture execution auth"
        );
        let send: adam_protocol::SendCommand = serde_json::from_value(command).unwrap();
        send.into()
    }

    pub async fn proxy(&self, delivery: DeliverHookPayload) {
        let route = ProxyInputRequest {
            input_source: None,
            remote_interaction: None,
            request_owner: None,
            answer_hook: Some(AnswerHookRoute {
                run_id: "body".into(),
                question: None,
            }),
            batch: None,
            child_continuation_token: self.reply.clone(),
            child_session_inbox: None,
            child_request_id: None,
            child_response_url: None,
            kind: InputRequestKind::Question,
            question: None,
            task_id: None,
        };
        let session = upsert_proxy_input_requests(
            &HarnessSession {
                session_id: "requester-session".into(),
                continuation_token: OPERATION.into(),
                ..Default::default()
            },
            &[("question-1".into(), route)],
            &self.reply,
        );
        let transport = SubagentChildRuntime::new(SubagentTierConfig::new(
            self.engine.clone(),
            RuntimeCompiledArtifactsSource::bundled(),
        ));
        adam_subagents::proxied_deliver::route_proxied_deliver(
            transport.as_ref(),
            &Default::default(),
            &create_durable_session_state(&session),
            delivery,
            &[],
            std::sync::Arc::new(|_| {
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
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "bounds an external native test wait, outside workflow execution"
    )]
    pub async fn result(&self, expected: Option<&str>) -> JsonValue {
        self.engine.drive("body").await.unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            self.engine.get_run("body").return_value(),
        )
        .await
        .expect("ask must settle after accepted answer")
        .unwrap();
        assert_eq!(
            result["answer"]["responder"]["principalId"].as_str(),
            expected
        );
        assert_eq!(result["requester"]["principalId"], "requester");
        assert_eq!(result["initiator"]["principalId"], "initiator");
        assert!(
            !result["answer"]
                .to_string()
                .contains("never-forward-private-canary")
        );
        result
    }
}
