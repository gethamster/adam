//! 1:1 ports of eve's `evals/target.test.ts` (`resolveEvalTargetHandle`). eve spies on
//! `fetch`; adam scripts the client transport.

use std::sync::{Arc, Mutex};

use adam_client::Client;
use adam_client::clock::TokioSleeper;
use adam_client::transport::{Method, ScriptedResponse, ScriptedTransport, TransportRequest};
use adam_client::types::ClientOptions;

use crate::target::resolve_eval_target_handle;
use crate::types::{TargetCapabilities, TargetKind};

/// eve's `createTestAgentInfoResult({ name })`.
fn info_payload(name: &str) -> serde_json::Value {
    let owner = serde_json::json!({"kind": "application"});
    serde_json::json!({
        "agent": {
            "agentRoot": "/tmp/test-agent/agent",
            "appRoot": "/tmp/test-agent",
            "config": {
                "binding": {
                    "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/test-agent/agent/agent.ts"},
                    "logicalPath": "agent.ts",
                    "owner": owner,
                },
                "logicalPath": "agent.ts",
                "owner": owner,
                "sourceId": "agent.ts",
                "sourceKind": "module",
            },
            "model": {"id": "openai/gpt-5.5", "routing": {"kind": "gateway", "target": "openai"}},
            "name": name,
            "nodeId": "__root__",
        },
        "capabilities": {"devRoutes": true},
        "channels": {"routes": [], "shadowed": []},
        "composition": {"disabled": [], "shadowed": []},
        "connections": [],
        "diagnostics": {"discoveryErrors": 0, "discoveryWarnings": 0},
        "hooks": [],
        "instructions": {"dynamic": [], "static": []},
        "kernelEffects": [],
        "kind": "eve-agent-info",
        "memories": [],
        "mode": "development",
        "remoteAgents": {"entries": [], "total": 0},
        "sandbox": {
            "binding": {
                "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/test-agent/agent/sandbox.ts"},
                "logicalPath": "sandbox.ts",
                "owner": owner,
            },
            "hasBootstrap": false,
            "hasOnSession": false,
            "logicalPath": "sandbox.ts",
            "owner": owner,
            "sourceId": "sandbox.ts",
            "sourceKind": "module",
        },
        "schedules": [],
        "skills": {"dynamic": [], "static": []},
        "subagents": {"local": [], "total": 0},
        "tools": {"dynamic": [], "static": []},
        "version": 4,
        "workspace": {"resourceRoot": null, "rootEntries": []},
    })
}

fn health() -> ScriptedResponse {
    ScriptedResponse::json(
        200,
        serde_json::json!({ "ok": true, "status": "ready", "workflowId": "wf" }),
    )
}

fn client_with(
    host: &str,
    handler: impl Fn(&TransportRequest) -> ScriptedResponse + Send + Sync + 'static,
) -> Arc<Client> {
    Arc::new(Client::with_transport(
        ClientOptions::new(host),
        Arc::new(ScriptedTransport::with_handler(handler)),
        Arc::new(TokioSleeper),
    ))
}

/// Answers health, then `info` for an agent named `name`.
fn client_answering(host: &str, name: &'static str) -> Arc<Client> {
    client_with(host, move |request| {
        if request.url.ends_with("/eve/v1/health") {
            health()
        } else {
            ScriptedResponse::json(200, info_payload(name))
        }
    })
}

#[tokio::test]
async fn performs_health_info_handshake_and_exposes_target_capabilities() {
    let fetches = Arc::new(Mutex::new(Vec::<String>::new()));
    let recorded = Arc::clone(&fetches);
    let client = client_with("http://127.0.0.1:3000", move |request| {
        let path = url::Url::parse(&request.url).unwrap().path().to_string();
        let method = match request.method {
            Method::Get => "GET",
            Method::Post => "POST",
        };
        recorded.lock().unwrap().push(format!("{method} {path}"));
        if request.url.ends_with("/eve/v1/health") {
            health()
        } else if request.url.ends_with("/eve/v1/info") {
            ScriptedResponse::json(200, info_payload("agent-basic-runtime"))
        } else if request.url.ends_with("/eve/v1/dev/schedules/heartbeat") {
            ScriptedResponse::json(
                200,
                serde_json::json!({ "scheduleId": "heartbeat", "sessionIds": ["session-1"] }),
            )
        } else {
            ScriptedResponse::json(404, serde_json::json!({ "error": "not found" }))
        }
    });
    let target = resolve_eval_target_handle(
        client,
        TargetKind::Local,
        "http://127.0.0.1:3000",
        Some("agent-basic-runtime"),
    )
    .await
    .unwrap();

    assert_eq!(target.url(), "http://127.0.0.1:3000");
    assert_eq!(
        target.capabilities(),
        TargetCapabilities { dev_routes: true }
    );
    let dispatched = target.dispatch_schedule("heartbeat").await.unwrap();
    assert_eq!(dispatched.schedule_id, "heartbeat");
    assert_eq!(dispatched.session_ids, vec!["session-1"]);
    assert_eq!(
        *fetches.lock().unwrap(),
        vec![
            "GET /eve/v1/health",
            "GET /eve/v1/info",
            "POST /eve/v1/dev/schedules/heartbeat",
        ]
    );
}

#[tokio::test]
async fn fails_when_the_target_identity_does_not_match_the_current_app() {
    let error = resolve_eval_target_handle(
        client_answering("http://127.0.0.1:3000", "other-agent"),
        TargetKind::Remote,
        "http://127.0.0.1:3000",
        Some("agent-basic-runtime"),
    )
    .await
    .unwrap_err();
    assert!(error.contains("agent-basic-runtime"), "{error}");
}

#[tokio::test]
async fn accepts_a_scoped_package_target_when_the_runtime_reports_the_app_basename() {
    let target = resolve_eval_target_handle(
        client_answering("http://127.0.0.1:4275", "agent"),
        TargetKind::Remote,
        "http://127.0.0.1:4275",
        Some("@acme/agent"),
    )
    .await
    .unwrap();
    assert_eq!(target.kind(), TargetKind::Remote);
    assert_eq!(target.url(), "http://127.0.0.1:4275");
}

#[tokio::test]
async fn rejects_a_scoped_package_target_when_the_unscoped_runtime_name_differs() {
    let error = resolve_eval_target_handle(
        client_answering("http://127.0.0.1:4275", "other-agent"),
        TargetKind::Remote,
        "http://127.0.0.1:4275",
        Some("@acme/agent"),
    )
    .await
    .unwrap_err();
    assert!(error.contains("@acme/agent"), "{error}");
}
