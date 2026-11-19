//! Current answer transport acceptance; malformed optional evidence never repeats accepted work.
use super::{HttpRemoteTaskInputDelivery, SubagentChildRuntime};
use crate::child_runtime::SubagentTierConfig;
use crate::http::testing::FakeRemoteHttp;
use crate::proxied_deliver::ProxiedDeliverTransport;
use adam_protocol::{AcceptedDeliveryReceipt, RemoteWorkflowAnswerTarget};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::tasks::child::{DeliverTaskInputOutcome, RemoteTaskInputDelivery};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowRegistry};
use std::sync::Arc;

fn engine() -> Arc<Engine> {
    Engine::new(
        Arc::new(MemoryStore::new()),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("build:receipt-test"),
    )
}

fn target() -> RemoteWorkflowAnswerTarget {
    RemoteWorkflowAnswerTarget {
        parent_session_id: Some("parent".into()),
        child_session_id: Some("child".into()),
        call_id: Some("call".into()),
        owner_node_id: Some("root".into()),
        name: "worker".into(),
        url: "https://child.example".into(),
        resolver_id: "static-worker".into(),
    }
}

const TOKEN: &str = "eve:eve:op:0123456789abcdef0123456789abcdef";
const URL: &str =
    "https://child.example/eve/v1/task-input/eve:task-input:0123456789abcdef0123456789abcdef";

#[tokio::test]
async fn receipt_transport_accepted_old_malformed_wrong_child_and_duplicate_ack_never_resends() {
    for body in [
        "",
        "not-json",
        "[]",
        r#"{"ok":true}"#,
        r#"{"ok":true,"deliveryId":"caller-label"}"#,
        r#"{"receipt":{"sessionId":"other","receiptId":"event"}}"#,
        r#"{"sessionId":"other","receipt":{"sessionId":"child","receiptId":"event"}}"#,
        r#"{"receipt":{"sessionId":"child","receiptId":"one","receiptId":"two"}}"#,
        r#"{"receipt":{"sessionId":"child","receiptId":"event","unknown":true}}"#,
        r#"{"receipt":{"sessionId":"child","receiptId":""}}"#,
    ] {
        let http = FakeRemoteHttp::constant(202, body);
        let delivery = HttpRemoteTaskInputDelivery {
            engine: engine(),
            http: Arc::new(http.clone()),
            source: RuntimeCompiledArtifactsSource::bundled(),
        };
        assert_eq!(
            delivery
                .post_input_responses_with_responder(
                    "parent",
                    URL,
                    &[],
                    None,
                    TOKEN,
                    Some(&target())
                )
                .await
                .unwrap(),
            DeliverTaskInputOutcome::Delivered { receipt: None },
            "{body}"
        );
        assert_eq!(
            http.requests().len(),
            1,
            "optional metadata must not repeat accepted delivery"
        );
    }
}

#[tokio::test]
async fn receipt_transport_task_and_direct_paths_retain_only_exact_same_child_ack() {
    let http = FakeRemoteHttp::constant(
        202,
        r#"{"ok":true,"sessionId":"child","receipt":{"sessionId":"child","receiptId":"committed-child-event"}}"#,
    );
    let engine = engine();
    let expected =
        AcceptedDeliveryReceipt::new("child".into(), "committed-child-event".into()).unwrap();
    let delivery = HttpRemoteTaskInputDelivery {
        engine: engine.clone(),
        http: Arc::new(http.clone()),
        source: RuntimeCompiledArtifactsSource::bundled(),
    };
    assert_eq!(
        delivery
            .post_input_responses_with_responder("parent", URL, &[], None, TOKEN, Some(&target()))
            .await
            .unwrap(),
        DeliverTaskInputOutcome::Delivered {
            receipt: Some(expected.clone())
        }
    );
    let mut config = SubagentTierConfig::new(engine, RuntimeCompiledArtifactsSource::bundled());
    config.http = Arc::new(http.clone());
    let runtime = SubagentChildRuntime::new(config);
    assert_eq!(
        runtime
            .post_remote_answers_with_responder("parent", URL, vec![], None, TOKEN, Some(target()))
            .await
            .unwrap(),
        Some(expected)
    );
    assert_eq!(
        http.requests().len(),
        2,
        "one request for each explicitly invoked transport"
    );
}
