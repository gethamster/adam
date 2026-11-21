//! Old native pending owners recover order only from their own bounded parent event stream.
use super::*;
use std::collections::BTreeSet;
use std::sync::Arc;

use adam_harness::clear_context::remember_proxy_coordinates;
use adam_harness::pending_input_batches::{PendingInputBatchEvent, append_pending_input_batch};
use adam_harness::prompt_selection::{
    needs_prompt_reconciliation, next_prompt_head, publish_prompt_view_in,
};
use adam_harness::proxy_input_requests::{ProxyInputRequest, upsert_proxy_input_requests};
use adam_protocol::{InputRequest, InputRequestKind, SubagentInputRequestOwner};
use adam_workflow::{
    CreateEvent, CreateEventParams, Engine, EngineConfig, EventData, MemoryStore, SharedStore,
    WorkflowRegistry,
};
use bytes::Bytes;
use serde_json::json;

fn coordinates(sequence: u64) -> PendingInputBatchEvent {
    PendingInputBatchEvent {
        sequence,
        step_index: 2,
        turn_id: format!("turn_{sequence}"),
    }
}
fn request(id: &str) -> InputRequest {
    serde_json::from_value(json!({"kind":"question","requestId":id,"prompt":id,
        "allowFreeform":true,
        "action":{"kind":"tool-call","callId":format!("call-{id}"),"toolName":"ask","input":{}}}))
    .unwrap()
}
fn old_pending() -> HarnessSession {
    let mut session = append_pending_input_batch(
        &HarnessSession {
            session_id: "parent".into(),
            ..Default::default()
        },
        Some(coordinates(7)),
        None,
        vec![request("local")],
        None,
        Vec::new(),
    );
    // Native route admission and Clear provenance predate prompt publication records.
    // Deliberately reverse map order and child counters relative to parent stream order.
    for (id, sequence) in [("proxy-a", 1), ("proxy-b", 9)] {
        let route = ProxyInputRequest {
            input_source: None,
            remote_interaction: None,
            request_owner: Some(SubagentInputRequestOwner {
                call_id: format!("parent-subagent-{id}"),
                child_session_id: format!("child-{id}"),
                turn_id: format!("turn_{sequence}"),
            }),
            answer_hook: None,
            batch: None,
            child_continuation_token: format!("fixture-child-{id}"),
            child_session_inbox: None,
            child_request_id: None,
            child_response_url: None,
            kind: InputRequestKind::Question,
            question: None,
            task_id: None,
        };
        session = upsert_proxy_input_requests(
            &session,
            &[(id.into(), route)],
            &format!("fixture-child-{id}"),
        );
        session = session.with_state(
            remember_proxy_coordinates(session.state.as_ref(), &[id.into()], coordinates(sequence))
                .unwrap(),
        );
    }
    assert!(needs_prompt_reconciliation(&session).unwrap());
    assert!(next_prompt_head(&session, &BTreeSet::new()).is_err());
    serde_json::from_slice(&serde_json::to_vec(&session).unwrap()).unwrap()
}
fn requested(id: &str, sequence: u64) -> Vec<u8> {
    let event = coordinates(sequence);
    let mut line = serde_json::to_vec(&json!({"type":"input.requested","data":{
        "requests":[request(id)],"sequence":event.sequence,"stepIndex":event.step_index,
        "turnId":event.turn_id}}))
    .unwrap();
    line.push(b'\n');
    line
}
fn ordered_lines() -> Vec<u8> {
    [
        requested("proxy-b", 9),
        requested("local", 7),
        requested("proxy-a", 1),
    ]
    .concat()
}
async fn writer() -> RunWritable {
    let store: SharedStore = Arc::new(MemoryStore::new());
    store
        .create_event(
            None,
            CreateEvent::new(
                None,
                EventData::RunCreated {
                    deployment_id: "build:prompt-reconciliation".into(),
                    workflow_name: "prompt-owner".into(),
                    input: json!(null),
                    attributes: None,
                    allow_reserved_attributes: false,
                    execution_context: None,
                },
            ),
            CreateEventParams {
                run_id: Some("parent".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    Engine::new(
        store,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("build:prompt-reconciliation"),
    )
    .writable("parent", None)
}

#[tokio::test]
async fn sealed_split_ndjson_restores_parent_publication_order_across_local_and_proxy_owners() {
    let writer = writer().await;
    let lines = ordered_lines();
    let first = requested("proxy-b", 9).len();
    // One event spans chunks; another chunk contains the rest of it and a complete next event.
    writer
        .write_many(vec![
            Bytes::copy_from_slice(&lines[..5]),
            Bytes::copy_from_slice(&lines[5..first + requested("local", 7).len()]),
            Bytes::copy_from_slice(&lines[first + requested("local", 7).len()..]),
        ])
        .await
        .unwrap();
    let reconciled = reconcile_prompt_state(&writer, &old_pending())
        .await
        .unwrap();
    let reopened: HarnessSession =
        serde_json::from_slice(&serde_json::to_vec(&reconciled).unwrap()).unwrap();
    assert!(!needs_prompt_reconciliation(&reopened).unwrap());
    let mut taken = BTreeSet::new();
    for (id, proxy) in [("proxy-b", true), ("local", false), ("proxy-a", true)] {
        let head = next_prompt_head(&reopened, &taken).unwrap().unwrap();
        assert_eq!(head.request().request_id, id);
        assert_eq!(head.is_proxy(), proxy);
        taken.insert(id.into());
    }
    assert!(next_prompt_head(&reopened, &taken).unwrap().is_none());
    let context = Arc::new(parking_lot::Mutex::new(
        adam_context::ContextContainer::new(),
    ));
    publish_prompt_view_in(&context, &reopened).unwrap();
    assert_eq!(
        adam_channel::next_prompt(&*context.lock())
            .unwrap()
            .unwrap()
            .request_id,
        "proxy-b"
    );
}

#[tokio::test]
async fn incomplete_ambiguous_foreign_or_unbounded_history_never_becomes_an_empty_prompt_queue() {
    for case in [
        "missing",
        "duplicate",
        "foreign-coordinates",
        "malformed",
        "invalid-utf8",
        "chunks",
        "bytes",
    ] {
        let writer = writer().await;
        let mut lines = ordered_lines();
        match case {
            "missing" => lines = [requested("local", 7), requested("proxy-a", 1)].concat(),
            "duplicate" => lines.extend(requested("proxy-b", 9)),
            "foreign-coordinates" => {
                lines = [
                    requested("proxy-b", 10),
                    requested("local", 7),
                    requested("proxy-a", 1),
                ]
                .concat()
            }
            "malformed" => lines.extend_from_slice(b"{invalid NDJSON}\n"),
            "invalid-utf8" => lines.extend_from_slice(b"{\"type\":\"custom\",\"data\":\"\xff\"}\n"),
            "chunks" | "bytes" => {}
            _ => unreachable!(),
        }
        writer.write(lines).await.unwrap();
        if case == "chunks" {
            writer
                .write_many(vec![Bytes::from_static(b"\n"); MAX_CHUNKS as usize])
                .await
                .unwrap();
        }
        if case == "bytes" {
            writer.write(vec![b' '; MAX_BYTES]).await.unwrap();
        }
        let pending = old_pending();
        assert!(
            reconcile_prompt_state(&writer, &pending).await.is_err(),
            "{case}"
        );
        assert!(needs_prompt_reconciliation(&pending).unwrap(), "{case}");
        assert!(
            next_prompt_head(&pending, &BTreeSet::new()).is_err(),
            "{case}"
        );
    }
}
