//! Authored remote starts use the real owner reservation and private Engine stream.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::http::testing::FakeRemoteHttp;
use crate::tools::invoke_preparation::OwnerAgentDispatchPlanEntry;
use crate::tools::invoke_step::{
    AgentInvocationDispatchResult, DispatchAgentInvocation, dispatch_agent_invocation,
};
use crate::tools::start::{SubagentStartTarget, subagent_parent_context};
use adam_context::ContextContainer;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::subagent::HeadersValue;
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::{AgentHandle, AgentHandleStoreCommand};
use adam_harness::handles::transitions::apply_task_agent_handle_command;
use adam_protocol::JsonObject;
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_runtime::subagent_registry::RuntimeRegisteredSubagent;
use adam_runtime::types::{ResolvedRuntimeDelegationNode, ResolvedRuntimeRemoteAgentNode};
use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::{Engine, MemoryStore, SqliteStore, StartOptions, WorkflowRegistry, WorldStore};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const CALLBACK: &str = "https://parent.fixture";
const OWNER: &str = "static-owner";
const CALL: &str = "static-call";
const NAMESPACE: &str = "eve.internal.remoteChildBindings.v1";

fn engine(store: Arc<dyn WorldStore>) -> Arc<Engine> {
    let registry = WorkflowRegistry::new();
    registry.register_fn("static-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
    Engine::new(store, registry, Default::default())
}

async fn bundle(credentials: Arc<AtomicUsize>) -> CompiledBundle {
    let remote = ResolvedRuntimeRemoteAgentNode {
        remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned,
        name: "research".into(),
        node_id: "subagents/research".into(),
        description: "Authored remote disposition fixture".into(),
        auth: None,
        forward_principal: false,
        headers: Some(HeadersValue::Resolver(Arc::new(move || {
            let credentials = credentials.clone();
            Box::pin(async move {
                credentials.fetch_add(1, Ordering::SeqCst);
                Ok(std::collections::BTreeMap::from([(
                    "x-fixture".into(),
                    "fresh".into(),
                )]))
            })
        }))),
        output_schema: None,
        path: "/eve/v1/session".into(),
        tool: None,
        url: "https://remote.fixture".into(),
        source: ModuleSourceRef::new("src", "subagents/research"),
    };
    let mut registry = RuntimeSubagentRegistry::default();
    registry.subagents_by_node_id.insert(
        remote.node_id.clone(),
        RuntimeRegisteredSubagent {
            definition: ResolvedRuntimeDelegationNode::Remote(remote),
            prepared: None,
        },
    );
    crate::test_support::bundle_with(None, None, registry).await
}

fn fresh(parent: &str) -> HarnessSession {
    HarnessSession {
        session_id: parent.into(),
        continuation_token: "parent-token".into(),
        ..Default::default()
    }
}

fn state(result: &AgentInvocationDispatchResult) -> HarnessSession {
    match result {
        AgentInvocationDispatchResult::Dispatched { session, .. }
        | AgentInvocationDispatchResult::Failed { session, .. }
        | AgentInvocationDispatchResult::NotAdmitted { session } => session.clone(),
    }
}

async fn dispatch(
    bundle: &CompiledBundle,
    bindings: &ChildBindingLog,
    session: HarnessSession,
    http: &FakeRemoteHttp,
    turn: &str,
) -> AgentInvocationDispatchResult {
    dispatch_with_confirmation(bundle, bindings, session, http, turn, false).await
}

async fn dispatch_with_confirmation(
    bundle: &CompiledBundle,
    bindings: &ChildBindingLog,
    session: HarnessSession,
    http: &FakeRemoteHttp,
    turn: &str,
    lose_reservation_before_confirm: bool,
) -> AgentInvocationDispatchResult {
    let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
        call_id: CALL.into(),
        description: "research".into(),
        input: JsonObject::from_iter([("message".into(), json!("open exactly once"))]),
        name: "research".into(),
        node_id: "subagents/research".into(),
        remote_agent_name: "research".into(),
    };
    let entry = OwnerAgentDispatchPlanEntry::Start {
        target: SubagentStartTarget::Remote {
            action,
            dynamic_remote_agent: None,
        },
    };
    let context = ContextContainer::new();
    let parent_id = session.session_id.clone();
    let parent = subagent_parent_context(
        CALL,
        None,
        Some("parent-token".into()),
        &parent_id,
        None,
        turn,
        0,
        None,
        None,
    );
    let start_bundle = bundle.clone();
    let start_bindings = bindings.clone();
    let start_http = http.clone();
    dispatch_agent_invocation(DispatchAgentInvocation {
        activity_work_identity: None,
        bundle,
        ctx: &context,
        callback_base_url: Some(CALLBACK),
        entry,
        owner_id: OWNER,
        reply_to: "static-reply",
        session,
        session_id: &parent_id,
        turn_id: turn,
        sequence: 0,
        task_id: None,
        local_runtime: crate::test_support::RecordingRuntimes::new("unused", None).runtime,
        http,
        child_bindings: Some(bindings),
        allowance: None,
        start: Box::new(move |target, current_session, mint| {
            Box::pin(async move {
                let mut outcome = start_remote_subagent(StartRemoteSubagent {
                    capabilities: None,
                    action: target.action(),
                    auth: None,
                    registry: start_bundle.subagent_registry(),
                    callback_base_url: Some(CALLBACK),
                    current_session: current_session.clone(),
                    dynamic_remote_agent: None,
                    opening: None,
                    bundle: Some(start_bundle.clone()),
                    start_operation: Some(mint),
                    bindings: Some(start_bindings),
                    initiator_auth: None,
                    parent: &parent,
                    activity_observer: None,
                    task_activity_observer: None,
                    session: &current_session,
                    task_id: None,
                    http: &start_http,
                })
                .await;
                if lose_reservation_before_confirm
                    && let DispatchOutcome::Called { session, .. } = &mut outcome
                {
                    // Exercise the real owner's failed Confirm path after remote acceptance.
                    session.state = None;
                }
                outcome
            })
        }),
    })
    .await
}

async fn fault(mode: ChaosMode, append: usize) {
    let chaos = Arc::new(
        ChaosStore::new(Arc::new(MemoryStore::new()), usize::MAX, mode)
            .with_stream_write_failure(NAMESPACE, append),
    );
    let engine = engine(chaos.clone());
    let parent = engine
        .start("static-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let bindings = ChildBindingLog::for_parent(&engine, parent.run_id()).unwrap();
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials.clone()).await;
    let http = FakeRemoteHttp::constant(
        200,
        json!({"ok":true,"sessionId":"exact-child","deliveryId":"admission-1"}).to_string(),
    );
    let first = dispatch(&bundle, &bindings, fresh(parent.run_id()), &http, "turn-1").await;
    assert!(matches!(
        first,
        AgentInvocationDispatchResult::Failed { .. }
    ));
    let sent = http.requests().len();
    let expected_sent = usize::from(append == 3);
    assert_eq!(sent, expected_sent);
    chaos.disarm();
    let retry = dispatch(&bundle, &bindings, state(&first), &http, "turn-2").await;
    let resumed = append == 1
        || (append == 2 && matches!(mode, ChaosMode::BeforeCommit))
        || (append == 3 && matches!(mode, ChaosMode::AfterCommit));
    assert_eq!(
        matches!(retry, AgentInvocationDispatchResult::Dispatched { .. }),
        resumed
    );
    if append == 3 {
        assert_eq!(
            http.requests().len(),
            1,
            "uncertain/accepted create never resends"
        );
        assert_eq!(credentials.load(Ordering::SeqCst), 1);
    } else if resumed {
        assert_eq!(
            http.requests().len(),
            1,
            "no HTTP occurred before the failed barrier"
        );
    } else {
        assert_eq!(http.requests().len(), 0);
        assert!(matches!(
            read_agent_handles(state(&retry).state.as_ref()).as_slice(),
            [AgentHandle::Reserved { .. }]
        ));
    }
    assert_eq!(chaos.failures(), 1);
}

#[tokio::test]
async fn static_prepare_faults_are_safe_before_and_after_commit() {
    fault(ChaosMode::BeforeCommit, 1).await;
    fault(ChaosMode::AfterCommit, 1).await;
}

#[tokio::test]
async fn static_requested_faults_never_send_without_durable_acknowledgment() {
    fault(ChaosMode::BeforeCommit, 2).await;
    fault(ChaosMode::AfterCommit, 2).await;
}

#[tokio::test]
async fn static_accepted_faults_retain_uncertainty_or_reuse_the_committed_child() {
    fault(ChaosMode::BeforeCommit, 3).await;
    fault(ChaosMode::AfterCommit, 3).await;
}

#[tokio::test]
async fn static_invalid_success_transport_loss_and_redirect_keep_the_exact_reservation() {
    for http in [
        FakeRemoteHttp::constant(200, "not-json"),
        FakeRemoteHttp::constant(
            200,
            json!({"ok":true,"sessionId":"known-child"}).to_string(),
        ),
        FakeRemoteHttp::constant(302, ""),
        FakeRemoteHttp::responding(|_| Err(crate::http::HttpError::new("response lost"))),
    ] {
        let engine = engine(Arc::new(MemoryStore::new()));
        let run = engine
            .start("static-parent", json!(null), StartOptions::default())
            .await
            .unwrap();
        let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
        let credentials = Arc::new(AtomicUsize::new(0));
        let bundle = bundle(credentials.clone()).await;
        let first = dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1").await;
        assert!(matches!(
            first,
            AgentInvocationDispatchResult::Failed { .. }
        ));
        let reserved = state(&first);
        assert!(matches!(
            read_agent_handles(reserved.state.as_ref()).as_slice(),
            [AgentHandle::Reserved { .. }]
        ));
        let retry = dispatch(&bundle, &bindings, reserved.clone(), &http, "turn-2").await;
        assert!(matches!(
            retry,
            AgentInvocationDispatchResult::Failed { .. }
        ));
        assert_eq!(state(&retry).state, reserved.state);
        assert_eq!(http.requests().len(), 1);
        assert_eq!(credentials.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn direct_static_start_without_owner_storage_refuses_before_credentials_or_http() {
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials.clone()).await;
    let session = fresh("parent");
    let action = RuntimeAgentDispatchRequest::RemoteAgentCall {
        call_id: CALL.into(),
        description: "research".into(),
        input: JsonObject::new(),
        name: "research".into(),
        node_id: "subagents/research".into(),
        remote_agent_name: "research".into(),
    };
    let parent = subagent_parent_context(
        CALL,
        None,
        Some("parent-token".into()),
        "parent",
        None,
        "turn-1",
        0,
        None,
        None,
    );
    let http = FakeRemoteHttp::constant(200, "{}");
    let outcome = start_remote_subagent(StartRemoteSubagent {
        capabilities: None,
        action: &action,
        auth: None,
        registry: bundle.subagent_registry(),
        callback_base_url: Some(CALLBACK),
        current_session: session.clone(),
        dynamic_remote_agent: None,
        opening: None,
        bundle: None,
        start_operation: None,
        bindings: None,
        initiator_auth: None,
        parent: &parent,
        activity_observer: None,
        task_activity_observer: None,
        session: &session,
        task_id: None,
        http: &http,
    })
    .await;
    assert!(matches!(
        outcome,
        DispatchOutcome::Error {
            delivery_ambiguous: Some(true),
            ..
        }
    ));
    assert_eq!(credentials.load(Ordering::SeqCst), 0);
    assert!(http.requests().is_empty());
}

#[tokio::test]
async fn a_legacy_reservation_without_private_attempt_never_dispatches() {
    let engine = engine(Arc::new(MemoryStore::new()));
    let run = engine
        .start("static-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
    let mint = mint_start_operation(
        CALL,
        "research",
        "subagents/research",
        run.run_id(),
        "old-turn",
    );
    let (_, session) = apply_task_agent_handle_command(
        &fresh(run.run_id()),
        &AgentHandleStoreCommand::Reserve {
            identity: mint.identity,
            operation_id: mint.operation.id().into(),
            call_id: Some(CALL.into()),
            owner_id: OWNER.into(),
        },
    )
    .unwrap();
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials.clone()).await;
    let http = FakeRemoteHttp::constant(200, "{}");
    let result = dispatch(&bundle, &bindings, session.clone(), &http, "new-turn").await;
    assert!(matches!(
        result,
        AgentInvocationDispatchResult::Failed { .. }
    ));
    assert_eq!(state(&result).state, session.state);
    assert!(http.requests().is_empty());
    assert_eq!(credentials.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn overlapping_static_owner_dispatches_authorize_only_one_physical_create() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SqliteStore::open(&directory.path().join("overlap.sqlite"))
            .await
            .unwrap(),
    );
    let engine = engine(store);
    let run = engine
        .start("static-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials).await;
    let http = FakeRemoteHttp::constant(
        200,
        json!({"ok":true,"sessionId":"exact-child","deliveryId":"admission-1"}).to_string(),
    );
    let (first, second) = tokio::join!(
        dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1"),
        dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1"),
    );
    assert_eq!(http.requests().len(), 1);
    assert!(
        matches!(first, AgentInvocationDispatchResult::Dispatched { .. })
            || matches!(second, AgentInvocationDispatchResult::Dispatched { .. })
    );
}

#[tokio::test]
async fn failed_owner_confirmation_reuses_the_already_accepted_child() {
    let engine = engine(Arc::new(MemoryStore::new()));
    let run = engine
        .start("static-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials.clone()).await;
    let http = FakeRemoteHttp::constant(
        200,
        json!({"ok":true,"sessionId":"exact-child","deliveryId":"admission-1"}).to_string(),
    );
    let failed = dispatch_with_confirmation(
        &bundle,
        &bindings,
        fresh(run.run_id()),
        &http,
        "turn-1",
        true,
    )
    .await;
    assert!(matches!(
        failed,
        AgentInvocationDispatchResult::Failed { .. }
    ));
    let repaired = dispatch(&bundle, &bindings, state(&failed), &http, "turn-2").await;
    assert!(matches!(
        repaired,
        AgentInvocationDispatchResult::Dispatched { .. }
    ));
    assert_eq!(http.requests().len(), 1);
    assert_eq!(credentials.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn accepted_static_child_survives_sqlite_reopen_and_lost_owner_confirmation() {
    for (body, accepted) in [
        (
            json!({"ok":true,"status":"accepted","sessionId":"exact-child"}).to_string(),
            true,
        ),
        (
            json!({"ok":true,"deliveryId":"admission-1","sessionId":"exact-child"}).to_string(),
            true,
        ),
        ("not-json".into(), false),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("static-start.sqlite");
        let credentials = Arc::new(AtomicUsize::new(0));
        let bundle = bundle(credentials.clone()).await;
        let http = FakeRemoteHttp::constant(200, body);
        let parent = {
            let engine = engine(Arc::new(SqliteStore::open(&database).await.unwrap()));
            let run = engine
                .start("static-parent", json!(null), StartOptions::default())
                .await
                .unwrap();
            let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
            let opened = dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1").await;
            assert_eq!(
                matches!(opened, AgentInvocationDispatchResult::Dispatched { .. }),
                accepted
            );
            run.run_id().to_string()
        };
        // Drop the entire Engine and owner result. Only the private SQLite record is retained.
        let engine = engine(Arc::new(SqliteStore::open(&database).await.unwrap()));
        let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
        let restored = dispatch(&bundle, &bindings, fresh(&parent), &http, "turn-2").await;
        assert_eq!(
            matches!(restored, AgentInvocationDispatchResult::Dispatched { .. }),
            accepted
        );
        if accepted {
            assert_eq!(
                read_agent_handles(state(&restored).state.as_ref())[0]
                    .address()
                    .map(AgentAddress::session_id),
                Some("exact-child")
            );
        } else {
            assert!(matches!(
                read_agent_handles(state(&restored).state.as_ref()).as_slice(),
                [AgentHandle::Reserved { .. }]
            ));
        }
        assert_eq!(http.requests().len(), 1);
        assert_eq!(credentials.load(Ordering::SeqCst), 1);
        assert!(http.last_body().unwrap().get("protocolVersion").is_none());
    }
}

#[path = "start_remote_unconfirmed_tests.rs"]
mod unconfirmed_cases;
