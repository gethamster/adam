//! Actual Docker initialization in a separate SDK process, then real terminal workflow journals.
//! No parent sandbox checkpoint, model calls, credentials, or external publication.

#![cfg(unix)]

#[path = "../../adam-session/tests/support/bundle.rs"]
mod bundle;

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use adam_context::keys::SESSION_ID_KEY;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendRuntimeContext, SandboxBackendSource,
    SandboxNetworkPolicy,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonValue, RunMode};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::sandbox_keys::{
    CreateRuntimeSandboxKeysInput, create_runtime_sandbox_keys,
    create_runtime_sandbox_template_plan,
};
use adam_sandbox_docker::{DockerBackend, DockerSandboxCreateOptions, DockerSandboxPullPolicy};
use adam_session::child_session_runtime::RootOnlyChildSessionRuntime;
use adam_session::child_session_steps::StepChildSessionRuntime;
use adam_session::durable_session_store::create_durable_session_state;
use adam_session::session::finalization::{
    SessionFinalizationContext, SessionTerminalOutcome, finalize_session,
};
use adam_session::session::turn_step_types::TurnOutcome;
use adam_workflow::EventData;
use serde_json::json;

#[expect(
    clippy::disallowed_methods,
    reason = "Native fixture configuration is read outside workflow bodies."
)]
fn configured_backend(root: &std::path::Path) -> DockerBackend {
    DockerBackend::with_options(DockerSandboxCreateOptions {
        image: Some(
            std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("retained immutable native image"),
        ),
        workspace_volume: true,
        shared_state_directory: Some(root.join("authority").canonicalize().unwrap()),
        network_policy: Some(SandboxNetworkPolicy::DENY_ALL),
        pull_policy: Some(DockerSandboxPullPolicy::Never),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
#[ignore = "isolated initializer invoked only by the native parent test"]
async fn independent_initializer() {
    let root =
        PathBuf::from(std::env::var_os("ADAM_TERMINAL_LOOKUP_ROOT").expect("initializer root"));
    let input: JsonValue =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    let key = input["key"].as_str().unwrap();
    let owner = input["owner"].as_str().unwrap();
    let backend = configured_backend(&root);
    let handle = backend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: key.into(),
            existing_metadata: None,
            tags: Some(std::collections::BTreeMap::from([(
                "sessionId".into(),
                owner.into(),
            )])),
            runtime_context: SandboxBackendRuntimeContext {
                app_root: root.display().to_string(),
            },
        })
        .await
        .unwrap();
    handle
        .session()
        .write_text_file(
            "no-checkpoint.txt",
            "initialized-without-parent-checkpoint".into(),
        )
        .await
        .unwrap();
    // Diagnostics are not supplied to finalization. Never call capture_state or checkpoint.
    let info = backend
        .client()
        .inspect_container(&format!("adam-sbx-{key}"), None)
        .await
        .unwrap();
    std::fs::write(
        root.join("initializer.json"),
        serde_json::to_vec_pretty(&json!({"id":info.id})).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
#[ignore = "requires the task-owned native Docker daemon and immutable nonroot image"]
async fn uncheckpointed_initialized_resource_is_released_by_real_terminal_workflow() {
    let mut root = tempfile::Builder::new()
        .prefix("terminal-key-lookup-")
        .tempdir()
        .unwrap();
    if let Some(diagnostic) = std::env::var_os("ADAM_TERMINAL_LOOKUP_DIAGNOSTIC_ROOT") {
        root.close().unwrap();
        root = tempfile::Builder::new()
            .prefix("terminal-key-lookup-")
            .tempdir_in(diagnostic)
            .unwrap();
        root.disable_cleanup(true);
    }
    eprintln!("native_terminal_lookup_directory={}", root.path().display());
    std::fs::create_dir(root.path().join("authority")).unwrap();
    std::fs::set_permissions(
        root.path().join("authority"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let owner = format!("p1-keyless-{}", std::process::id());
    let backend = Arc::new(configured_backend(root.path()));
    backend
        .client()
        .ping()
        .await
        .expect("native Docker required, never silently skip");
    bundle::install_bundle().await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    let mut registry = bundle.node.sandbox_registry();
    registry.sandbox.definition.backend = Some(SandboxBackendSource::Value(backend.clone()));
    registry.sandbox.inheritance = None;
    *bundle.node.sandbox_registry.write() = registry;
    let registry = bundle.node.sandbox_registry();
    let plan = create_runtime_sandbox_template_plan(
        &registry.sandbox.definition,
        &registry.sandbox.workspace_resource_root,
    )
    .unwrap();
    let keys = create_runtime_sandbox_keys(
        &adam_runtime::runtime_session::get_active_runtime_session(),
        CreateRuntimeSandboxKeysInput {
            backend_name: "docker",
            compiled_artifacts_source: &bundle.compiled_artifacts_source,
            node_id: &bundle.node.node_id,
            session_id: &owner,
            source_id: &registry.sandbox.definition.source.source_id,
            template_plan: &plan,
        },
    );
    assert!(
        backend
            .client()
            .inspect_container(&format!("adam-sbx-{}", keys.session_key), None)
            .await
            .is_err()
    );
    std::fs::write(
        root.path().join("input.json"),
        serde_json::to_vec_pretty(&json!({"owner":owner,"key":keys.session_key})).unwrap(),
    )
    .unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "independent_initializer",
            "--ignored",
            "--nocapture",
        ])
        .env("ADAM_TERMINAL_LOOKUP_ROOT", root.path())
        .output()
        .unwrap();
    std::fs::write(root.path().join("initializer.stdout"), output.stdout).unwrap();
    std::fs::write(root.path().join("initializer.stderr"), output.stderr).unwrap();
    assert!(
        output.status.success(),
        "native initializer failed; retained diagnostics"
    );
    let diagnostic: JsonValue =
        serde_json::from_slice(&std::fs::read(root.path().join("initializer.json")).unwrap())
            .unwrap();
    let container = diagnostic["id"].as_str().unwrap().to_owned();
    assert!(
        backend
            .client()
            .inspect_container(&container, None)
            .await
            .is_ok()
    );
    let checkpoint = create_durable_session_state(&HarnessSession {
        session_id: owner.clone(),
        ..Default::default()
    });
    assert!(checkpoint.session().sandbox_state.is_none());
    let mut context = adam_context::ContextContainer::new();
    context.set(&BUNDLE_KEY, bundle);
    context.set(&SESSION_ID_KEY, owner.clone());
    let serialized = adam_context::serialize_context(&context).unwrap();
    let engine = adam_workflow::Engine::new(
        Arc::new(adam_workflow::MemoryStore::default()),
        adam_workflow::WorkflowRegistry::new(),
        adam_workflow::EngineConfig {
            park_after: std::time::Duration::ZERO,
            ..adam_workflow::EngineConfig::for_deployment("native-terminal-key-lookup")
        },
    );
    engine
        .registry()
        .register_fn("native-terminal-key-lookup", move |ctx, _| {
            let serialized = serialized.clone();
            let checkpoint = checkpoint.clone();
            Box::pin(async move {
                let children = StepChildSessionRuntime::new(
                    ctx.clone(),
                    Arc::new(RootOnlyChildSessionRuntime),
                );
                let writable = ctx.writable(None);
                let result = finalize_session(
                    &SessionTerminalOutcome::Done(TurnOutcome::Done {
                        output: json!("completed-without-checkpoint"),
                        is_error: None,
                        usage: None,
                        usage_delta: None,
                    }),
                    SessionFinalizationContext {
                        ctx: &ctx,
                        caller: None,
                        serialized_context: &serialized,
                        session_state: Some(&checkpoint),
                        mode: RunMode::Task,
                        session_writable: &writable,
                        children: children.as_ref(),
                        children_terminated: true,
                    },
                )
                .await
                .map_err(|error| adam_workflow::WorkflowError::failed(error.to_string()))?;
                // Park after the physical source and private proof are gone. Replay must use
                // saved lookup/cleanup/checkpoint/ACK results, never re-resolve the name.
                ctx.sleep(chrono::Duration::seconds(1)).await?;
                Ok(json!({"result":result}))
            })
        });
    let run = engine
        .start(
            "native-terminal-key-lookup",
            JsonValue::Null,
            adam_workflow::StartOptions {
                run_id: Some(owner.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "The native test driver bounds total execution outside the workflow."
    )]
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let parked = engine.execute_once(&owner).await.unwrap();
        assert!(
            matches!(
                parked,
                adam_workflow::ExecutionOutcome::Parked { wake_at: Some(_) }
            ),
            "post-ACK workflow must actually park: {parked:?}"
        );
        assert!(
            backend
                .client()
                .inspect_container(&container, None)
                .await
                .is_err()
        );
        assert!(
            !std::fs::read_dir(root.path().join("authority"))
                .unwrap()
                .any(|entry| entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("source-"))
        );
        engine.drive(&owner).await.unwrap();
        run.return_value().await.unwrap()
    })
    .await
    .expect("native finalization and replay must settle");
    assert_eq!(result["result"]["output"], "completed-without-checkpoint");
    let events = engine.store().list_events(&owner, 0, 1000).await.unwrap();
    std::fs::write(
        root.path().join("journal.json"),
        serde_json::to_vec_pretty(&events).unwrap(),
    )
    .unwrap();
    let steps = events
        .iter()
        .filter_map(|event| match &event.data {
            EventData::StepCreated { step_name, input } => Some((step_name.as_str(), input)),
            _ => None,
        })
        .collect::<Vec<_>>();
    let cleanup = steps
        .iter()
        .find(|(name, _)| *name == "endSessionSandbox")
        .expect("real cleanup step");
    let lookup = steps
        .iter()
        .find(|(name, _)| *name == "resolveTerminalSessionSandbox")
        .expect("durable lookup step");
    assert!(lookup.1["sessionState"]["snapshot"]["session"]["sandboxState"].is_null());
    assert_eq!(
        cleanup.1["sessionState"]["snapshot"]["session"]["sandboxState"]["metadata"]["containerId"],
        container
    );
    assert!(
        steps
            .iter()
            .any(|(name, _)| *name == "checkpointTerminalSessionSandbox")
    );
    assert!(
        steps
            .iter()
            .any(|(name, _)| *name == "acknowledgeSessionSandboxCleanup")
    );
    assert!(
        backend
            .client()
            .inspect_container(&container, None)
            .await
            .is_err(),
        "actual source must be gone"
    );
    assert!(
        !std::fs::read_dir(root.path().join("authority"))
            .unwrap()
            .any(|entry| entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("source-")),
        "private completion proof retired only after ACK"
    );
}
