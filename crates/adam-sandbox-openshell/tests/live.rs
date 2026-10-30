//! Opt-in real gateway test; creates and deletes only its own sandbox.
use adam_definitions::sandbox::*;
use adam_sandbox_openshell::{OpenShellBackend, OpenShellConfig};
use std::path::PathBuf;

#[expect(
    clippy::disallowed_methods,
    reason = "opt-in runtime test setup, not a durable workflow"
)]
#[tokio::test]
#[ignore = "requires configured OpenShell gateway; set ADAM_OPENSHELL_RUNTIME and ADAM_OPENSHELL_IMAGE"]
async fn files_and_session_identity_survive_stop_and_reopen()
-> Result<(), adam_definitions::BoxError> {
    let root = PathBuf::from(std::env::var("ADAM_OPENSHELL_RUNTIME")?);
    let backend = OpenShellBackend::new(OpenShellConfig {
        cli: PathBuf::from(std::env::var("ADAM_OPENSHELL_CLI")?),
        gateway: "local-foundation".into(),
        config_home: root.join("config"),
        state_home: root.join("state"),
        tls_directory: root.join("tls"),
        image: std::env::var("ADAM_OPENSHELL_IMAGE")?,
    })?;
    let key = format!(
        "adapter-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    );
    let template = format!("template-{key}");
    let warmed = backend
        .prewarm(SandboxBackendPrewarmInput {
            template_key: template.clone(),
            bootstrap: None,
            log: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: root.display().to_string(),
            },
            seed_files: vec![SandboxSeedFile {
                path: "seed.md".into(),
                content: "seeded".into(),
            }],
        })
        .await?;
    assert!(!warmed.reused);
    let input = SandboxBackendCreateInput {
        template_key: Some(template),
        session_key: key,
        existing_metadata: None,
        tags: None,
        runtime_context: SandboxBackendRuntimeContext {
            app_root: root.display().to_string(),
        },
    };
    let handle = backend.create(input.clone()).await?;
    assert!(
        backend.create(input.clone()).await.is_err(),
        "must not adopt a sandbox without saved identity"
    );
    let session = handle.session();
    assert_eq!(
        session
            .read_text_file(SandboxReadTextFileOptions {
                path: "seed.md".into(),
                ..Default::default()
            })
            .await?
            .as_deref(),
        Some("seeded")
    );
    session
        .write_text_file(
            "knowledge/feature.md",
            "---\ntype: Feature\n---\nPersist me.\n".into(),
        )
        .await?;
    assert!(
        session
            .write_text_file("../outside", "denied".into())
            .await
            .is_err()
    );
    let attack = session.run(SandboxRunOptions {
        cmd: "/bin/sh".into(), args: vec!["-c".into(), "mkdir -p /tmp/adam-scope-control; ln -s /tmp/adam-scope-control /sandbox/escape; test ! -S /var/run/docker.sock".into()], ..Default::default()
    }).await?;
    assert_eq!(attack.exit_code, 0);
    assert!(
        session
            .write_text_file("escape/outside", "denied".into())
            .await
            .is_err()
    );
    session
        .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
        .await?;
    let state = handle.capture_state().await?;
    let mut stale = state.metadata.clone();
    stale.insert("id".into(), serde_json::json!("stale-sandbox-id"));
    assert!(
        backend
            .create(SandboxBackendCreateInput {
                existing_metadata: Some(stale),
                ..input.clone()
            })
            .await
            .is_err()
    );
    let id = session.id().to_owned();
    let admitted = session
        .acquire_operation_lease()
        .await?
        .ok_or("provider lease unavailable")?;
    assert!(
        handle.stop().await.is_err(),
        "cannot suspend an admitted effect"
    );
    drop(admitted);
    handle.stop().await?;
    let resumed = backend
        .create(SandboxBackendCreateInput {
            existing_metadata: Some(state.metadata.clone()),
            ..input.clone()
        })
        .await?;
    assert_eq!(resumed.session().id(), id);
    assert!(
        session
            .write_text_file("knowledge/feature.md", "stale writer".into())
            .await
            .is_err()
    );
    assert!(
        handle.stop().await.is_err(),
        "stale owner cannot stop the resumed workspace"
    );
    let resumed_state = resumed.capture_state().await?;
    assert!(
        resumed_state.metadata["ownershipGeneration"].as_u64()
            > state.metadata["ownershipGeneration"].as_u64()
    );
    assert!(
        backend
            .create(SandboxBackendCreateInput {
                existing_metadata: Some(state.metadata.clone()),
                tags: Some([("adam.ownerTurnSequence".into(), "1".into())].into()),
                ..input.clone()
            })
            .await
            .is_err(),
        "an old persisted generation cannot take the next turn"
    );
    assert_eq!(
        resumed
            .session()
            .read_text_file(SandboxReadTextFileOptions {
                path: "knowledge/feature.md".into(),
                ..Default::default()
            })
            .await?
            .as_deref(),
        Some("---\ntype: Feature\n---\nPersist me.\n")
    );
    let result = resumed
        .session()
        .run(SandboxRunOptions {
            cmd: "/bin/cat".into(),
            args: vec!["/sandbox/knowledge/feature.md".into()],
            ..Default::default()
        })
        .await?;
    assert_eq!(result.exit_code, 0);
    assert!(result.stdout.contains("Persist me."));
    let process = resumed
        .session()
        .spawn(SandboxSpawnOptions {
            cmd: "/bin/sleep".into(),
            args: vec!["30".into()],
            ..Default::default()
        })
        .await?;
    process.kill().await?;
    assert!(process.wait().await.is_err());
    let resumed = backend
        .create(SandboxBackendCreateInput {
            existing_metadata: Some(resumed_state.metadata),
            ..input.clone()
        })
        .await?;
    assert_eq!(resumed.session().id(), id);
    resumed
        .session()
        .remove_path(SandboxRemovePathOptions {
            path: ".adam-template-ready".into(),
            ..Default::default()
        })
        .await?;
    assert!(
        backend
            .create(SandboxBackendCreateInput {
                existing_metadata: Some(state.metadata.clone()),
                ..input.clone()
            })
            .await
            .is_err()
    );
    resumed.delete(SandboxDeleteOptions::default()).await?;
    assert!(
        backend
            .create(SandboxBackendCreateInput {
                existing_metadata: Some(state.metadata),
                ..input
            })
            .await
            .is_err()
    );
    Ok(())
}
