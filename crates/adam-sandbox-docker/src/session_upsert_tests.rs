//! Real Docker first-open races between independent SDK processes.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use adam_definitions::sandbox::{SandboxBackendRuntimeContext, SandboxRunOptions};
use serde_json::json;

use super::*;

const CHILD: &str = "backend::session_upsert_tests::independent_sdk_open_worker";

struct Workers(Vec<(&'static str, Child)>);

impl Drop for Workers {
    fn drop(&mut self) {
        for (_, child) in &mut self.0 {
            if matches!(child.try_wait(), Ok(None)) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

fn input(key: &str, root: &Path) -> SandboxBackendCreateInput {
    SandboxBackendCreateInput {
        session_key: key.into(),
        template_key: None,
        existing_metadata: None,
        tags: Some(std::collections::BTreeMap::from([(
            "sessionId".into(),
            key.into(),
        )])),
        runtime_context: SandboxBackendRuntimeContext {
            app_root: root.display().to_string(),
        },
    }
}

#[tokio::test]
#[ignore = "isolated helper invoked by the native parent fixture"]
async fn independent_sdk_open_worker() {
    let root = PathBuf::from(std::env::var_os("ADAM_UPSERT_WORKER_ROOT").expect("worker root"));
    let worker = std::env::var("ADAM_UPSERT_WORKER").unwrap();
    let key = std::fs::read_to_string(root.join("key")).unwrap();
    let backend = DockerBackend::with_options(DockerSandboxCreateOptions {
        env: Some(std::collections::BTreeMap::from([(
            "ADAM_UPSERT_OPTION".into(),
            worker.clone(),
        )])),
        pull_policy: Some(crate::options::DockerSandboxPullPolicy::Never),
        ..Default::default()
    })
    .unwrap();
    backend.docker.ping().await.unwrap();
    assert!(
        backend.image_exists(BASE_IMAGE).await.unwrap(),
        "native base image required"
    );
    std::fs::write(root.join(format!("{worker}.ready")), b"ready").unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !root.join("start").exists() {
        assert!(Instant::now() < deadline, "native start gate timed out");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let handle = backend
        .create(input(&key, &root))
        .await
        .expect("concurrent open");
    let state = handle.capture_state().await.unwrap();
    let output = handle.session().run(SandboxRunOptions::shell(format!("printf '%s' \"$ADAM_UPSERT_OPTION\"; printf '%s' '{worker}' > /workspace/worker-{worker}"))).await.unwrap();
    assert_eq!(output.exit_code, 0);
    std::fs::write(
        root.join(format!("{worker}.json")),
        serde_json::to_vec_pretty(&json!({"state":state,"option":output.stdout})).unwrap(),
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the explicitly configured native Docker qualification daemon"]
async fn independent_processes_open_one_initialized_workspace_and_keep_first_options() {
    let backend = DockerBackend::new().expect("native Docker configuration");
    backend
        .docker
        .ping()
        .await
        .expect("native daemon required; do not silently skip");
    assert!(
        backend.image_exists(BASE_IMAGE).await.unwrap(),
        "native base image required"
    );
    let mut temporary = tempfile::Builder::new()
        .prefix("sandbox-upsert-")
        .tempdir()
        .unwrap();
    if let Some(root) = std::env::var_os("ADAM_UPSERT_DIAGNOSTIC_ROOT") {
        temporary.close().unwrap();
        temporary = tempfile::Builder::new()
            .prefix("sandbox-upsert-")
            .tempdir_in(root)
            .unwrap();
        temporary.disable_cleanup(true);
    }
    let root = temporary.path();
    eprintln!("native_sandbox_upsert_directory={}", root.display());
    let key = format!(
        "p1-upsert-{}-{}",
        std::process::id(),
        root.file_name().unwrap().to_string_lossy()
    );
    std::fs::write(root.join("key"), &key).unwrap();
    assert!(
        backend
            .container_running(&DockerBackend::container_name(&key))
            .await
            .unwrap()
            .is_none()
    );
    let mut workers = Workers(Vec::new());
    for worker in ["one", "two", "three", "four"] {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CHILD, "--ignored", "--nocapture"])
            .env("ADAM_UPSERT_WORKER_ROOT", root)
            .env("ADAM_UPSERT_WORKER", worker)
            .stdout(Stdio::from(
                std::fs::File::create(root.join(format!("{worker}.stdout"))).unwrap(),
            ))
            .stderr(Stdio::from(
                std::fs::File::create(root.join(format!("{worker}.stderr"))).unwrap(),
            ))
            .spawn()
            .unwrap();
        workers.0.push((worker, child));
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    while !workers
        .0
        .iter()
        .all(|(worker, _)| root.join(format!("{worker}.ready")).exists())
    {
        assert!(
            Instant::now() < deadline,
            "native workers failed before open"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::write(root.join("start"), b"start").unwrap();
    let statuses = workers
        .0
        .iter_mut()
        .map(|(worker, child)| (*worker, child.wait().unwrap().success()))
        .collect::<Vec<_>>();
    std::fs::write(
        root.join("statuses.json"),
        serde_json::to_vec_pretty(&statuses).unwrap(),
    )
    .unwrap();
    // Retain state and files before deleting this fixture's exact, previously absent key.
    let inspection = backend
        .docker
        .inspect_container(&DockerBackend::container_name(&key), None)
        .await
        .unwrap();
    std::fs::write(
        root.join("container.json"),
        serde_json::to_vec_pretty(&inspection).unwrap(),
    )
    .unwrap();
    let handle = backend.create(input(&key, root)).await.unwrap();
    let files = handle
        .session()
        .run(SandboxRunOptions::shell("cat /workspace/worker-*"))
        .await
        .unwrap();
    std::fs::write(root.join("workspace.txt"), &files.stdout).unwrap();
    let before = handle.capture_state().await.unwrap();
    handle.stop().await.unwrap();
    // A new SDK process's current definition applies only to new compute. An existing
    // workspace must reopen even when neither its new template nor base image exists.
    let changed = DockerBackend::with_options(DockerSandboxCreateOptions {
        image: Some("invalid.invalid/adam-upsert-definition-must-not-run:changed".into()),
        env: Some(std::collections::BTreeMap::from([(
            "ADAM_UPSERT_OPTION".into(),
            "changed".into(),
        )])),
        pull_policy: Some(crate::options::DockerSandboxPullPolicy::Never),
        ..Default::default()
    })
    .unwrap();
    let mut reopen = input(&key, root);
    reopen.template_key = Some("nonexistent-updated-template".into());
    let reopened = changed.create(reopen).await.unwrap();
    assert_eq!(
        reopened.capture_state().await.unwrap().metadata["containerId"],
        before.metadata["containerId"]
    );
    let kept_option = reopened
        .session()
        .run(SandboxRunOptions::shell(
            "printf '%s' \"$ADAM_UPSERT_OPTION\"",
        ))
        .await
        .unwrap();
    std::fs::write(
        root.join("reopened.json"),
        serde_json::to_vec_pretty(
            &json!({"state":reopened.capture_state().await.unwrap(),"option":kept_option.stdout}),
        )
        .unwrap(),
    )
    .unwrap();
    reopened
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
    assert!(
        backend
            .container_running(&DockerBackend::container_name(&key))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        statuses.iter().all(|(_, ok)| *ok),
        "one or more independent opens failed; retained worker logs"
    );
    let rows = workers
        .0
        .iter()
        .map(|(worker, _)| {
            serde_json::from_slice::<adam_protocol::JsonValue>(
                &std::fs::read(root.join(format!("{worker}.json"))).unwrap(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    assert!(
        rows.iter()
            .all(|row| row["state"]["metadata"]["containerId"]
                == rows[0]["state"]["metadata"]["containerId"])
    );
    assert!(rows.iter().all(|row| row["option"] == rows[0]["option"]));
    assert_eq!(kept_option.stdout, rows[0]["option"]);
    assert_eq!(files.stdout.len(), "onetwothreefour".len());
}
