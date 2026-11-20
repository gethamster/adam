//! Actual linked-agent journeys; pure directory/liveness edge cases live beside the owner helper.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use adam_evals::spawn::spawn_target;
use serde_json::Value;
use tokio::process::Command;

use super::fixture::{self, Fixture};

pub async fn coexist_with_dev(f: &Fixture) {
    let mut dev = f.dev().await;
    let dev_url = format!("http://{}", dev.public_addr());
    let dev_session = fixture::create(&dev_url, "Dev owns this durable conversation").await;
    fixture::traces(&f.root).await;
    let dev_trace_root = f.root.join(".adam/traces/v1");
    let dev_segments = fixture::snapshot(&dev_trace_root);
    assert!(!dev_segments.is_empty());
    let dev_compile = fixture::snapshot(&f.root.join(".adam/compile"));
    let dev_discovery = fixture::snapshot(&f.root.join(".adam/discovery"));
    assert!(!dev_compile.is_empty());
    assert!(f.root.join(".adam/adam.db").is_file());

    let one = f.eval("eval-one", false).await;
    let two = f.eval("eval-two", false).await;
    let one_root = fixture::assert_owned(&one, &f.root);
    let two_root = fixture::assert_owned(&two, &f.root);
    assert_ne!(one_root, two_root);
    assert_ne!(
        fixture::owner(&one_root)["generation"],
        fixture::owner(&two_root)["generation"]
    );
    let one_session = fixture::create(one.url(), "First eval owns its own journal").await;
    let two_session = fixture::create(two.url(), "Second eval owns a different journal").await;
    // These independent read-only probes retain every cross-journal assertion while the
    // same three real owners remain alive; client missing-session retries need not serialize.
    let foreign_probes = [
        (one.url(), dev_session.session_id()),
        (two.url(), dev_session.session_id()),
        (&dev_url, one_session.session_id()),
        (&dev_url, two_session.session_id()),
        (one.url(), two_session.session_id()),
        (two.url(), one_session.session_id()),
    ];
    futures::future::join_all(
        foreign_probes
            .into_iter()
            .map(|(url, foreign)| fixture::rejects_foreign(url, foreign)),
    )
    .await;
    // Compare only already-written immutable segments, before asking dev to do more work.
    // Other asynchronous dev spans may legitimately add new files.
    let current_segments = fixture::snapshot(&dev_trace_root);
    for (path, digest) in dev_segments {
        assert_eq!(
            current_segments.get(&path),
            Some(&digest),
            "eval startup must not overwrite or prune an existing dev trace segment: {path:?}"
        );
    }
    fixture::continued(&dev_session, "Dev continues while both evals are alive").await;
    fixture::assert_artifacts(&one_root, &f.root);
    fixture::assert_artifacts(&two_root, &f.root);
    fixture::traces(&one_root).await;
    fixture::traces(&two_root).await;
    fixture::traces(&f.root).await;
    assert_eq!(
        fixture::snapshot(&f.root.join(".adam/compile")),
        dev_compile
    );
    assert_eq!(
        fixture::snapshot(&f.root.join(".adam/discovery")),
        dev_discovery
    );

    one.shutdown().await.expect("owned eval one shuts down");
    assert!(!one_root.exists());
    assert!(two_root.exists());
    fixture::continued(
        &two_session,
        "The other eval still serves after its sibling closes",
    )
    .await;
    fixture::continued(&dev_session, "Dev still serves after the first eval closes").await;

    // Real worker replacement; the builder reuses the prepared executable, never cargo.
    dev.structural_rebuild().await;
    assert_eq!(dev.current_generation(), 1);
    fixture::continued(
        &dev_session,
        "The same persisted dev session resumes on generation one",
    )
    .await;
    fixture::continued(&two_session, "Dev promotion cannot claim this eval's run").await;
    two.shutdown().await.expect("owned eval two shuts down");
    assert!(!two_root.exists());
    fixture::continued(
        &dev_session,
        "Dev continues after both owned directories are removed",
    )
    .await;
    assert!(f.root.join(".adam/adam.db").is_file());
    dev.shutdown().await;
}

struct Workspace {
    child: tokio::process::Child,
    group: i32,
}
impl Drop for Workspace {
    fn drop(&mut self) {
        // SAFETY: this test created and retained the exact group until close.
        if self.group > 0 {
            unsafe {
                libc::kill(-self.group, libc::SIGKILL);
            }
        }
    }
}
impl Workspace {
    async fn close(mut self) {
        // SAFETY: signal only this fixture's retained group leader.
        unsafe {
            libc::kill(self.group, libc::SIGTERM);
        }
        let _ = tokio::time::timeout(Duration::from_secs(30), self.child.wait()).await;
        unsafe {
            libc::kill(-self.group, libc::SIGKILL);
        }
        let _ = self.child.wait().await;
        fixture::wait_for("workspace child group termination", || {
            !fixture::alive(-self.group)
        })
        .await;
        self.group = 0;
    }
}

pub async fn workspace(f: &Fixture) {
    // The current workspace gateway intentionally has no root /eve/v1/health. Do not fake one
    // for spawn_target: exercise its actual member routing through the real workspace command.
    let state = f.temporary.path().join("workspace-runtime");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut command = Command::new(&f.workspace_binary);
    command
        .args([
            "serve",
            "--workspace",
            "--dev",
            "--host",
            "127.0.0.1",
            "--port",
        ])
        .arg(port.to_string())
        .arg("--app-root")
        .arg(&f.workspace_root)
        .current_dir(&f.workspace_root)
        .envs(f.environment("workspace"))
        .env("ADAM_DEV_STATE_DIR", &state)
        .env("ADAM_DB", state.join(".adam/adam.db"))
        .env("ADAM_GENERATION", "eval-state-workspace")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .process_group(0);
    let child = command.spawn().unwrap();
    let process = Workspace {
        group: child.id().unwrap() as i32,
        child,
    };
    let research = format!("http://127.0.0.1:{port}/eve/research");
    let support = format!("http://127.0.0.1:{port}/eve/support");
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if fixture::client(&research).health().await.is_ok()
                && fixture::client(&support).health().await.is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("both actual workspace members healthy");
    let a = fixture::create(&research, "Research owns its durable workspace session").await;
    let b = fixture::create(&support, "Support owns its different workspace session").await;
    fixture::rejects_foreign(&support, a.session_id()).await;
    fixture::rejects_foreign(&research, b.session_id()).await;
    for name in ["research", "support"] {
        let member = state.join("agents").join(name);
        let source_root = f
            .workspace_root
            .join("agents")
            .join(name)
            .canonicalize()
            .unwrap();
        fixture::assert_artifacts(&member, &source_root);
        fixture::traces(&member).await;
        assert!(
            !f.workspace_root
                .join("agents")
                .join(name)
                .join(".adam/adam.db")
                .exists()
        );
    }
    fixture::continued(&a, "A later research turn remains on the research journal").await;
    fixture::continued(&b, "A later support turn remains on the support journal").await;
    process.close().await;
    std::fs::remove_dir_all(state).unwrap(); // Explicitly test-owned root, after confirmed group death.
}

fn run_directories(root: &Path) -> Vec<PathBuf> {
    let parent = root.join(".adam/eval-servers");
    let Ok(entries) = std::fs::read_dir(parent) else {
        return vec![];
    };
    let mut paths: Vec<_> = entries.map(|entry| entry.unwrap().path()).collect();
    paths.sort();
    paths
}

pub async fn startup_and_abandoned(f: &Fixture) {
    let before = run_directories(&f.root);
    let mut invalid = f.options("invalid", false);
    invalid.serve_args = vec!["serve".into(), "--invalid-eval-fixture-flag".into()];
    invalid.health_timeout = Duration::from_millis(300);
    assert!(spawn_target(invalid).await.is_err());
    assert_eq!(
        run_directories(&f.root),
        before,
        "startup failure removes only its stopped owned state"
    );

    let dropped = f.eval("dropped", false).await;
    let dropped_root = fixture::assert_owned(&dropped, &f.root);
    let dropped_record = fixture::owner(&dropped_root);
    let dropped_group = dropped.pid().unwrap() as i32;
    drop(dropped);
    fixture::wait_for("dropped target's child/group exit", || {
        !fixture::alive(-dropped_group)
    })
    .await;
    assert!(
        dropped_root.exists(),
        "Drop cannot infer async teardown/cleanup completion"
    );
    let next = f.eval("after-drop", false).await;
    assert!(
        dropped_root.exists(),
        "a still-live runner keeps its record conservatively owned"
    );
    next.shutdown().await.unwrap();
    assert_eq!(fixture::owner(&dropped_root), dropped_record);
    std::fs::remove_dir_all(&dropped_root).unwrap(); // This test owns the exact stopped record.

    let information = f.temporary.path().join("abandoned-runner.json");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "real_eval_servers_isolate_owned_state_from_dev_and_each_other",
            "--ignored",
            "--nocapture",
        ])
        .env(fixture::ABANDONED_RUNNER_ENV, &information)
        .env("ADAM_EVAL_STATE_RUNNER_SCRIPT", &f.script)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(40), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let record: Value = serde_json::from_slice(&std::fs::read(&information).unwrap()).unwrap();
    let abandoned_root = PathBuf::from(record["root"].as_str().unwrap());
    let group = record["child"].as_u64().unwrap() as i32;
    let was_live = fixture::alive(group) || fixture::alive(-group);
    let probe = f.eval("abandoned-probe", false).await;
    if was_live && (fixture::alive(group) || fixture::alive(-group)) {
        // A killed/exited runner is not permission to delete a child that still survives
        // (macOS). Linux's parent-death signal may legitimately finish during this probe.
        assert!(abandoned_root.exists());
    }
    probe.shutdown().await.unwrap();
    if fixture::alive(-group) {
        // SAFETY: exact process group came from this test's own healthy child-runner receipt.
        unsafe {
            libc::kill(-group, libc::SIGKILL);
        }
    }
    fixture::wait_for("abandoned fixture group gone", || {
        !fixture::alive(group) && !fixture::alive(-group)
    })
    .await;
    let sweep = f.eval("dead-owner-sweep", false).await;
    assert!(
        !abandoned_root.exists(),
        "a fully identified dead runner/child/group is reclaimed on next acquisition"
    );
    sweep.shutdown().await.unwrap();
}
