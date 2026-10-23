#![allow(
    clippy::disallowed_methods,
    reason = "all timers in this fixture module bound actual subprocess readiness and cleanup, not durable workflows"
)]
use super::*;
use adam_sandbox::pi_remote_unix_ops::{RemoteTermination, RemoteUnixError};
use std::{os::unix::fs::PermissionsExt as _, sync::atomic::Ordering};

impl Fixture {
    fn slow_cat(&self, partial: bool) -> (std::fs::File, PathBuf) {
        let bin = self.root.join("test-bin");
        std::fs::create_dir(&bin).unwrap();
        let fifo = self.root.join("gate");
        assert!(
            std::process::Command::new("/usr/bin/mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        // Keep a writer attached so opening the FIFO cannot block before Bash's finite read
        // timeout starts. Both fixture reads are finite; a child exits within four seconds even if cleanup fails.
        let owner = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fifo)
            .unwrap();
        let marker = self.root.join("started");
        let prefix = if partial {
            "if [ \"$#\" -gt 0 ]; then exec /bin/cat \"$@\"; fi\nIFS= read -r -t 2 line || exit 71; printf '%s' \"$line\"\n"
        } else {
            ""
        };
        let script = format!(
            "#!/bin/bash\n{prefix}printf started > \"$ADAM_TEST_MARKER\"\nIFS= read -r -t 2 ignored < \"$ADAM_TEST_GATE\"\nexit 71\n"
        );
        let path = bin.join("cat");
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        (owner, marker)
    }
    async fn slow_ops(&self, abort: CancelToken) -> RemoteUnixPiOps {
        RemoteUnixPiOps::new(
            self.session.clone(),
            self.policy(),
            abort,
            RemoteUnixLimits::default(),
        )
        .await
        .unwrap()
        .with_env(
            [
                (
                    "PATH".into(),
                    format!("{}:/usr/bin:/bin", self.root.join("test-bin").display()),
                ),
                (
                    "ADAM_TEST_MARKER".into(),
                    self.root.join("started").to_str().unwrap().into(),
                ),
                (
                    "ADAM_TEST_GATE".into(),
                    self.root.join("gate").to_str().unwrap().into(),
                ),
            ]
            .into(),
        )
    }
}

async fn started(marker: &std::path::Path) {
    // Concrete adapter/fixture timeout, never a durable workflow timer.
    #[allow(
        clippy::disallowed_methods,
        reason = "bounded real subprocess fixture readiness"
    )]
    async fn poll(marker: &std::path::Path) {
        while !marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
    tokio::time::timeout(std::time::Duration::from_secs(3), poll(marker))
        .await
        .unwrap();
}

#[tokio::test]
async fn already_cancelled_remote_scope_never_admits_a_process_or_file_effect() {
    let f = Fixture::new().await;
    let abort = CancelToken::new();
    abort.cancel();
    assert!(
        RemoteUnixPiOps::new(
            f.session.clone(),
            f.policy(),
            abort,
            RemoteUnixLimits::default()
        )
        .await
        .is_err()
    );
    assert_eq!(f.calls.spawns.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn actual_remote_read_cancellation_kills_and_reaps_the_tracked_leader() {
    let f = Fixture::new().await;
    f.seed("repo/input", b"inside");
    let (_fifo, marker) = f.slow_cat(false);
    let abort = CancelToken::new();
    let ops = f.slow_ops(abort.clone()).await;
    let read = tokio::spawn(async move { ops.read_buffer("input").await });
    started(&marker).await;
    abort.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                may_be_partial: false,
                termination: RemoteTermination::LeaderExited(_)
            })
        ),
        "{result:?}"
    );
    assert!(f.calls.kills.load(Ordering::SeqCst) > 0);
    assert_exact_leader_reaped(&f).await;
}

#[tokio::test]
async fn actual_remote_partial_write_reports_cancellation_without_callback_or_retry() {
    let f = Fixture::new().await;
    f.seed("repo/output", b"original");
    let (_fifo, marker) = f.slow_cat(true);
    let abort = CancelToken::new();
    let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = changes.clone();
    let ops = f
        .slow_ops(abort.clone())
        .await
        .with_file_change_listener(Arc::new(move |change| {
            record.lock().unwrap().push(change.clone())
        }));
    let write = tokio::spawn(async move {
        ops.write_file("output", &format!("first line\n{}", "z".repeat(65536)))
            .await
    });
    started(&marker).await;
    abort.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(1), write)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                may_be_partial: true,
                termination: RemoteTermination::LeaderExited(_)
            })
        ),
        "{result:?}"
    );
    assert_eq!(
        std::fs::read(f.root.join("repo/output")).unwrap(),
        b"first line"
    );
    assert!(changes.lock().unwrap().is_empty());
    assert!(f.calls.kills.load(Ordering::SeqCst) > 0);
    assert_exact_leader_reaped(&f).await;
}

async fn assert_exact_leader_reaped(fixture: &Fixture) {
    let leader = fixture
        .calls
        .processes
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    tokio::time::timeout(std::time::Duration::from_secs(1), leader.wait())
        .await
        .expect("tracked leader must terminate, not merely receive a kill request")
        .expect("tracked leader wait must succeed");
}

#[tokio::test]
async fn dropping_an_admitted_read_future_keeps_supervisor_cleanup_ownership() {
    let f = Fixture::new().await;
    f.seed("repo/input", b"inside");
    let (_fifo, marker) = f.slow_cat(false);
    let ops = f.slow_ops(CancelToken::new()).await;
    let read = tokio::spawn(async move { ops.read_buffer("input").await });
    started(&marker).await;
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    #[allow(
        clippy::disallowed_methods,
        reason = "bounded actual-child cleanup observation"
    )]
    async fn killed(f: &Fixture) {
        while f.calls.kills.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
    tokio::time::timeout(std::time::Duration::from_secs(1), killed(&f))
        .await
        .unwrap();
    assert_exact_leader_reaped(&f).await;
}

#[tokio::test]
async fn exec_deadline_seconds_cancels_the_actual_leader_and_reports_possible_effects() {
    let f = Fixture::new().await;
    let (_fifo, marker) = f.slow_cat(false);
    let ops = f.slow_ops(CancelToken::new()).await;
    let result = ops
        .exec(
            "exec cat",
            ".",
            PiExecOptions {
                timeout_seconds: Some(0.2),
                ..Default::default()
            },
        )
        .await;
    assert!(
        marker.exists(),
        "real command must start before the deadline"
    );
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                may_be_partial: true,
                termination: RemoteTermination::LeaderExited(_)
            })
        ),
        "{result:?}"
    );
    assert_exact_leader_reaped(&f).await;
}

#[tokio::test]
async fn cancellation_while_supervisor_is_queued_prevents_backend_admission() {
    let f = Fixture::new().await;
    let abort = CancelToken::new();
    let ops = RemoteUnixPiOps::new(
        f.session.clone(),
        f.policy(),
        abort.clone(),
        RemoteUnixLimits::default(),
    )
    .await
    .unwrap();
    let mut future = Box::pin(ops.read_buffer("input"));
    assert!(futures::poll!(&mut future).is_pending());
    // This current-thread test has not yielded to the queued supervisor yet.
    abort.cancel();
    let result = future.await;
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                may_be_partial: false,
                termination: RemoteTermination::NotStarted
            })
        ),
        "{result:?}"
    );
    assert_eq!(f.calls.spawns.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn exec_timeout_also_covers_the_actual_cwd_resolution_probe() {
    let f = Fixture::new().await;
    let (_fifo, marker) = f.slow_cat(false);
    let path = f.root.join("test-bin/realpath");
    std::fs::write(&path,"#!/bin/bash\nprintf started > \"$ADAM_TEST_MARKER\"; IFS= read -r -t 2 ignored < \"$ADAM_TEST_GATE\"; exit 71\n").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let ops = f.slow_ops(CancelToken::new()).await;
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        ops.exec(
            "printf forbidden > forbidden",
            ".",
            PiExecOptions {
                timeout_seconds: Some(0.2),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("exec deadline must include its cwd probe");
    assert!(marker.exists());
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                may_be_partial: false,
                termination: RemoteTermination::LeaderExited(_)
            })
        ),
        "{result:?}"
    );
    assert!(!f.root.join("repo/forbidden").exists());
    assert_exact_leader_reaped(&f).await;
}

#[tokio::test]
async fn cancellation_during_delayed_spawn_response_retains_the_admitted_handle_without_retry() {
    let f = Fixture::new().await;
    f.seed("repo/input", b"inside");
    let (_fifo, marker) = f.slow_cat(false);
    let abort = CancelToken::new();
    let ops = f.slow_ops(abort.clone()).await;
    let (release, gate) = tokio::sync::oneshot::channel();
    *f.calls.response_gate.lock().unwrap() = Some(gate);
    let read = tokio::spawn(async move { ops.read_buffer("input").await });
    started(&marker).await;
    abort.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                may_be_partial: false,
                termination: RemoteTermination::Unverified(_)
            })
        ),
        "{result:?}"
    );
    release.send(()).unwrap();
    wait_for_kill(&f).await;
    assert_exact_leader_reaped(&f).await;
    assert_eq!(
        f.calls.spawns.load(Ordering::SeqCst),
        2,
        "one probe and one read, never retry"
    );
}

#[tokio::test]
async fn kill_response_failure_does_not_skip_a_successful_verifying_wait() {
    let f = Fixture::new().await;
    f.seed("repo/input", b"inside");
    let (_fifo, marker) = f.slow_cat(false);
    let abort = CancelToken::new();
    let ops = f.slow_ops(abort.clone()).await;
    *f.calls.fault.lock().unwrap() = Some(transport::Fault::DataKillError);
    let read = tokio::spawn(async move { ops.read_buffer("input").await });
    started(&marker).await;
    abort.cancel();
    let result = read.await.unwrap();
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                termination: RemoteTermination::LeaderExited(_),
                ..
            })
        ),
        "{result:?}"
    );
    assert_exact_leader_reaped(&f).await;
}

#[tokio::test]
async fn lost_wait_response_is_reported_unverified_even_after_a_real_kill_request() {
    let f = Fixture::new().await;
    f.seed("repo/input", b"inside");
    let (_fifo, marker) = f.slow_cat(false);
    let abort = CancelToken::new();
    let ops = f.slow_ops(abort.clone()).await;
    *f.calls.fault.lock().unwrap() = Some(transport::Fault::DataWaitError);
    let read = tokio::spawn(async move { ops.read_buffer("input").await });
    started(&marker).await;
    abort.cancel();
    let result = read.await.unwrap();
    assert!(
        matches!(
            result,
            Err(RemoteUnixError::Cancelled {
                termination: RemoteTermination::Unverified(_),
                ..
            }) | Err(RemoteUnixError::Transport {
                termination: RemoteTermination::Unverified(_),
                ..
            })
        ),
        "{result:?}"
    );
    wait_for_kill(&f).await;
    assert_exact_leader_reaped(&f).await;
}

#[allow(
    clippy::disallowed_methods,
    reason = "bounded actual-child cleanup observation"
)]
async fn wait_for_kill(f: &Fixture) {
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while f.calls.kills.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}
