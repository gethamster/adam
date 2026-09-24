//! Port of `execution/sandbox/development-prewarm.test.ts` (eve renamed this file to
//! `execution/sandbox/development-lazy-prewarm.scenario.test.ts` upstream; same 6 cases,
//! confirmed by content: `ensureDevelopmentSandboxesPrepared`'s `describe("lazy development
//! preparation")` block).
//!
//! eve drives its staleness/heartbeat scenarios with real sleeps (16s, a real worker thread
//! kill). This port uses [`RecoveryLeaseTiming`] with millisecond thresholds instead, so the
//! same code paths (heartbeat keeps a lease fresh past its staleness window, an abandoned lease
//! with a dead pid or no journal recovers) run in milliseconds; see
//! `adam-sandbox/src/recovery_lease.rs` and
//! `adam-runtime/src/development_lazy_prewarm.rs::ensure_development_sandboxes_prepared_with_timing`.
//! "recovers after a worker terminates while its parent pid stays alive" is ported as "recovers
//! an abandoned lease with the parent pid still alive": adam has no worker-thread primitive to
//! spawn and kill, so the port abandons a lease by simply not heartbeating or releasing it (the
//! same pid, still alive) and lets the staleness window recover it, exercising the same
//! heartbeat-not-pid invariant eve's regression comment calls out.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_definitions::BoxFuture;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::development_lazy_prewarm::{
    DevelopmentSandboxesPrewarmFn, SandboxPreparedArtifactEntry, SandboxPreparedArtifactRequest,
    ensure_development_sandboxes_prepared_with_timing, write_sandbox_prepared_artifacts_manifest,
};
use adam_sandbox::recovery_lease::RecoveryLeaseTiming;
use adam_sandbox::template_prewarm_lock::{PrewarmLockClock, TokioPrewarmLockClock};
use serde_json::Value as JsonValue;

fn clock() -> Arc<dyn PrewarmLockClock + Send + Sync> {
    Arc::new(TokioPrewarmLockClock)
}

fn fast_timing() -> RecoveryLeaseTiming {
    RecoveryLeaseTiming {
        heartbeat_interval: Duration::from_millis(10),
        incomplete_lock_stale: Duration::from_millis(40),
        active_journal_stale: Duration::from_millis(40),
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    app_root: PathBuf,
    compile_directory_path: PathBuf,
}

impl Fixture {
    async fn new() -> Arc<Self> {
        let dir = tempfile::Builder::new()
            .prefix("adam-lazy-preparation-")
            .tempdir()
            .unwrap();
        let app_root = dir.path().to_path_buf();
        let compile_directory_path = app_root.join(".adam").join("compile");
        tokio::fs::create_dir_all(&compile_directory_path)
            .await
            .unwrap();
        Arc::new(Self {
            _dir: dir,
            app_root,
            compile_directory_path,
        })
    }

    fn source(&self) -> RuntimeCompiledArtifactsSource {
        RuntimeCompiledArtifactsSource::disk(self.app_root.to_str().unwrap())
    }

    fn request(&self) -> SandboxPreparedArtifactRequest {
        SandboxPreparedArtifactRequest {
            compiled_artifacts_source: self.source(),
            node_id: "__root__".into(),
            provider_name: "test".into(),
        }
    }

    async fn publish(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        write_sandbox_prepared_artifacts_manifest(
            &self.compile_directory_path,
            vec![SandboxPreparedArtifactEntry {
                artifact: JsonValue::Null,
                node_id: "__root__".into(),
                provider_name: "test".into(),
            }],
        )
        .await
    }
}

/// Builds a fake `prewarmAppSandboxes` that counts calls and publishes `fixture`'s manifest
/// through `on_call`, mirroring eve's `vi.mocked(prewarmAppSandboxes).mockImplementation(...)`.
fn counting_prewarm<F, Fut>(calls: Arc<AtomicUsize>, on_call: F) -> DevelopmentSandboxesPrewarmFn
where
    F: Fn(RuntimeCompiledArtifactsSource) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), adam_runtime::BoxError>> + Send + 'static,
{
    Arc::new(move |source| {
        calls.fetch_add(1, Ordering::SeqCst);
        let fut = on_call(source);
        Box::pin(fut) as BoxFuture<'static, Result<(), adam_runtime::BoxError>>
    })
}

#[tokio::test]
async fn deduplicates_concurrent_first_access_and_reuses_published_artifacts() {
    let fixture = Fixture::new().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let prewarm = {
        let fixture = fixture.clone();
        counting_prewarm(calls.clone(), move |_source| {
            let fixture = fixture.clone();
            async move {
                TokioPrewarmLockClock.sleep(Duration::from_millis(15)).await;
                fixture.publish().await
            }
        })
    };

    let (first, second) = tokio::join!(
        ensure_development_sandboxes_prepared_with_timing(
            fixture.request(),
            &prewarm,
            fast_timing(),
            clock()
        ),
        ensure_development_sandboxes_prepared_with_timing(
            fixture.request(),
            &prewarm,
            fast_timing(),
            clock()
        ),
    );
    first.unwrap();
    second.unwrap();
    ensure_development_sandboxes_prepared_with_timing(
        fixture.request(),
        &prewarm,
        fast_timing(),
        clock(),
    )
    .await
    .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn keeps_a_live_preparation_lease_beyond_the_stale_owner_interval() {
    let fixture = Fixture::new().await;
    let timing = fast_timing();
    let calls = Arc::new(AtomicUsize::new(0));
    let prewarm = {
        let fixture = fixture.clone();
        let stale_for = timing.active_journal_stale * 6;
        counting_prewarm(calls.clone(), move |_source| {
            let fixture = fixture.clone();
            async move {
                // Outlasts the staleness window several times over; only a live heartbeat can
                // keep a concurrent second caller from also winning the lease.
                TokioPrewarmLockClock.sleep(stale_for).await;
                fixture.publish().await
            }
        })
    };

    let (first, second) = tokio::join!(
        ensure_development_sandboxes_prepared_with_timing(
            fixture.request(),
            &prewarm,
            timing,
            clock()
        ),
        ensure_development_sandboxes_prepared_with_timing(
            fixture.request(),
            &prewarm,
            timing,
            clock()
        ),
    );
    first.unwrap();
    second.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recovers_an_abandoned_lease_with_the_parent_pid_still_alive() {
    let fixture = Fixture::new().await;
    let timing = fast_timing();

    // Simulates a crashed worker sharing this process's pid: acquire a lease and abandon it
    // (no heartbeat, no release), matching eve's regression comment that heartbeat expiry, not
    // pid liveness, must drive recovery here.
    let lock_path = fixture
        .compile_directory_path
        .join("sandbox-preparation.lock");
    let abandoned = adam_sandbox::recovery_lease::acquire_recovery_lease(
        &lock_path,
        "crashed-worker",
        &timing,
        &TokioPrewarmLockClock,
    )
    .await
    .unwrap()
    .expect("first lease acquisition succeeds");
    // Dropped without heartbeating or releasing: the lease directory stays on disk, abandoned.
    drop(abandoned);
    TokioPrewarmLockClock
        .sleep(timing.active_journal_stale * 2)
        .await;

    let calls = Arc::new(AtomicUsize::new(0));
    let prewarm = {
        let fixture = fixture.clone();
        counting_prewarm(calls.clone(), move |_source| {
            let fixture = fixture.clone();
            async move { fixture.publish().await }
        })
    };
    let (first, second) = tokio::join!(
        ensure_development_sandboxes_prepared_with_timing(
            fixture.request(),
            &prewarm,
            timing,
            clock()
        ),
        ensure_development_sandboxes_prepared_with_timing(
            fixture.request(),
            &prewarm,
            timing,
            clock()
        ),
    );
    first.unwrap();
    second.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recovers_an_abandoned_lock_with_no_owner_journal() {
    let fixture = Fixture::new().await;
    let timing = fast_timing();
    let lease_path = fixture
        .compile_directory_path
        .join("sandbox-preparation.lock")
        .join("lease");
    tokio::fs::create_dir_all(&lease_path).await.unwrap();
    let old = filetime::FileTime::from_system_time(
        TokioPrewarmLockClock.now() - timing.incomplete_lock_stale * 2,
    );
    filetime::set_file_mtime(&lease_path, old).unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let prewarm = {
        let fixture = fixture.clone();
        counting_prewarm(calls.clone(), move |_source| {
            let fixture = fixture.clone();
            async move { fixture.publish().await }
        })
    };
    ensure_development_sandboxes_prepared_with_timing(fixture.request(), &prewarm, timing, clock())
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn releases_the_lock_after_failure_and_retries_on_next_access() {
    let fixture = Fixture::new().await;
    let timing = fast_timing();
    let calls = Arc::new(AtomicUsize::new(0));
    let prewarm = {
        let fixture = fixture.clone();
        let attempt = calls.clone();
        counting_prewarm(calls.clone(), move |_source| {
            let fixture = fixture.clone();
            let attempt = attempt.clone();
            async move {
                if attempt.load(Ordering::SeqCst) == 1 {
                    return Err("setup failed".into());
                }
                fixture.publish().await
            }
        })
    };

    let error = ensure_development_sandboxes_prepared_with_timing(
        fixture.request(),
        &prewarm,
        timing,
        clock(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "setup failed");

    ensure_development_sandboxes_prepared_with_timing(fixture.request(), &prewarm, timing, clock())
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn does_not_coalesce_different_generations_sharing_the_same_authored_app() {
    let one = Fixture::new().await;
    let two = Fixture::new().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let prewarm = {
        let one = one.clone();
        let two = two.clone();
        counting_prewarm(calls.clone(), move |source| {
            let one = one.clone();
            let two = two.clone();
            async move {
                if source.app_root() == Some(one.app_root.to_str().unwrap()) {
                    one.publish().await
                } else {
                    two.publish().await
                }
            }
        })
    };

    let (first, second) = tokio::join!(
        ensure_development_sandboxes_prepared_with_timing(
            one.request(),
            &prewarm,
            fast_timing(),
            clock()
        ),
        ensure_development_sandboxes_prepared_with_timing(
            two.request(),
            &prewarm,
            fast_timing(),
            clock()
        ),
    );
    first.unwrap();
    second.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
