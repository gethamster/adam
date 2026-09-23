//! Port of eve's `runtime/local-dev-capability.test.ts`.
//!
//! eve reads the dev transport secret from `process.env`; adam passes it explicitly (the
//! [`LocalDevEnvironment::secret`] for [`get_local_dev_capability`], the `secret` argument of
//! [`with_local_dev_request_scope`]), so "the dev host secret rotates" is an environment whose
//! secret differs from the one that signed the request. eve stubs `fetch` for the dev host's
//! suspend/resume endpoints; adam reaches them through the installed
//! [`DevRuntimeArtifactsControl`], so [`RecordingControl`] records the endpoint each call stands for
//! (`/eve/v1/dev/runtime-artifacts/{suspend,resume}`) with its lease. The default HTTP control is
//! exercised against a real listener in `crates/adam/tests/local_dev_capability.rs`. The control
//! is process-wide, so the `withSuspendedSource` cases run one at a time. No case is adapted.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_context::{
    ContextContainer, current_context, deserialize_context, scoped, serialize_context, share,
};
use adam_protocol::JsonValue;
use parking_lot::Mutex;
use serde_json::json;

use super::*;

const APP_ROOT: &str = "/workspace/agent";
const SERVER_URL: &str = "http://127.0.0.1:3000";
const SECRET: &str = "test-secret";

/// eve's `environment()` (with the transport secret eve keeps in `process.env`).
fn environment() -> LocalDevEnvironment {
    LocalDevEnvironment {
        app_root: Some(APP_ROOT.into()),
        control_url: Some(SERVER_URL.into()),
        secret: Some(SECRET.into()),
    }
}

/// eve's `withClient(address, callback, interactiveClient)`: the dev host stamps `address`
/// (`stampDevelopmentClientAddress`) and the request runs in its ingress scope.
async fn with_client<F: std::future::Future>(
    address: &str,
    interactive_client: bool,
    callback: F,
) -> F::Output {
    let mut headers: HashMap<String, String> =
        adam_protocol::dev_client_address::development_client_address_headers(
            Some(address),
            Some(SECRET),
        )
        .into_iter()
        .flatten()
        .map(|(name, value)| (name.to_string(), value))
        .collect();
    if interactive_client {
        headers.insert(LOCAL_DEV_INTERACTIVE_CLIENT_HEADER.to_string(), "1".into());
    }
    with_local_dev_request_scope(|name| headers.get(name).cloned(), Some(SECRET), callback).await
}

fn app_root_and_hint(capability: Option<LocalDevCapability>) -> Option<(String, bool)> {
    capability.map(|capability| (capability.app_root, capability.interactive_client))
}

fn available(interactive_client: bool) -> Option<(String, bool)> {
    Some((APP_ROOT.to_string(), interactive_client))
}

/// eve: "publishes the authored app root and control origin, and restores them".
#[test]
fn publishes_the_authored_app_root_and_control_origin_and_restores_them() {
    set_process_env(LOCAL_DEV_APP_ROOT_ENV, None);
    set_process_env(LOCAL_DEV_CONTROL_URL_ENV, None);

    let restore = install_local_dev_capability_environment(APP_ROOT, &format!("{SERVER_URL}/"));

    assert_eq!(
        std::env::var(LOCAL_DEV_APP_ROOT_ENV).ok().as_deref(),
        Some(APP_ROOT)
    );
    assert_eq!(
        std::env::var(LOCAL_DEV_CONTROL_URL_ENV).ok().as_deref(),
        Some(SERVER_URL)
    );

    restore();

    assert!(std::env::var(LOCAL_DEV_APP_ROOT_ENV).is_err());
    assert!(std::env::var(LOCAL_DEV_CONTROL_URL_ENV).is_err());
}

/// eve: "is absent without both host facilities".
#[test]
fn is_absent_without_both_host_facilities() {
    let with = |app_root: Option<&str>, control_url: Option<&str>| LocalDevEnvironment {
        app_root: app_root.map(str::to_string),
        control_url: control_url.map(str::to_string),
        secret: None,
    };
    assert!(get_local_dev_capability(&with(None, None)).is_none());
    assert!(get_local_dev_capability(&with(Some(APP_ROOT), None)).is_none());
    assert!(get_local_dev_capability(&with(None, Some(SERVER_URL))).is_none());
    assert!(get_local_dev_capability(&with(Some(""), Some(SERVER_URL))).is_none());
    assert!(get_local_dev_capability(&with(Some(APP_ROOT), Some(""))).is_none());
}

/// eve: "is available on a host with both facilities without a request scope".
#[test]
fn is_available_on_a_host_with_both_facilities_without_a_request_scope() {
    assert_eq!(
        app_root_and_hint(get_local_dev_capability(&environment())),
        available(false)
    );
}

/// eve: "does not make source access depend on the peer address or provenance".
#[tokio::test]
async fn does_not_make_source_access_depend_on_the_peer_address_or_provenance() {
    with_client("127.0.0.1", false, async {
        assert_eq!(
            app_root_and_hint(get_local_dev_capability(&environment())),
            available(false)
        );
    })
    .await;
    with_client("203.0.113.7", false, async {
        assert_eq!(
            app_root_and_hint(get_local_dev_capability(&environment())),
            available(false)
        );
    })
    .await;
    with_local_dev_request_scope(|_| None, Some(SECRET), async {
        assert_eq!(
            app_root_and_hint(get_local_dev_capability(&environment())),
            available(false)
        );
    })
    .await;
}

/// eve: "inherits a verified dev-TUI hint into nested authored execution contexts".
#[tokio::test]
async fn inherits_a_verified_dev_tui_hint_into_nested_authored_execution_contexts() {
    with_client("127.0.0.1", true, async {
        let nested = share(ContextContainer::new());
        scoped(nested, async {
            assert_eq!(
                app_root_and_hint(get_local_dev_capability(&environment())),
                available(true)
            );
        })
        .await;
    })
    .await;
}

/// eve: "keeps source access while a direct remote request clears the dev-TUI hint".
#[tokio::test]
async fn keeps_source_access_while_a_direct_remote_request_clears_the_dev_tui_hint() {
    with_client("127.0.0.1", true, async {
        assert_eq!(
            app_root_and_hint(get_local_dev_capability(&environment())),
            available(true)
        );
        with_client("203.0.113.7", false, async {
            assert_eq!(
                app_root_and_hint(get_local_dev_capability(&environment())),
                available(false)
            );
        })
        .await;
        assert_eq!(
            app_root_and_hint(get_local_dev_capability(&environment())),
            available(true)
        );
    })
    .await;
}

/// The active request context, round-tripped through durable serialization after `tamper`.
async fn restored_active_context(
    tamper: impl FnOnce(&mut adam_protocol::JsonObject),
) -> adam_context::SharedContext {
    let active = current_context().expect("an active request context");
    let mut serialized = serialize_context(&active.lock()).unwrap();
    tamper(&mut serialized);
    share(deserialize_context(serialized).await.unwrap())
}

/// eve: "preserves a verified dev-TUI hint through durable context serialization".
#[tokio::test]
async fn preserves_a_verified_dev_tui_hint_through_durable_context_serialization() {
    with_client("127.0.0.1", true, async {
        let restored = restored_active_context(|_| {}).await;
        scoped(restored, async {
            assert_eq!(
                app_root_and_hint(get_local_dev_capability(&environment())),
                available(true)
            );
        })
        .await;
    })
    .await;
}

/// eve: "invalidates a rotated or tampered dev-TUI hint without revoking source access".
#[tokio::test]
async fn invalidates_a_rotated_or_tampered_dev_tui_hint_without_revoking_source_access() {
    with_client("127.0.0.1", true, async {
        let restored = restored_active_context(|_| {}).await;
        let rotated = LocalDevEnvironment {
            secret: Some("replacement-secret".into()),
            ..environment()
        };
        scoped(restored, async {
            assert_eq!(
                app_root_and_hint(get_local_dev_capability(&rotated)),
                available(false)
            );
        })
        .await;

        let tampered = restored_active_context(|serialized| {
            serialized.insert(
                "eve.internal.localDevRequest".into(),
                json!({
                    "address": "127.0.0.1",
                    "interactiveClient": true,
                    "signature": "forged",
                }),
            );
        })
        .await;
        scoped(tampered, async {
            assert_eq!(
                app_root_and_hint(get_local_dev_capability(&environment())),
                available(false)
            );
        })
        .await;
    })
    .await;
}

/// eve: "reports whether a verified originating local client is interactive".
#[tokio::test]
async fn reports_whether_a_verified_originating_local_client_is_interactive() {
    with_client("::1", false, async {
        assert_eq!(
            get_local_dev_capability(&environment()).map(|c| c.interactive_client),
            Some(false)
        );
    })
    .await;
    with_client("::1", true, async {
        assert_eq!(
            get_local_dev_capability(&environment()).map(|c| c.interactive_client),
            Some(true)
        );
    })
    .await;
}

// --- withSuspendedSource ---

/// The installed control is process-wide; these cases take turns.
static CONTROL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// eve's stubbed `fetch`: records `(path, lease)` for every control request.
#[derive(Default)]
struct RecordingControl {
    requests: Mutex<Vec<(String, String)>>,
    suspend_fails: bool,
    /// Resume calls that fail before one reaches the host.
    failing_resumes: AtomicUsize,
}

impl RecordingControl {
    fn paths(&self) -> Vec<String> {
        self.requests
            .lock()
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }
}

impl DevRuntimeArtifactsControl for RecordingControl {
    fn suspend(&self, _server_url: &str, lease_id: &str) -> adam_definitions::BoxFuture<'_, bool> {
        self.requests.lock().push((
            "/eve/v1/dev/runtime-artifacts/suspend".into(),
            lease_id.into(),
        ));
        let ok = !self.suspend_fails;
        Box::pin(async move { ok })
    }

    fn resume(
        &self,
        _server_url: &str,
        lease_id: &str,
    ) -> adam_definitions::BoxFuture<'_, Option<String>> {
        self.requests.lock().push((
            "/eve/v1/dev/runtime-artifacts/resume".into(),
            lease_id.into(),
        ));
        let reached = self
            .failing_resumes
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_err();
        Box::pin(async move { reached.then(|| "r2".to_string()) })
    }
}

fn install(control: RecordingControl) -> Arc<RecordingControl> {
    let control = Arc::new(control);
    install_dev_runtime_artifacts_control(control.clone());
    control
}

/// eve: "suspends the watcher around host-side work and resumes it afterwards".
#[tokio::test]
async fn suspends_the_watcher_around_host_side_work_and_resumes_it_afterwards() {
    let _turn = CONTROL_LOCK.lock().await;
    let control = install(RecordingControl::default());
    let observed = control.clone();
    let result = with_client("127.0.0.1", false, async move {
        get_local_dev_capability(&environment())
            .expect("capability")
            .with_suspended_source(
                async move { Ok::<_, BoxError>((observed.paths(), "installed")) },
            )
            .await
    })
    .await
    .unwrap();

    assert_eq!(result.1, "installed");
    assert_eq!(result.0, ["/eve/v1/dev/runtime-artifacts/suspend"]);
    assert_eq!(
        control.paths(),
        [
            "/eve/v1/dev/runtime-artifacts/suspend",
            "/eve/v1/dev/runtime-artifacts/resume",
        ]
    );
}

/// eve: "resumes even when the task throws".
#[tokio::test]
async fn resumes_even_when_the_task_throws() {
    let _turn = CONTROL_LOCK.lock().await;
    let control = install(RecordingControl::default());
    let error = with_client("127.0.0.1", false, async {
        get_local_dev_capability(&environment())
            .expect("capability")
            .with_suspended_source(async { Err::<(), BoxError>("install failed".into()) })
            .await
    })
    .await
    .unwrap_err();

    assert!(error.to_string().contains("install failed"));
    assert_eq!(
        control.paths(),
        [
            "/eve/v1/dev/runtime-artifacts/suspend",
            "/eve/v1/dev/runtime-artifacts/resume",
        ]
    );
}

/// eve: "refuses to run the task when the watcher cannot be suspended".
#[tokio::test]
async fn refuses_to_run_the_task_when_the_watcher_cannot_be_suspended() {
    let _turn = CONTROL_LOCK.lock().await;
    install(RecordingControl {
        suspend_fails: true,
        ..Default::default()
    });
    let ran = Arc::new(AtomicBool::new(false));
    let task_ran = ran.clone();
    let error = with_client("127.0.0.1", false, async move {
        get_local_dev_capability(&environment())
            .expect("capability")
            .with_suspended_source(async move {
                task_ran.store(true, Ordering::SeqCst);
                Ok::<JsonValue, BoxError>(JsonValue::Null)
            })
            .await
    })
    .await
    .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("Could not pause the eve development server")
    );
    assert!(!ran.load(Ordering::SeqCst));
}

/// eve: "retries the same lease when the first resume request does not reach the host".
#[tokio::test]
async fn retries_the_same_lease_when_the_first_resume_request_does_not_reach_the_host() {
    let _turn = CONTROL_LOCK.lock().await;
    let control = install(RecordingControl {
        failing_resumes: AtomicUsize::new(1),
        ..Default::default()
    });
    with_client("127.0.0.1", false, async {
        get_local_dev_capability(&environment())
            .expect("capability")
            .with_suspended_source(async { Ok::<(), BoxError>(()) })
            .await
    })
    .await
    .unwrap();

    assert_eq!(
        control.paths(),
        [
            "/eve/v1/dev/runtime-artifacts/suspend",
            "/eve/v1/dev/runtime-artifacts/resume",
            "/eve/v1/dev/runtime-artifacts/resume",
        ]
    );
    let leases: std::collections::HashSet<String> = control
        .requests
        .lock()
        .iter()
        .map(|(_, lease)| lease.clone())
        .collect();
    assert_eq!(leases.len(), 1);
}
