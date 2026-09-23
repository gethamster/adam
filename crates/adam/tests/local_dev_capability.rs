//! The local-dev capability a development server publishes (`runtime/local-dev-capability.ts`,
//! `services/dev-client/runtime-artifacts.ts`): a `serve --dev` worker under an `adam dev`
//! control plane resolves it and pauses the authored-source watcher over real HTTP; a production
//! server, or a development server without a control plane, never does.
//!
//! Everything here reads and writes the process environment, so it is one test in its own binary.

// The capability is published through the process environment; reading it back is the assertion.
#![allow(clippy::disallowed_methods)]

use std::sync::{Arc, Mutex};

use adam_runtime::{
    LOCAL_DEV_APP_ROOT_ENV, LOCAL_DEV_CONTROL_URL_ENV, LocalDevEnvironment,
    get_local_dev_capability,
};
use adam_self_modification::extension::local_dev_capability as self_modification_capability;
use axum::extract::{Query, State};
use axum::routing::post;

type Requests = Arc<Mutex<Vec<(String, String)>>>;

#[derive(serde::Deserialize)]
struct Lease {
    lease: String,
}

/// A stand-in for the `adam dev` control plane's runtime-artifacts routes.
async fn control_plane() -> (String, Requests) {
    let requests: Requests = Arc::default();
    let router = axum::Router::new()
        .route(
            adam_protocol::routes::EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
            post(
                |State(requests): State<Requests>, Query(lease): Query<Lease>| async move {
                    requests
                        .lock()
                        .unwrap()
                        .push(("suspend".into(), lease.lease));
                    axum::Json(serde_json::json!({ "suspended": true }))
                },
            ),
        )
        .route(
            adam_protocol::routes::EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
            post(
                |State(requests): State<Requests>, Query(lease): Query<Lease>| async move {
                    requests
                        .lock()
                        .unwrap()
                        .push(("resume".into(), lease.lease));
                    axum::Json(serde_json::json!({ "revision": "r2" }))
                },
            ),
        )
        .with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), requests)
}

fn clear_environment() {
    // SAFETY: this binary runs a single test; nothing else reads the environment concurrently.
    unsafe {
        std::env::remove_var(LOCAL_DEV_APP_ROOT_ENV);
        std::env::remove_var(LOCAL_DEV_CONTROL_URL_ENV);
    }
}

fn runtime_capability() -> Option<adam_runtime::LocalDevCapability> {
    get_local_dev_capability(&LocalDevEnvironment::from_process_env())
}

#[tokio::test]
async fn a_dev_server_under_adam_dev_publishes_the_capability_and_production_does_not() {
    let (control_url, requests) = control_plane().await;
    let app_root = tempfile::tempdir().unwrap();
    let app_root = app_root.path().to_str().unwrap().to_string();

    // Production: even with a control plane in the environment, nothing is published.
    clear_environment();
    assert!(!adam::self_modification::install_dev_capability(
        &app_root,
        false,
        Some(&control_url)
    ));
    assert!(runtime_capability().is_none());
    assert!(self_modification_capability().is_none());

    // `serve --dev` on its own has no watcher to pause.
    assert!(!adam::self_modification::install_dev_capability(
        &app_root, true, None
    ));
    assert!(runtime_capability().is_none());
    assert!(self_modification_capability().is_none());

    // A worker `adam dev` started: the capability resolves for every execution on the server.
    assert!(adam::self_modification::install_dev_capability(
        &app_root,
        true,
        Some(&format!("{control_url}/ignored/path"))
    ));
    assert_eq!(
        std::env::var(LOCAL_DEV_CONTROL_URL_ENV).unwrap(),
        control_url,
        "the control origin is published without its path"
    );
    let capability = runtime_capability().expect("the dev server's capability");
    assert_eq!(capability.app_root, app_root);
    assert!(!capability.interactive_client);

    // The default HTTP control pauses and resumes the watcher under one lease.
    let value = capability
        .with_suspended_source(async { Ok::<_, adam_runtime::BoxError>("edited") })
        .await
        .unwrap();
    assert_eq!(value, "edited");
    let recorded = std::mem::take(&mut *requests.lock().unwrap());
    assert_eq!(
        recorded
            .iter()
            .map(|(route, _)| route.as_str())
            .collect::<Vec<_>>(),
        ["suspend", "resume"]
    );
    assert_eq!(recorded[0].1, recorded[1].1);

    // The self-modification extension sees the same capability and the same control.
    let extension = self_modification_capability().expect("the extension's capability");
    assert_eq!(extension.app_root(), std::path::PathBuf::from(&app_root));
    assert!(!extension.interactive_client());
    let suspension = extension.suspend_source().await.unwrap();
    suspension.resume().await.unwrap();
    let recorded = std::mem::take(&mut *requests.lock().unwrap());
    assert_eq!(
        recorded
            .iter()
            .map(|(route, _)| route.as_str())
            .collect::<Vec<_>>(),
        ["suspend", "resume"]
    );

    // Back to production: the extension's view is cleared.
    clear_environment();
    assert!(!adam::self_modification::install_dev_capability(
        &app_root,
        false,
        Some(&control_url)
    ));
    assert!(runtime_capability().is_none());
    assert!(self_modification_capability().is_none());
}
