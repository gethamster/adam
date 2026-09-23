//! Live network-policy enforcement on the process backend: real commands (`curl`) run under the
//! host's sandbox (`sandbox-exec` on macOS, a network namespace on Linux) and the egress proxy.
//! Each case skips when the host lacks the tool it exercises.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxNetworkPolicy, SandboxRunOptions, SandboxSession,
};
use adam_sandbox_process::ProcessBackend;
use adam_sandbox_process::network::{HostTools, Platform};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A plain HTTP upstream on loopback that answers every request with `ok`.
async fn spawn_upstream() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let _ = stream.read(&mut buffer).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            });
        }
    });
    port
}

async fn open_session(
    backend: ProcessBackend,
    app_root: &Path,
    existing_metadata: Option<serde_json::Map<String, serde_json::Value>>,
) -> Box<dyn SandboxBackendHandle> {
    backend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: "net-session".into(),
            existing_metadata,
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: app_root.to_str().unwrap().to_string(),
            },
        })
        .await
        .unwrap()
}

async fn sh(session: &Arc<dyn SandboxSession>, command: &str) -> (i32, String) {
    let mut options = SandboxRunOptions::shell(command);
    options.timeout_ms = Some(20_000);
    let result = session.run(options).await.unwrap();
    (
        result.exit_code,
        format!("{}{}", result.stdout, result.stderr),
    )
}

fn curl_available() -> bool {
    Path::new("/usr/bin/curl").exists()
}

fn allow_only(host: &str) -> SandboxNetworkPolicy {
    SandboxNetworkPolicy::Allow {
        allow: BTreeMap::from([(host.to_string(), vec![])]),
    }
}

#[tokio::test]
async fn an_allow_list_blocks_disallowed_hosts_and_proxy_bypass() {
    if Platform::current() != Platform::MacOs
        || !HostTools::detect().sandbox_exec
        || !curl_available()
    {
        eprintln!("skipping: needs macOS sandbox-exec and curl");
        return;
    }
    let port = spawn_upstream().await;
    let app_root = tempfile::tempdir().unwrap();
    let handle = open_session(
        ProcessBackend::new().with_best_effort_network(false),
        app_root.path(),
        None,
    )
    .await;
    let session = handle.session();

    // Unrestricted to begin with: a direct connection works.
    let (code, out) = sh(
        &session,
        &format!("curl -sS --noproxy '*' http://127.0.0.1:{port}/"),
    )
    .await;
    assert_eq!((code, out.as_str()), (0, "ok"));

    session
        .set_network_policy(allow_only("127.0.0.1"))
        .await
        .unwrap();

    // The allowed host is reachable through the proxy.
    let (code, out) = sh(&session, &format!("curl -sS http://127.0.0.1:{port}/")).await;
    assert_eq!((code, out.as_str()), (0, "ok"), "allowed host");

    // A disallowed host is refused by the proxy, over HTTP and at CONNECT for HTTPS.
    let (code, out) = sh(
        &session,
        "curl -sS -o /dev/null -w '%{http_code}' http://example.com/",
    )
    .await;
    assert_eq!(
        (code, out.as_str()),
        (0, "403"),
        "disallowed host over HTTP"
    );
    let (code, _) = sh(&session, "curl -sS -m 10 https://example.com/").await;
    assert_ne!(code, 0, "disallowed host over HTTPS");

    // Ignoring the proxy gets nowhere: the OS sandbox only lets the command reach the proxy.
    let (code, _) = sh(
        &session,
        &format!("curl -sS -m 5 --noproxy '*' http://127.0.0.1:{port}/"),
    )
    .await;
    assert_ne!(code, 0, "a direct connection must be blocked");

    // So is borrowing the proxy without its credentials.
    let (code, out) = sh(
        &session,
        &format!(
            "curl -sS -o /dev/null -w '%{{http_code}}' --proxy \"$(echo \"$HTTP_PROXY\" | sed 's#//[^@]*@#//#')\" http://127.0.0.1:{port}/"
        ),
    )
    .await;
    assert_eq!(
        (code, out.as_str()),
        (0, "407"),
        "unauthenticated proxy use"
    );

    // The policy survives a reopen through the captured state.
    let state = handle.capture_state().await.unwrap();
    handle.shutdown().await.unwrap();
    let reopened = open_session(ProcessBackend::new(), app_root.path(), Some(state.metadata)).await;
    let session = reopened.session();
    let (code, out) = sh(
        &session,
        "curl -sS -o /dev/null -w '%{http_code}' http://example.com/",
    )
    .await;
    assert_eq!((code, out.as_str()), (0, "403"), "restored allow-list");
    let (code, out) = sh(&session, &format!("curl -sS http://127.0.0.1:{port}/")).await;
    assert_eq!((code, out.as_str()), (0, "ok"), "restored allowed host");

    // Widening back to allow-all removes the restriction.
    session
        .set_network_policy(SandboxNetworkPolicy::ALLOW_ALL)
        .await
        .unwrap();
    let (code, out) = sh(
        &session,
        &format!("curl -sS --noproxy '*' http://127.0.0.1:{port}/"),
    )
    .await;
    assert_eq!((code, out.as_str()), (0, "ok"));
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn deny_all_blocks_every_connection() {
    let tools = HostTools::detect();
    let enforced = match Platform::current() {
        Platform::MacOs => tools.sandbox_exec,
        Platform::Linux => tools.unshare_net,
        Platform::Other => false,
    };
    if !enforced || !curl_available() {
        eprintln!("skipping: needs sandbox-exec (macOS) or unprivileged unshare (Linux), and curl");
        return;
    }
    let port = spawn_upstream().await;
    let app_root = tempfile::tempdir().unwrap();
    let handle = open_session(
        ProcessBackend::new().with_best_effort_network(false),
        app_root.path(),
        None,
    )
    .await;
    let session = handle.session();
    session
        .set_network_policy(SandboxNetworkPolicy::DENY_ALL)
        .await
        .unwrap();

    let (code, _) = sh(&session, &format!("curl -sS -m 5 http://127.0.0.1:{port}/")).await;
    assert_ne!(code, 0, "loopback must be unreachable under deny-all");
    let (code, _) = sh(&session, "curl -sS -m 5 http://example.com/").await;
    assert_ne!(code, 0, "the internet must be unreachable under deny-all");
    // Ordinary commands still run.
    let (code, out) = sh(&session, "echo still-here").await;
    assert_eq!((code, out.trim()), (0, "still-here"));
    handle.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_unenforceable_allow_list_fails_closed() {
    // Linux (and other hosts) cannot enforce an allow-list; macOS without sandbox-exec cannot
    // either. Where it can, this case has nothing to show.
    let tools = HostTools::detect();
    if Platform::current() == Platform::MacOs && tools.sandbox_exec {
        eprintln!("skipping: this host enforces allow-lists");
        return;
    }
    let app_root = tempfile::tempdir().unwrap();
    let handle = open_session(
        ProcessBackend::new().with_best_effort_network(false),
        app_root.path(),
        None,
    )
    .await;
    let session = handle.session();
    let error = session
        .set_network_policy(allow_only("example.com"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("cannot enforce"), "{error}");
    let refused = session
        .run(SandboxRunOptions::shell("echo should-not-run"))
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("Refusing to run commands"),
        "{refused}"
    );
}
