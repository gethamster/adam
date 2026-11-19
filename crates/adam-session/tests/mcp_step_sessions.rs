//! Eve #4794/#4797: real context scopes own actual stateful MCP HTTP sessions.
use std::collections::BTreeSet;
use std::sync::Arc;

use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::keys::SESSION_ID_KEY;
use adam_context::provider::{ContextScopeResult, with_context_scope};
use adam_context::{ContextContainer, share};
use adam_definitions::Export;
use adam_definitions::connection::{ConnectionDefinition, McpClientConnectionDefinition};
use adam_harness::types::HarnessSession;
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::{
    CompiledRuntimeAgentBundle, get_compiled_runtime_agent_bundle,
};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, with_bundled_compiled_artifacts};
use adam_session::connection_provider::{
    ConnectionProvider, connection_registry_for_session, forget_connection_registry,
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::{Duration, timeout};

#[derive(Default)]
struct State {
    next: u64,
    live: BTreeSet<String>,
    deletes: Vec<String>,
    gets: Vec<String>,
}
struct Server {
    url: String,
    state: Arc<Mutex<State>>,
    changed: watch::Sender<u64>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Server {
    async fn new(stall_delete: bool) -> Self {
        Self::with_get_failure(stall_delete, false).await
    }
    async fn with_get_failure(stall_delete: bool, drop_first_get: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let state = Arc::new(Mutex::new(State::default()));
        let (changed, _) = watch::channel(0);
        let task = tokio::spawn({
            let state = state.clone();
            let changed = changed.clone();
            async move {
                let mut children = tokio::task::JoinSet::new();
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    children.spawn(serve(
                        socket,
                        state.clone(),
                        changed.clone(),
                        stall_delete,
                        drop_first_get,
                    ));
                }
            }
        });
        Self {
            url,
            state,
            changed,
            task,
        }
    }
}
async fn serve(
    mut socket: TcpStream,
    state: Arc<Mutex<State>>,
    changed: watch::Sender<u64>,
    stall: bool,
    drop_first_get: bool,
) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        assert!(head.len() < 16 * 1024);
        head.push(socket.read_u8().await.unwrap());
    }
    let head = std::str::from_utf8(&head).unwrap();
    let method = head.split(' ').next().unwrap();
    let header = |name: &str| {
        head.split("\r\n")
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    };
    let length: usize = header("content-length").unwrap_or("0").parse().unwrap();
    assert!(length <= 65536);
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let session = header("mcp-session-id").map(str::to_owned);
    let (status, result, assigned) = {
        let mut state = state.lock();
        if body["method"] == "initialize" {
            state.next += 1;
            let id = format!("step-session-{}", state.next);
            state.live.insert(id.clone());
            (
                200,
                json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"stateful","version":"1"}}),
                Some(id),
            )
        } else if !session.as_ref().is_some_and(|id| state.live.contains(id)) {
            (400, Value::Null, None)
        } else if method == "DELETE" {
            state.deletes.push(session.clone().unwrap());
            if !stall {
                state.live.remove(session.as_ref().unwrap());
            }
            (200, Value::Null, None)
        } else if body["method"] == "notifications/initialized" {
            (202, Value::Null, None)
        } else if body["method"] == "tools/list" {
            (
                200,
                json!({"tools":[{"name":"ping","inputSchema":{"type":"object"}}]}),
                None,
            )
        } else if method == "GET" {
            state.gets.push(session.clone().unwrap());
            (
                if drop_first_get && state.gets.len() == 1 {
                    0
                } else {
                    200
                },
                Value::Null,
                None,
            )
        } else {
            (400, Value::Null, None)
        }
    };
    changed.send_modify(|revision| *revision += 1);
    if status == 0 {
        drop(socket);
    } else if method == "DELETE" && stall {
        let _ = socket.read_u8().await;
    } else if method == "GET" && status == 200 {
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n: ready\n\n\r\n").await.unwrap();
        let _ = socket.read_u8().await;
    } else {
        let bytes =
            serde_json::to_vec(&json!({"jsonrpc":"2.0","id":body["id"],"result":result})).unwrap();
        let extra = assigned
            .map(|id| format!("Mcp-Session-Id: {id}\r\n"))
            .unwrap_or_default();
        let head = format!(
            "HTTP/1.1 {status} fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n",
            bytes.len()
        );
        socket.write_all(head.as_bytes()).await.unwrap();
        socket.write_all(&bytes).await.unwrap();
    }
}

async fn bundle(url: &str) -> Arc<CompiledRuntimeAgentBundle> {
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            let route = format!("/{name}");
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(&route, |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let connection_url = url.to_owned();
    input.modules.push(ProgrammaticAgentModule::default_export(
        "connections/stateful.ts",
        move || {
            Ok(Export::Connection(Arc::new(ConnectionDefinition::Mcp(
                McpClientConnectionDefinition {
                    url: connection_url.clone(),
                    protocol_version_discovery: None,
                    forward_principal: None,
                    description: "Stateful lifecycle fixture".into(),
                    auth: None,
                    instance_key: None,
                    approval: None,
                    headers: None,
                    tool_call: None,
                    tools: None,
                },
            ))))
        },
    ));
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    with_bundled_compiled_artifacts(
        BundledCompiledArtifacts {
            manifest: Arc::new(compiled.manifest),
            metadata: None,
            module_map: Arc::new(compiled.module_map),
        },
        Some(url),
        async {
            get_compiled_runtime_agent_bundle(&RuntimeCompiledArtifactsSource::bundled(), None)
                .await
                .unwrap()
        },
    )
    .await
}
async fn step(
    bundle: &Arc<CompiledRuntimeAgentBundle>,
    session: &str,
    fail: bool,
) -> Result<(), adam_definitions::BoxError> {
    step_with_recovery_wait(bundle, session, fail, None).await
}
async fn step_with_recovery_wait(
    bundle: &Arc<CompiledRuntimeAgentBundle>,
    session: &str,
    fail: bool,
    recovery: Option<(watch::Receiver<u64>, Arc<Mutex<State>>)>,
) -> Result<(), adam_definitions::BoxError> {
    let registry = connection_registry_for_session(bundle, session);
    let mut ctx = ContextContainer::new();
    ctx.set(&BUNDLE_KEY, bundle.clone());
    ctx.set(&SESSION_ID_KEY, session.to_owned());
    with_context_scope(
        share(ctx),
        HarnessSession {
            session_id: session.into(),
            ..Default::default()
        },
        &[&ConnectionProvider],
        move |session| {
            Box::pin(async move {
                let client = registry.get_client("stateful").await?;
                assert_eq!(client.get_tool_metadata().await?.len(), 1);
                if let Some((mut changes, state)) = recovery {
                    while state.lock().gets.len() < 2 {
                        changes.changed().await?;
                    }
                }
                if fail {
                    return Err("step body failed".into());
                }
                Ok(ContextScopeResult {
                    result: (),
                    session,
                })
            })
        },
    )
    .await
    .map(|_| ())
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Real HTTP integration outside durable workflow bodies"
)]
async fn scope_recovers_a_dropped_initial_get_before_terminating_its_session() {
    let server = Server::with_get_failure(false, true).await;
    let bundle = bundle(&server.url).await;
    let session = format!("mcp-recovery-{}", server.url);
    timeout(
        Duration::from_secs(3),
        step_with_recovery_wait(
            &bundle,
            &session,
            false,
            Some((server.changed.subscribe(), server.state.clone())),
        ),
    )
    .await
    .expect("initial common GET recovery")
    .unwrap();
    let state = server.state.lock();
    assert_eq!(state.gets.len(), 2);
    assert_eq!(state.gets[0], state.gets[1]);
    assert_eq!(state.deletes, vec![state.gets[0].clone()]);
    assert!(state.live.is_empty());
    drop(state);
    forget_connection_registry(&session);
}

#[tokio::test]
async fn successful_and_failed_scopes_delete_distinct_sessions_and_preserve_definitions() {
    let server = Server::new(false).await;
    let bundle = bundle(&server.url).await;
    let session = format!("mcp-step-{}", server.url);
    let registry = connection_registry_for_session(&bundle, &session);
    for fail in [false, true, false] {
        let outcome = step(&bundle, &session, fail).await;
        assert_eq!(outcome.is_err(), fail);
        assert_eq!(registry.get_connection_names(), vec!["stateful"]);
        assert!(server.state.lock().live.is_empty());
    }
    let state = server.state.lock();
    assert_eq!(state.deletes.len(), 3);
    assert_eq!(state.deletes.iter().collect::<BTreeSet<_>>().len(), 3);
    drop(state);
    forget_connection_registry(&session);
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Real HTTP integration outside durable workflow bodies"
)]
async fn scope_completion_is_bounded_when_the_stateful_server_stalls_termination() {
    let server = Server::new(true).await;
    let bundle = bundle(&server.url).await;
    let session = format!("mcp-step-{}", server.url);
    let mut changes = server.changed.subscribe();
    let pending = tokio::spawn({
        let session = session.clone();
        async move { step(&bundle, &session, false).await }
    });
    timeout(Duration::from_secs(2), async {
        while server.state.lock().deletes.is_empty() {
            changes.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    tokio::time::pause();
    assert!(!pending.is_finished());
    tokio::time::advance(Duration::from_secs(5)).await;
    timeout(Duration::from_secs(1), pending)
        .await
        .expect("bounded scope disposal")
        .unwrap()
        .unwrap();
    tokio::time::resume();
    assert_eq!(server.state.lock().deletes.len(), 1);
    forget_connection_registry(&session);
}
