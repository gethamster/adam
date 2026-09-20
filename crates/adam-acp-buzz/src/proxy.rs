//! The Buzz ACP proxy lifecycle: spawns/dials an adam ACP backend, intercepts its JSON-RPC
//! traffic with Buzz, and publishes completed turns (`eve-buzz-acp-adapter/src/proxy.ts`).
//!
//! See the crate docs for why a local target spawns the `adam` CLI as a real subprocess (exactly
//! like eve spawns `eve acp`) while a deployed target instead drives
//! [`adam_acp::run_acp_on_streams`] in-process over an in-memory duplex pipe — both are unified
//! behind [`AcpBackend`] so [`run_proxy_with_backend`], the actual interception logic, is
//! transport-agnostic and independently testable.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use serde_json::{Value as JsonValue, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::Mutex as AsyncMutex;

use adam_acp::line_limit::LineLimitedRead;

use crate::BoxError;
use crate::buzz_context::{add_reply_sink_instruction, parse_buzz_route};
use crate::environment::{adam_child_environment, assert_safe_buzz_author_gate};
use crate::model::{fixed_model_result, is_fixed_model_request};
use crate::publication_state::{PublicationState, reserve_publication};
use crate::publisher::{PublicationOutcome, publish_buzz_reply};
use crate::types::{BuzzRoute, JsonRpcMessage};

/// Buzz's own line-length ceiling for this adapter (eve's `MAX_LINE_BYTES`); larger than
/// `adam-acp`'s own 10 MiB default because Buzz's prompt framing can carry a batch of events.
const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Options for [`run_proxy`], matching eve's `ProxyOptions`.
pub struct ProxyOptions {
    /// The `adam` CLI executable spawned for a **local** target (`--adam-bin`/`ADAM_BIN`).
    pub adam_bin: String,
    pub buzz_cli: String,
    /// The local target's application directory (used both as the spawned `adam acp`'s `cwd` and
    /// as the `session/new` `cwd` override eve's own proxy applies for a local target).
    pub cwd: PathBuf,
    pub environment: HashMap<String, String>,
    pub input: Box<dyn AsyncRead + Unpin + Send>,
    pub output: Box<dyn AsyncWrite + Unpin + Send>,
    pub model_id: Option<String>,
    pub publication_state_directory: PathBuf,
    pub publish_timeout: Duration,
    /// `Some(url)` for a deployed target; `None` runs the local target at `cwd`.
    pub target: Option<String>,
}

/// Runs the proxy to completion: resolves the backend for `options.target`/`options.cwd`, then
/// hands off to [`run_proxy_with_backend`].
pub async fn run_proxy(options: ProxyOptions) -> Result<(), BoxError> {
    assert_safe_buzz_author_gate(&options.environment).map_err(BoxError::from)?;
    let backend = resolve_backend(&options).await?;
    run_proxy_with_backend(options, backend).await
}

/// One adam ACP backend's transport, unifying a spawned local subprocess and an in-process
/// [`adam_acp::run_acp_on_streams`] connection to a deployed target.
pub struct AcpBackend {
    pub writer: Box<dyn AsyncWrite + Unpin + Send>,
    pub reader: Box<dyn AsyncRead + Unpin + Send>,
    pub wait: BoxFuture<'static, AcpExit>,
    pub kill: Box<dyn FnOnce() + Send>,
}

/// How an [`AcpBackend`] ended: a shell-style exit code (`0` for success) plus, for a backend
/// that has no real process exit code (the in-process remote path), an optional detail message.
#[derive(Clone, Debug)]
pub struct AcpExit {
    pub code: i32,
    pub message: Option<String>,
}

async fn resolve_backend(options: &ProxyOptions) -> Result<AcpBackend, BoxError> {
    match &options.target {
        Some(url) => Ok(spawn_remote_backend(url.clone())),
        None => {
            spawn_local_backend(
                &options.adam_bin,
                &options.cwd,
                &adam_child_environment(&options.environment),
            )
            .await
        }
    }
}

/// Spawns `adam_bin acp` with `cwd` as its working directory, matching eve's
/// `spawn(node, [eveBin, "acp"], { cwd, env })` for a local target.
async fn spawn_local_backend(
    adam_bin: &str,
    cwd: &Path,
    environment: &HashMap<String, String>,
) -> Result<AcpBackend, BoxError> {
    let child = tokio::process::Command::new(adam_bin)
        .arg("acp")
        .current_dir(cwd)
        .env_clear()
        .envs(environment)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|error| format!("could not spawn `{adam_bin} acp` in {cwd:?}: {error}"))?;
    Ok(local_backend_from_child(child))
}

/// Wraps an already-spawned child process as an [`AcpBackend`] — the local backend's real
/// construction path, and the seam transcript tests use to stand in for a real `adam acp`
/// subprocess with a lightweight scripted one, matching eve's `/** @internal Test seam. */
/// spawnProcess`.
pub fn local_backend_from_child(mut child: tokio::process::Child) -> AcpBackend {
    let stdin = child
        .stdin
        .take()
        .expect("adam-acp-buzz always pipes stdin");
    let stdout = child
        .stdout
        .take()
        .expect("adam-acp-buzz always pipes stdout");
    let (kill_tx, mut kill_rx) = tokio::sync::oneshot::channel::<()>();
    let wait: BoxFuture<'static, AcpExit> = Box::pin(async move {
        tokio::select! {
            status = child.wait() => exit_from_status(status),
            _ = &mut kill_rx => {
                let _ = child.start_kill();
                exit_from_status(child.wait().await)
            }
        }
    });
    AcpBackend {
        writer: Box::new(stdin),
        reader: Box::new(stdout),
        wait,
        kill: Box::new(move || {
            let _ = kill_tx.send(());
        }),
    }
}

fn exit_from_status(status: std::io::Result<std::process::ExitStatus>) -> AcpExit {
    match status {
        Ok(status) => AcpExit {
            code: status.code().unwrap_or(1),
            message: None,
        },
        Err(error) => AcpExit {
            code: 1,
            message: Some(error.to_string()),
        },
    }
}

/// Dials `server_url` in-process via [`adam_acp::run_acp_on_streams`] over an in-memory duplex
/// pipe, for a deployed target. eve could not do this (it always spawns a subprocess of its own
/// CLI, local or remote alike): this is what "reusing `adam-acp`'s `run_acp_on_streams`" buys.
fn spawn_remote_backend(server_url: String) -> AcpBackend {
    let (proxy_side, acp_side) = tokio::io::duplex(1 << 20);
    let (acp_read, acp_write) = tokio::io::split(acp_side);
    let (proxy_read, proxy_write) = tokio::io::split(proxy_side);

    let handle = tokio::spawn(async move {
        let options = adam_acp::RunAcpServerOptions::new(env!("CARGO_PKG_VERSION"), server_url);
        let streams = adam_acp::AcpServerStreams {
            input: Box::new(acp_read),
            output: Box::new(acp_write),
        };
        adam_acp::run_acp_on_streams(options, streams).await
    });
    let abort_handle = handle.abort_handle();
    let wait: BoxFuture<'static, AcpExit> = Box::pin(async move {
        match handle.await {
            Ok(Ok(())) => AcpExit {
                code: 0,
                message: None,
            },
            Ok(Err(error)) => AcpExit {
                code: 1,
                message: Some(error.to_string()),
            },
            Err(join_error) => AcpExit {
                code: 1,
                message: Some(join_error.to_string()),
            },
        }
    });
    AcpBackend {
        writer: Box::new(proxy_write),
        reader: Box::new(proxy_read),
        wait,
        kill: Box::new(move || abort_handle.abort()),
    }
}

#[derive(Default)]
struct ActiveTurn {
    cancelled: bool,
    route: Option<BuzzRoute>,
    session_id: Option<String>,
    text: String,
}

#[derive(Default)]
struct SharedState {
    /// Pending request id -> method, for correlating a response (`session/new`'s fixed-model
    /// merge reads this).
    requests: AsyncMutex<HashMap<String, String>>,
    /// Pending `session/prompt` turns awaiting completion and publication.
    turns: AsyncMutex<HashMap<String, ActiveTurn>>,
}

/// Runs the interception loop against an already-resolved `backend`, matching eve's `runProxy`
/// body (the part after the author-gate check and the child-process spawn).
pub async fn run_proxy_with_backend(
    options: ProxyOptions,
    backend: AcpBackend,
) -> Result<(), BoxError> {
    let AcpBackend {
        writer: to_backend,
        reader: from_backend,
        wait,
        kill,
    } = backend;
    let exit: Shared<BoxFuture<'static, AcpExit>> = wait.shared();

    let state = Arc::new(SharedState::default());
    let output = Arc::new(AsyncMutex::new(options.output));
    // eve only overrides `cwd` for a local target (`options.target === undefined`); a deployed
    // target keeps whatever `cwd` Buzz itself sent.
    let cwd_override = if options.target.is_none() {
        Some(options.cwd.clone())
    } else {
        None
    };

    let mut input_task = tokio::spawn(run_input_task(
        options.input,
        to_backend,
        output.clone(),
        state.clone(),
        options.model_id.clone(),
        cwd_override,
    ));
    let output_task = tokio::spawn(run_output_task(
        from_backend,
        output,
        state,
        options.model_id,
        options.buzz_cli,
        options.environment,
        options.publication_state_directory,
        options.publish_timeout,
    ));

    // Race input-vs-backend-exit only: whichever finishes first tells us whether Buzz hung up
    // first (normal disconnect) or the backend ended while Buzz was still talking (abort input
    // reading so it doesn't block forever on an open stream, matching eve's `inputController`).
    tokio::select! {
        biased;
        _ = &mut input_task => {}
        _ = exit.clone() => {
            input_task.abort();
            let _ = input_task.await;
        }
    }

    let exit_result = exit.await;
    let output_result = output_task.await;
    kill();

    check_exit(&exit_result)?;
    match output_result {
        Ok(result) => result,
        Err(join_error) => Err(format!("adam-acp-buzz output task panicked: {join_error}").into()),
    }
}

fn check_exit(exit: &AcpExit) -> Result<(), BoxError> {
    if exit.code != 0 {
        let detail = exit
            .message
            .as_deref()
            .map(|message| format!(": {message}"))
            .unwrap_or_default();
        return Err(format!("adam acp exited with status {}{detail}", exit.code).into());
    }
    Ok(())
}

async fn run_input_task(
    input: Box<dyn AsyncRead + Unpin + Send>,
    mut to_backend: Box<dyn AsyncWrite + Unpin + Send>,
    output: Arc<AsyncMutex<Box<dyn AsyncWrite + Unpin + Send>>>,
    state: Arc<SharedState>,
    model_id: Option<String>,
    cwd_override: Option<PathBuf>,
) -> Result<(), BoxError> {
    let mut reader = BufReader::new(LineLimitedRead::with_limit(input, MAX_LINE_BYTES));
    loop {
        let Some(mut message) = next_json_rpc_line(&mut reader).await? else {
            break;
        };

        if let (Some(id), Some(method)) = (message.id.clone(), message.method.clone()) {
            if let Some(model_id) = &model_id
                && is_fixed_model_request(&method, message.params.as_ref(), model_id)
            {
                let response = JsonRpcMessage {
                    jsonrpc: Some("2.0".to_string()),
                    id: Some(id),
                    method: None,
                    params: None,
                    result: Some(fixed_model_result(model_id)),
                    error: None,
                };
                send_message(&mut *output.lock().await, &response).await?;
                continue;
            }
            state
                .requests
                .lock()
                .await
                .insert(JsonRpcMessage::id_key(&id), method);
        }

        if message.method.as_deref() == Some("session/new")
            && let Some(cwd) = &cwd_override
        {
            let mut params = message.params.clone().unwrap_or_default();
            params.insert("cwd".to_string(), json!(cwd.to_string_lossy()));
            message.params = Some(params);
        }

        if message.method.as_deref() == Some("session/prompt")
            && let Some(id) = message.id.clone()
        {
            let route = parse_buzz_route(message.param("prompt"));
            let session_id = message
                .param("sessionId")
                .and_then(JsonValue::as_str)
                .map(str::to_string);
            state.turns.lock().await.insert(
                JsonRpcMessage::id_key(&id),
                ActiveTurn {
                    cancelled: false,
                    route,
                    session_id,
                    text: String::new(),
                },
            );
            message = add_reply_sink_instruction(&message);
        }
        if message.method.as_deref() == Some("session/cancel")
            && let Some(session_id) = message.param("sessionId").and_then(JsonValue::as_str)
        {
            let mut turns = state.turns.lock().await;
            for turn in turns.values_mut() {
                if turn.session_id.as_deref() == Some(session_id) {
                    turn.cancelled = true;
                }
            }
        }

        send_message(&mut to_backend, &message).await?;
    }
    let _ = to_backend.shutdown().await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_output_task(
    from_backend: Box<dyn AsyncRead + Unpin + Send>,
    output: Arc<AsyncMutex<Box<dyn AsyncWrite + Unpin + Send>>>,
    state: Arc<SharedState>,
    model_id: Option<String>,
    buzz_cli: String,
    environment: HashMap<String, String>,
    publication_state_directory: PathBuf,
    publish_timeout: Duration,
) -> Result<(), BoxError> {
    let mut reader = BufReader::new(LineLimitedRead::with_limit(from_backend, MAX_LINE_BYTES));
    loop {
        let Some(mut message) = next_json_rpc_line(&mut reader).await? else {
            break;
        };

        if message.method.as_deref() == Some("session/update")
            && let Some(update) = message.param("update").cloned()
            && is_agent_text_update(&update)
            && let Some(session_id) = message.param("sessionId").and_then(JsonValue::as_str)
        {
            let session_id = session_id.to_string();
            let text_delta = update["content"]["text"].as_str().unwrap_or("");
            let mut turns = state.turns.lock().await;
            for turn in turns.values_mut() {
                if turn.session_id.as_deref() == Some(session_id.as_str()) {
                    turn.text.push_str(text_delta);
                }
            }
        }

        if message.id.is_none() || message.method.is_some() {
            send_message(&mut *output.lock().await, &message).await?;
            continue;
        }

        let id = message.id.clone().unwrap();
        let request_key = JsonRpcMessage::id_key(&id);
        let request_method = state.requests.lock().await.remove(&request_key);
        if request_method.as_deref() == Some("session/new")
            && message.error.is_none()
            && let Some(model_id) = &model_id
        {
            let mut result = message.result.clone().unwrap_or_default();
            for (key, value) in fixed_model_result(model_id) {
                result.insert(key, value);
            }
            message.result = Some(result);
        }

        let turn = state.turns.lock().await.remove(&request_key);
        let Some(turn) = turn else {
            send_message(&mut *output.lock().await, &message).await?;
            continue;
        };
        let completed = message.error.is_none()
            && message
                .result
                .as_ref()
                .and_then(|result| result.get("stopReason"))
                .and_then(JsonValue::as_str)
                == Some("end_turn");
        let text = turn.text.trim().to_string();
        if !completed || turn.cancelled || text.is_empty() {
            send_message(&mut *output.lock().await, &message).await?;
            continue;
        }

        match publish_turn(
            &turn,
            &text,
            &buzz_cli,
            &environment,
            &publication_state_directory,
            publish_timeout,
        )
        .await
        {
            Ok(PublishTurnOutcome::AlreadyPublished { channel_id }) => {
                tracing::warn!(channel_id, "reply already published");
                send_message(&mut *output.lock().await, &message).await?;
            }
            Ok(PublishTurnOutcome::Published {
                channel_id,
                event_id,
            }) => {
                tracing::info!(
                    channel_id,
                    event_id,
                    characters = text.len(),
                    "published Buzz reply"
                );
                send_message(&mut *output.lock().await, &message).await?;
            }
            Err(detail) => {
                tracing::warn!(detail, "reply publication failed");
                let error_message = JsonRpcMessage {
                    jsonrpc: Some("2.0".to_string()),
                    id: Some(id),
                    method: None,
                    params: None,
                    result: None,
                    error: Some(json!({
                        "code": -32603,
                        "message": format!("Buzz reply publication failed: {detail}"),
                    })),
                };
                send_message(&mut *output.lock().await, &error_message).await?;
            }
        }
    }
    Ok(())
}

enum PublishTurnOutcome {
    AlreadyPublished {
        channel_id: String,
    },
    Published {
        channel_id: String,
        event_id: String,
    },
}

async fn publish_turn(
    turn: &ActiveTurn,
    text: &str,
    buzz_cli: &str,
    environment: &HashMap<String, String>,
    directory: &Path,
    timeout: Duration,
) -> Result<PublishTurnOutcome, String> {
    let route = turn
        .route
        .clone()
        .ok_or_else(|| "Buzz prompt did not contain a valid [Context] route".to_string())?;
    let key = crate::publication_state::publication_key(&route);
    let state = reserve_publication(directory, &key, timeout.saturating_mul(2))
        .await
        .map_err(|error| error.to_string())?;
    let reservation = match state {
        PublicationState::Published => {
            return Ok(PublishTurnOutcome::AlreadyPublished {
                channel_id: route.channel_id,
            });
        }
        PublicationState::Unknown => {
            return Err(
                "A previous Buzz publication has unknown delivery status; refusing an automatic retry"
                    .to_string(),
            );
        }
        PublicationState::Reserved(reservation) => reservation,
    };

    match publish_buzz_reply(buzz_cli, environment, &route, text, timeout).await {
        PublicationOutcome::NotDelivered { reason } => {
            let _ = reservation.release().await;
            Err(reason)
        }
        PublicationOutcome::Unknown { reason } => {
            let _ = reservation.mark_unknown().await;
            Err(reason)
        }
        PublicationOutcome::Delivered { event_id } => {
            reservation
                .commit()
                .await
                .map_err(|error| error.to_string())?;
            Ok(PublishTurnOutcome::Published {
                channel_id: route.channel_id,
                event_id,
            })
        }
    }
}

fn is_agent_text_update(update: &JsonValue) -> bool {
    update.get("sessionUpdate").and_then(JsonValue::as_str) == Some("agent_message_chunk")
        && update
            .get("content")
            .and_then(|content| content.get("type"))
            .and_then(JsonValue::as_str)
            == Some("text")
        && update
            .get("content")
            .and_then(|content| content.get("text"))
            .and_then(JsonValue::as_str)
            .is_some()
}

async fn next_json_rpc_line<R: AsyncRead + Unpin>(
    reader: &mut BufReader<LineLimitedRead<R>>,
) -> Result<Option<JsonRpcMessage>, BoxError> {
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line).await?;
    if bytes_read == 0 {
        return Ok(None);
    }
    let trimmed = line.trim_end_matches(['\n', '\r']);
    let value: JsonValue = serde_json::from_str(trimmed)
        .map_err(|_| "ACP transport received invalid JSON".to_string())?;
    if !value.is_object() {
        return Err("ACP transport received a non-object JSON message".into());
    }
    Ok(Some(serde_json::from_value(value)?))
}

async fn send_message<W: AsyncWrite + Unpin>(
    output: &mut W,
    message: &JsonRpcMessage,
) -> Result<(), BoxError> {
    let mut line = serde_json::to_string(message)?;
    line.push('\n');
    output.write_all(line.as_bytes()).await?;
    output.flush().await?;
    Ok(())
}
