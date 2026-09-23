//! `adam invoke [prompt]` (`cli/invoke/command.ts` + `cli/invoke/invoke.ts` + `cli/invoke/result.ts`):
//! runs one turn against a local or remote agent without a terminal UI, printing a resumable
//! JSON result.
//!
//! Ported 1:1 for the parts of eve's contract that make sense on adam's self-host model:
//! - [`InvokeResult`] mirrors eve's discriminated-union result (`running`, `input-required`,
//!   `authorization-required`, `ready`, `failed`, `authentication-required`), each carrying an
//!   opaque [`InvokeResume`] cursor (durable session id + stream index + target) that `--resume`
//!   reads back from stdin.
//! - `--json-schema` prints the same schema shape (`invokeResultJsonSchema`), generated from
//!   [`InvokeResult`]'s `schemars` derive instead of a hand-written zod schema.
//! - [`resolve_invoke_operation`] is eve's `resolveInvokeOperation`: a prompt with no previous
//!   result sends fresh; a previous `input-required` result requires an answer; a previous
//!   `running`/`authorization-required`/`authentication-required` result only *follows* (no new
//!   prompt); a previous `ready` result requires a follow-up prompt; a previous `failed` result
//!   cannot be resumed at all.
//!
//! Deliberately not ported: eve's `--scope`/Vercel-deployment-resolution authentication-failure
//! classification (`createInvokeClient`'s `resolveVerifiedRemoteDevelopmentClient`,
//! `authenticationFailure`'s Vercel Trusted-Sources/Deployment-Protection branches). adam has no
//! Vercel deploy target (`adam-setup`'s `DeployTargetKind` is docker/systemd/fly/ssh, not
//! vercel) — that whole code path has no adam equivalent, matching the project's established
//! self-host-instead-of-Vercel decision elsewhere (deploy/link). The one non-Vercel branch of
//! eve's `authenticationFailure` — the agent's own `{ ok: false, code: "unauthorized" }` 401 — is
//! ported: it yields `authentication-required`, keeping the resume cursor when the session was
//! already accepted. Every other client error surfaces as an ordinary command failure.

use std::io::Read as _;
use std::path::PathBuf;
use std::time::Duration;

use adam_client::client::Client;
use adam_client::client_error::ClientError;
use adam_client::session::{ClientSession, SessionError};
use adam_client::session_utils::summarize_turn_events;
use adam_client::types::{
    ClientOptions, HeadersValue, RespondTurnOptions, SendTurnOptions, StreamOptions,
};
use adam_protocol::input::{InputOption, InputRequest, InputResponse};
use adam_protocol::message::{StreamEvent, StreamEventBody};
use adam_protocol::user_content::UserContent;
use futures::StreamExt;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::dev::worker::{Worker, ephemeral_port};
use crate::project::{cargo_build_package, package_name, resolve_project};
use crate::url_target::resolve_development_url_target;

// -------------------------------------------------------------------------------------------
// Result contract (`cli/invoke/result.ts`)
// -------------------------------------------------------------------------------------------

/// Durable session coordinates emitted by `adam invoke`. Credentials are deliberately excluded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionCursor {
    pub session_id: String,
    pub stream_index: i64,
}

/// Which kind of target a resumed invocation reconnects to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum InvokeTarget {
    Local,
    Remote { server_url: String },
}

/// What `--resume` reads back on stdin and every non-terminal result carries forward.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InvokeResume {
    pub session: SessionCursor,
    pub target: InvokeTarget,
}

/// Projection of [`InputRequest`] stable across the invocation-facing contract (no
/// [`adam_protocol::action_types::ToolCallActionRequest`], no per-option `style`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InvocationInputOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InvocationInputRequest {
    pub request_id: String,
    pub kind: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_freeform: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<InvocationInputOption>>,
}

fn project_invocation_input_request(request: &InputRequest) -> InvocationInputRequest {
    InvocationInputRequest {
        request_id: request.request_id.clone(),
        kind: request.kind.as_str().to_string(),
        prompt: request.prompt.clone(),
        allow_freeform: request.allow_freeform,
        options: request.options.as_ref().map(|options| {
            options
                .iter()
                .map(|option: &InputOption| InvocationInputOption {
                    id: option.id.clone(),
                    label: option.label.clone(),
                    description: option.description.clone(),
                })
                .collect()
        }),
    }
}

/// A connection authorization challenge left unresolved at a turn boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationChallenge {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationInterrupt {
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization: Option<AuthorizationChallenge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum TurnOutcome {
    Completed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    Failed {
        message: String,
    },
}

/// Result emitted by one non-interactive agent invocation (`InvokeResult`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum InvokeResult {
    Running {
        resume: InvokeResume,
    },
    InputRequired {
        requests: Vec<InvocationInputRequest>,
        resume: InvokeResume,
    },
    AuthorizationRequired {
        authorizations: Vec<AuthorizationInterrupt>,
        resume: InvokeResume,
    },
    Ready {
        outcome: TurnOutcome,
        resume: InvokeResume,
    },
    Failed {
        message: String,
    },
    AuthenticationRequired {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resume: Option<InvokeResume>,
    },
}

impl InvokeResult {
    fn resume(&self) -> Option<&InvokeResume> {
        match self {
            InvokeResult::Running { resume }
            | InvokeResult::InputRequired { resume, .. }
            | InvokeResult::AuthorizationRequired { resume, .. }
            | InvokeResult::Ready { resume, .. } => Some(resume),
            InvokeResult::AuthenticationRequired { resume, .. } => resume.as_ref(),
            InvokeResult::Failed { .. } => None,
        }
    }

    fn exit_code(&self) -> i32 {
        match self {
            InvokeResult::Failed { .. } | InvokeResult::AuthenticationRequired { .. } => 1,
            InvokeResult::Ready {
                outcome: TurnOutcome::Failed { .. },
                ..
            } => 1,
            InvokeResult::InputRequired { .. } | InvokeResult::AuthorizationRequired { .. } => 3,
            _ => 0,
        }
    }
}

/// Parses a complete, resumable result from a previous `adam invoke` command read from stdin
/// (`readJsonFromStdin` + `parseInvokeResumeInput`): unparseable text is invalid JSON; valid JSON
/// that is not a result carrying a resume cursor is not a resumable result.
pub fn parse_invoke_resume_input(text: &str) -> anyhow::Result<InvokeResult> {
    if text.trim().is_empty() {
        anyhow::bail!("--resume expected a resumable adam invoke result on stdin.");
    }
    let value: serde_json::Value = serde_json::from_str(text)
        .map_err(|_| anyhow::anyhow!("--resume received invalid JSON on stdin."))?;
    parse_invoke_resume_value(value)
}

/// eve's `parseInvokeResumeInput` over an already-parsed JSON value.
pub fn parse_invoke_resume_value(value: serde_json::Value) -> anyhow::Result<InvokeResult> {
    match serde_json::from_value::<InvokeResult>(value) {
        Ok(result) if result.resume().is_some() => Ok(result),
        _ => anyhow::bail!("Resume JSON is not a valid resumable adam invoke result."),
    }
}

/// JSON Schema for [`InvokeResult`] (`invokeResultJsonSchema`).
pub fn invoke_result_json_schema() -> serde_json::Value {
    let mut schema = serde_json::to_value(schemars::schema_for!(InvokeResult))
        .expect("InvokeResult schema serializes");
    if let Some(object) = schema.as_object_mut() {
        object.insert(
            "$id".to_string(),
            serde_json::Value::String("https://adam.dev/schemas/invoke-result.json".to_string()),
        );
        object.insert(
            "title".to_string(),
            serde_json::Value::String("adam invoke result".to_string()),
        );
    }
    schema
}

// -------------------------------------------------------------------------------------------
// Operation resolution (`resolveInvokeOperation`)
// -------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub enum InvokeOperation {
    Send {
        prompt: String,
        resume: Option<InvokeResume>,
    },
    Follow {
        resume: InvokeResume,
    },
}

/// Converts a prompt and optional previous result into one valid invoke operation
/// (`resolveInvokeOperation`).
pub fn resolve_invoke_operation(
    prompt: Option<String>,
    previous: Option<InvokeResult>,
) -> anyhow::Result<InvokeOperation> {
    let prompt = prompt
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let Some(previous) = previous else {
        let Some(prompt) = prompt else {
            anyhow::bail!("adam invoke requires a prompt unless --resume is provided.");
        };
        return Ok(InvokeOperation::Send {
            prompt,
            resume: None,
        });
    };

    if let InvokeResult::InputRequired { .. } = &previous {
        let Some(prompt) = prompt else {
            anyhow::bail!("This invocation is waiting for an input response.");
        };
        let resume = previous
            .resume()
            .cloned()
            .expect("input-required has resume");
        return Ok(InvokeOperation::Send {
            prompt,
            resume: Some(resume),
        });
    }

    if matches!(
        previous,
        InvokeResult::Running { .. }
            | InvokeResult::AuthorizationRequired { .. }
            | InvokeResult::AuthenticationRequired { .. }
    ) {
        if prompt.is_some() {
            let message = if matches!(previous, InvokeResult::Running { .. }) {
                "A running invocation cannot accept a follow-up prompt."
            } else {
                "Complete the requested authorization, then resume without a prompt."
            };
            anyhow::bail!("{message}");
        }
        let resume = previous.resume().cloned().ok_or_else(|| {
            anyhow::anyhow!("Resume JSON is not a valid resumable adam invoke result.")
        })?;
        return Ok(InvokeOperation::Follow { resume });
    }

    let InvokeResult::Ready { .. } = &previous else {
        let status = match &previous {
            InvokeResult::Failed { .. } => "failed",
            _ => unreachable!("every other status handled above"),
        };
        anyhow::bail!("A terminal {status} invocation cannot be resumed.");
    };
    let Some(prompt) = prompt else {
        anyhow::bail!("A ready invocation requires a follow-up prompt.");
    };
    let resume = previous.resume().cloned().expect("ready has resume");
    Ok(InvokeOperation::Send {
        prompt,
        resume: Some(resume),
    })
}

// -------------------------------------------------------------------------------------------
// Running an invocation (`runInvoke`/`observeInvocation`)
// -------------------------------------------------------------------------------------------

fn invoke_target_of(kind_local: bool, server_url: &str) -> InvokeTarget {
    if kind_local {
        InvokeTarget::Local
    } else {
        InvokeTarget::Remote {
            server_url: server_url.to_string(),
        }
    }
}

fn create_resume(is_local: bool, host: &str, session: &ClientSession) -> InvokeResume {
    let state = session.state();
    InvokeResume {
        session: SessionCursor {
            session_id: state.session_id,
            stream_index: state.stream_index,
        },
        target: invoke_target_of(is_local, host),
    }
}

type InvokeEventStream = std::pin::Pin<
    Box<
        dyn futures::Stream<Item = Result<StreamEvent, adam_client::open_stream::OpenStreamError>>
            + Send,
    >,
>;

/// eve's `collectTurnEvents`: one segment of the stream through its current-turn boundary.
async fn collect_events(
    mut stream: InvokeEventStream,
) -> Result<Vec<StreamEvent>, adam_client::open_stream::OpenStreamError> {
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        let event = event?;
        let boundary = event.is_current_turn_boundary_event();
        events.push(event);
        if boundary {
            break;
        }
    }
    Ok(events)
}

/// eve's `isEveAuthorizationError`: a 401 whose body is eve's `{ ok: false, code:
/// "unauthorized" }` route rejection.
fn is_eve_authorization_error(error: &ClientError) -> bool {
    if error.status != 401 {
        return false;
    }
    serde_json::from_str::<serde_json::Value>(&error.body).is_ok_and(|payload| {
        payload.get("ok") == Some(&serde_json::Value::Bool(false))
            && payload.get("code").and_then(serde_json::Value::as_str) == Some("unauthorized")
    })
}

/// eve's `authenticationFailure` for the one branch adam's self-hosted targets can hit: the
/// agent's own channel authorization rejecting the credentials. (The Vercel Deployment
/// Protection / Trusted Sources branches have no adam equivalent; see the module doc.)
fn authentication_failure(
    error: Option<&ClientError>,
    resume: Option<InvokeResume>,
) -> Option<InvokeResult> {
    if !is_eve_authorization_error(error?) {
        return None;
    }
    Some(InvokeResult::AuthenticationRequired {
        code: None,
        message: "The deployment rejected the available credentials. Confirm its adam channel \
            authorization and that your account can access the owning project."
            .to_string(),
        resume,
    })
}

fn session_client_error(error: &SessionError) -> Option<&ClientError> {
    match error {
        SessionError::Client(error) => Some(error),
        _ => None,
    }
}

fn stream_client_error(error: &adam_client::open_stream::OpenStreamError) -> Option<&ClientError> {
    match error {
        adam_client::open_stream::OpenStreamError::Client(error) => Some(error),
        _ => None,
    }
}

/// eve's `observeSafely`: an authorization rejection after the session was accepted keeps the
/// session's resume cursor so the caller can retry with credentials.
async fn observe_safely(
    is_local: bool,
    host: &str,
    session: &ClientSession,
    stream: Result<InvokeEventStream, adam_client::open_stream::OpenStreamError>,
) -> anyhow::Result<InvokeResult> {
    let events = match stream {
        Ok(stream) => collect_events(stream).await,
        Err(error) => Err(error),
    };
    match events {
        Ok(events) => observe_invocation(is_local, host, session, &events),
        Err(error) => authentication_failure(
            stream_client_error(&error),
            Some(create_resume(is_local, host, session)),
        )
        .ok_or_else(|| anyhow::anyhow!("{error}")),
    }
}

fn observe_invocation(
    is_local: bool,
    host: &str,
    session: &ClientSession,
    events: &[StreamEvent],
) -> anyhow::Result<InvokeResult> {
    let summary = summarize_turn_events(events);
    let Some(boundary) = &summary.boundary else {
        return Ok(InvokeResult::Running {
            resume: create_resume(is_local, host, session),
        });
    };
    if let StreamEventBody::SessionFailed(data) = boundary {
        return Ok(InvokeResult::Failed {
            message: data.message.clone(),
        });
    }

    let resume = create_resume(is_local, host, session);
    if let Some(StreamEventBody::TurnFailed(data)) = &summary.failure {
        return Ok(InvokeResult::Ready {
            outcome: TurnOutcome::Failed {
                message: data.message.clone(),
            },
            resume,
        });
    }
    if !summary.input_requests.is_empty() {
        return Ok(InvokeResult::InputRequired {
            requests: summary
                .input_requests
                .iter()
                .map(project_invocation_input_request)
                .collect(),
            resume,
        });
    }
    if !summary.pending_authorizations.is_empty() {
        if is_local
            && summary
                .pending_authorizations
                .iter()
                .any(|authorization| authorization.webhook_url.is_some())
        {
            return Ok(InvokeResult::Failed {
                message: "Local adam invoke cannot pause for connection authorization because \
                    its temporary server must remain available for the callback. Run adam dev, \
                    then invoke its URL with --url."
                    .to_string(),
            });
        }
        return Ok(InvokeResult::AuthorizationRequired {
            authorizations: summary
                .pending_authorizations
                .iter()
                .map(|authorization| AuthorizationInterrupt {
                    name: authorization.name.clone(),
                    description: authorization.description.clone(),
                    authorization: authorization.authorization.as_ref().map(|challenge| {
                        AuthorizationChallenge {
                            url: challenge.url.clone(),
                            user_code: challenge.user_code.clone(),
                            expires_at: challenge.expires_at.clone(),
                            instructions: challenge.instructions.clone(),
                            display_name: challenge.display_name.clone(),
                        }
                    }),
                    webhook_url: authorization.webhook_url.clone(),
                })
                .collect(),
            resume,
        });
    }

    Ok(InvokeResult::Ready {
        outcome: TurnOutcome::Completed {
            message: summary.message.clone(),
        },
        resume,
    })
}

/// Runs one non-interactive adam invocation (`runInvoke`).
async fn run_invoke(
    is_local: bool,
    host: &str,
    headers: Vec<(String, String)>,
    operation: InvokeOperation,
) -> anyhow::Result<InvokeResult> {
    let mut client_options = ClientOptions::new(host.to_string());
    if !headers.is_empty() {
        client_options.headers = Some(HeadersValue::Static(headers));
    }
    let client = Client::new(client_options);

    match operation {
        InvokeOperation::Follow { resume } => {
            let session = client
                .sessions
                .attach(
                    resume.session.session_id.clone(),
                    Some(resume.session.stream_index),
                )
                .map_err(|error| anyhow::anyhow!("{error}"))?;
            let stream = session.stream(StreamOptions::default());
            observe_safely(is_local, host, &session, stream).await
        }
        InvokeOperation::Send { prompt, resume } => {
            let sent = match resume {
                None => client
                    .sessions
                    .create(UserContent::text(prompt), SendTurnOptions::default())
                    .await
                    .map(|created| (created.session, created.response)),
                Some(resume) => {
                    let session = client
                        .sessions
                        .attach(
                            resume.session.session_id.clone(),
                            Some(resume.session.stream_index),
                        )
                        .map_err(|error| anyhow::anyhow!("{error}"))?;
                    session
                        .send(UserContent::text(prompt), SendTurnOptions::default())
                        .await
                        .map(|response| (session, response))
                }
            };
            let (session, response) = match sent {
                Ok(sent) => sent,
                Err(error) => {
                    return authentication_failure(session_client_error(&error), None)
                        .ok_or_else(|| anyhow::anyhow!("{error}"));
                }
            };
            observe_safely(is_local, host, &session, Ok(response.events())).await
        }
    }
}

/// Answers a pending input request through [`ClientSession::respond`] (used when the previous
/// result was `input-required`: eve routes that case through `session.respond`, not `send`,
/// when the invoke command was passed option ids rather than freeform text). adam's CLI only
/// exposes freeform-text answers on the command line (matching eve's `prompt` positional), so
/// this is reserved for callers that resolve a specific option id programmatically; unused by
/// [`run`] today but part of the ported contract other adam crates may drive directly.
#[allow(dead_code)]
async fn respond_invoke(
    is_local: bool,
    host: &str,
    headers: Vec<(String, String)>,
    resume: InvokeResume,
    responses: Vec<InputResponse>,
) -> anyhow::Result<InvokeResult> {
    let mut client_options = ClientOptions::new(host.to_string());
    if !headers.is_empty() {
        client_options.headers = Some(HeadersValue::Static(headers));
    }
    let client = Client::new(client_options);
    let session = client
        .sessions
        .attach(
            resume.session.session_id.clone(),
            Some(resume.session.stream_index),
        )
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    let response = session
        .respond(responses, RespondTurnOptions::default())
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    observe_safely(is_local, host, &session, Ok(response.events())).await
}

// -------------------------------------------------------------------------------------------
// Command surface (`cli/invoke/command.ts`)
// -------------------------------------------------------------------------------------------

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Default)]
pub struct InvokeOptions {
    pub url: Option<String>,
    pub headers: Vec<(String, String)>,
    pub resume: bool,
    pub json_schema: bool,
}

fn read_stdin_to_string() -> anyhow::Result<String> {
    let mut text = String::new();
    std::io::stdin()
        .read_to_string(&mut text)
        .map_err(|error| anyhow::anyhow!("reading stdin: {error}"))?;
    Ok(text)
}

pub async fn run(
    root: &str,
    prompt: Option<String>,
    options: InvokeOptions,
) -> anyhow::Result<i32> {
    if options.json_schema {
        if prompt.is_some()
            || options.resume
            || options.url.is_some()
            || !options.headers.is_empty()
        {
            anyhow::bail!("--json-schema cannot be combined with invoke options or a prompt.");
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&invoke_result_json_schema())?
        );
        return Ok(0);
    }

    let previous = if options.resume {
        Some(parse_invoke_resume_input(&read_stdin_to_string()?)?)
    } else {
        None
    };
    let resumed_target = previous
        .as_ref()
        .and_then(InvokeResult::resume)
        .map(|r| &r.target);
    if let (Some(InvokeTarget::Local), Some(_)) = (resumed_target, &options.url) {
        anyhow::bail!("A local invocation cannot be resumed against --url.");
    }

    let effective_url = options.url.clone().or_else(|| match resumed_target {
        Some(InvokeTarget::Remote { server_url }) => Some(server_url.clone()),
        _ => None,
    });
    if effective_url.is_none() && !options.headers.is_empty() {
        anyhow::bail!("The --header option can only be used with --url or a bare URL.");
    }
    let remote_target = effective_url
        .as_deref()
        .map(|url| resolve_development_url_target(url, &options.headers))
        .transpose()
        .map_err(|error| anyhow::anyhow!(error))?;
    if let (Some(InvokeTarget::Remote { server_url }), Some(_), Some(target)) =
        (resumed_target, &options.url, &remote_target)
        && *server_url != target.server_url
    {
        anyhow::bail!(
            "Session target {server_url} does not match {}.",
            target.server_url
        );
    }

    let operation = resolve_invoke_operation(prompt, previous)?;

    let result = if let Some(target) = remote_target {
        run_invoke(false, &target.server_url, target.headers, operation).await?
    } else {
        let project = resolve_project(root)?;
        let app_root = PathBuf::from(&project.app_root);
        let package = package_name(&app_root)?;
        let executable = cargo_build_package(&app_root, &package, "adam-dev", true)?;
        let addr = format!("127.0.0.1:{}", ephemeral_port()?).parse()?;
        let mut worker = Worker::spawn(
            &executable,
            &app_root,
            0,
            addr,
            &["serve".to_string(), "--dev".to_string()],
            &[],
        )?;
        if !worker.wait_healthy(HEALTH_TIMEOUT).await {
            worker.drain(Duration::from_secs(2)).await;
            anyhow::bail!("local agent did not become healthy on {addr}");
        }
        let host = format!("http://{addr}");
        let result = run_invoke(true, &host, options.headers, operation).await;
        worker.drain(Duration::from_secs(5)).await;
        result?
    };

    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(result.exit_code())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resume() -> InvokeResume {
        InvokeResume {
            session: SessionCursor {
                session_id: "s1".into(),
                stream_index: 2,
            },
            target: InvokeTarget::Local,
        }
    }

    #[test]
    fn a_fresh_prompt_with_no_previous_result_sends() {
        let operation = resolve_invoke_operation(Some("hi".into()), None).unwrap();
        assert!(
            matches!(operation, InvokeOperation::Send { prompt, resume: None } if prompt == "hi")
        );
    }

    #[test]
    fn no_prompt_and_no_previous_result_is_rejected() {
        let error = resolve_invoke_operation(None, None).unwrap_err();
        assert!(error.to_string().contains("requires a prompt"));
    }

    #[test]
    fn input_required_needs_an_answer() {
        let previous = InvokeResult::InputRequired {
            requests: Vec::new(),
            resume: resume(),
        };
        let error = resolve_invoke_operation(None, Some(previous.clone())).unwrap_err();
        assert!(error.to_string().contains("waiting for an input response"));

        let operation = resolve_invoke_operation(Some("42".into()), Some(previous)).unwrap();
        assert!(
            matches!(operation, InvokeOperation::Send { prompt, resume: Some(_) } if prompt == "42")
        );
    }

    #[test]
    fn running_only_follows_and_rejects_a_prompt() {
        let previous = InvokeResult::Running { resume: resume() };
        let operation = resolve_invoke_operation(None, Some(previous.clone())).unwrap();
        assert!(matches!(operation, InvokeOperation::Follow { .. }));

        let error = resolve_invoke_operation(Some("hi".into()), Some(previous)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot accept a follow-up prompt")
        );
    }

    #[test]
    fn authorization_required_only_follows() {
        let previous = InvokeResult::AuthorizationRequired {
            authorizations: Vec::new(),
            resume: resume(),
        };
        let error =
            resolve_invoke_operation(Some("hi".into()), Some(previous.clone())).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Complete the requested authorization")
        );
        let operation = resolve_invoke_operation(None, Some(previous)).unwrap();
        assert!(matches!(operation, InvokeOperation::Follow { .. }));
    }

    #[test]
    fn ready_requires_a_follow_up_prompt() {
        let previous = InvokeResult::Ready {
            outcome: TurnOutcome::Completed { message: None },
            resume: resume(),
        };
        let error = resolve_invoke_operation(None, Some(previous.clone())).unwrap_err();
        assert!(error.to_string().contains("requires a follow-up prompt"));
        let operation = resolve_invoke_operation(Some("next".into()), Some(previous)).unwrap();
        assert!(matches!(
            operation,
            InvokeOperation::Send {
                resume: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn a_failed_result_cannot_be_resumed() {
        let previous = InvokeResult::Failed {
            message: "boom".into(),
        };
        let error = resolve_invoke_operation(None, Some(previous)).unwrap_err();
        assert!(error.to_string().contains("cannot be resumed"));
    }

    #[test]
    fn parse_invoke_resume_input_requires_a_resume_cursor() {
        let text = serde_json::to_string(&InvokeResult::Failed {
            message: "boom".into(),
        })
        .unwrap();
        let error = parse_invoke_resume_input(&text).unwrap_err();
        assert!(error.to_string().contains("not a valid resumable"));

        let text = serde_json::to_string(&InvokeResult::Running { resume: resume() }).unwrap();
        let parsed = parse_invoke_resume_input(&text).unwrap();
        assert_eq!(parsed.resume(), Some(&resume()));
    }

    #[test]
    fn parse_invoke_resume_input_rejects_blank_or_invalid_stdin() {
        assert!(parse_invoke_resume_input("").is_err());
        assert!(parse_invoke_resume_input("not json").is_err());
    }

    #[test]
    fn invoke_result_json_schema_has_an_id_and_title() {
        let schema = invoke_result_json_schema();
        assert_eq!(
            schema.get("$id").and_then(|v| v.as_str()),
            Some("https://adam.dev/schemas/invoke-result.json")
        );
        assert_eq!(
            schema.get("title").and_then(|v| v.as_str()),
            Some("adam invoke result")
        );
    }

    #[test]
    fn a_remote_target_serializes_its_server_url_in_camel_case() {
        let resume = InvokeResume {
            session: SessionCursor {
                session_id: "s1".into(),
                stream_index: 2,
            },
            target: InvokeTarget::Remote {
                server_url: "https://example.com/".into(),
            },
        };
        let json = serde_json::to_value(&resume).unwrap();
        assert_eq!(
            json["target"],
            serde_json::json!({ "kind": "remote", "serverUrl": "https://example.com/" })
        );
        let text = r#"{"status":"running","resume":{"session":{"sessionId":"s1","streamIndex":2},"target":{"kind":"remote","serverUrl":"https://example.com/"}}}"#;
        let parsed = parse_invoke_resume_input(text).unwrap();
        assert_eq!(parsed.resume(), Some(&resume));
    }

    #[test]
    fn invoke_result_round_trips_status_tags() {
        let ready = InvokeResult::Ready {
            outcome: TurnOutcome::Completed {
                message: Some("done".into()),
            },
            resume: resume(),
        };
        let json = serde_json::to_value(&ready).unwrap();
        assert_eq!(json["status"], "ready");
        assert_eq!(json["outcome"]["status"], "completed");
        let round_tripped: InvokeResult = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, ready);
    }
}

/// 1:1 ports of eve's `cli/invoke/invoke.test.ts`.
#[cfg(test)]
mod eve_invoke_tests;
