//! Caller authorization precedes one ephemeral credential lease and one command.
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use adam_channel_github::auth::{
    GitHubInstallationScope, ScopedGitHubInstallationTokenInput,
    resolve_scoped_github_installation_token,
};
use adam_channel_github::credential_lock::with_sandbox_lease_lock;
use adam_definitions::{
    BoxError,
    connection::{
        ConnectionAuthorizationContext, CredentialOwner, ToolAuthOptions, ToolAuthProvider,
    },
    context::CancelToken,
    sandbox::{
        DomainRule, HeaderTransform, RuntimeSandboxSession, SandboxCredentialOverlay,
        SandboxNetworkHeaderMatch, SandboxNetworkMatch, SandboxNetworkMatcher, SandboxRunOptions,
    },
    tool::{ToolContext, ToolError, ToolOutcome},
};
use base64::Engine;
use parking_lot::Mutex;
use serde::Serialize;
use uuid::Uuid;

use crate::{
    config::{Config, GitHubAuthorizeRequest, GitHubConfig, GitHubCredentialScope},
    input::{GitHubShellInput, validate_input},
    preflight::{self, PreparedCommand},
};

use adam_channel_github::checkout::GITHUB_CREDENTIAL_OVERLAY_OWNER;
const MAX_OUTPUT_BYTES: usize = 100_000;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(300);
static QUEUES: LazyLock<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubShellOutput {
    pub exit_code: i32,
    pub stderr: String,
    pub stdout: String,
    pub truncated: bool,
}

struct Credential {
    token: String,
    scope: GitHubCredentialScope,
    provider: Option<ToolAuthProvider>,
    options: Option<ToolAuthOptions>,
}

async fn credential(
    config: &GitHubConfig,
    target: &crate::GitHubTarget,
    ctx: &dyn ToolContext,
) -> Result<Credential, ToolError> {
    match config {
        GitHubConfig::App(config) => {
            let owner = target.owner.clone().ok_or_else(|| {
                ToolError::InvalidInput(
                    "App GitHub commands require a declared owner or owner/name repository.".into(),
                )
            })?;
            let credential =
                resolve_scoped_github_installation_token(ScopedGitHubInstallationTokenInput {
                    api: Some(config.api.clone()),
                    app_id: Some(config.app_id.clone()),
                    private_key: Some(config.private_key.clone()),
                    owner,
                    scope: GitHubInstallationScope {
                        repository: target.name.clone(),
                        permissions: config.permissions.clone(),
                    },
                })
                .await
                .map_err(|_| {
                    ToolError::message("Could not resolve the scoped GitHub App credential.")
                })?;
            Ok(Credential {
                token: credential.token,
                scope: GitHubCredentialScope::App {
                    owner: credential.owner,
                    repository: credential.repository,
                },
                provider: None,
                options: None,
            })
        }
        GitHubConfig::User(config) => {
            if ctx.session().auth.current.is_none()
                || config.authorization.credential_owner() != CredentialOwner::User
            {
                return Err(ToolError::message(
                    "User-scoped GitHub commands require an authenticated caller and a user-owned authorization provider.",
                ));
            }
            if target.owner.is_some() && target.repository.is_none() {
                return Err(ToolError::InvalidInput("Set repository to owner/name or omit it; user credentials are not owner-scoped.".into()));
            }
            let options =
                crate::config::user_auth_options(config, &ctx.session().id, ctx.tool_name());
            let token = ctx
                .get_token(config.authorization.clone(), Some(options.clone()))
                .await?;
            Ok(Credential {
                token: token.token,
                scope: GitHubCredentialScope::User,
                provider: Some(config.authorization.clone()),
                options: Some(options),
            })
        }
    }
}

fn authorization(config: &GitHubConfig) -> &crate::config::GitHubAuthorize {
    match config {
        GitHubConfig::App(config) => &config.authorize,
        GitHubConfig::User(config) => &config.authorize,
    }
}
fn sanitize(text: &str, token: &str, basic: &str, placeholder: &str) -> (String, bool) {
    let mut text = text.to_string();
    let basic_placeholder = if placeholder.is_empty() {
        String::new()
    } else {
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD
                .encode(format!("x-access-token:{placeholder}"))
        )
    };
    for secret in [token, basic, placeholder, basic_placeholder.as_str()] {
        if !secret.is_empty() {
            text = text.replace(secret, "[redacted]");
        }
    }
    truncate(text, MAX_OUTPUT_BYTES)
}

fn truncate(text: String, budget: usize) -> (String, bool) {
    if text.len() <= budget {
        return (text, false);
    }
    const PREFIX: &str = "[output truncated]\n";
    if budget < PREFIX.len() {
        return (String::new(), true);
    }
    let keep = budget - PREFIX.len();
    let start = text
        .char_indices()
        .map(|(index, _)| index)
        .find(|index| *index >= text.len() - keep)
        .unwrap_or(text.len());
    (format!("{PREFIX}{}", &text[start..]), true)
}

pub async fn execute(
    input: GitHubShellInput,
    config: Arc<Config>,
    ctx: Arc<dyn ToolContext>,
) -> Result<ToolOutcome, ToolError> {
    let (argv, target) = validate_input(&input).map_err(ToolError::Other)?;
    crate::api_input::validate_api_command(&argv).map_err(ToolError::Other)?;
    let github = config
        .github
        .as_ref()
        .ok_or_else(|| ToolError::message("GitHub command access is not configured."))?;
    let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
    let prepared = preflight::prepare(
        sandbox.as_ref(),
        &config,
        input.working_directory.as_deref(),
        ctx.abort(),
    )
    .await
    .map_err(ToolError::Other)?;
    let credential = credential(github, &target, ctx.as_ref()).await?;
    if credential.token.is_empty() {
        return Err(ToolError::message(
            "GitHub authorization returned an empty credential.",
        ));
    }
    let basic = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD
            .encode(format!("x-access-token:{}", credential.token))
    );
    let allowed = authorization(github)(GitHubAuthorizeRequest {
        argv: argv.clone(),
        target: target.clone(),
        auth: ctx.session().auth.current.clone(),
        scope: credential.scope.clone(),
        token: credential.token.clone(),
    })
    .await
    .map_err(|error| {
        ToolError::message(sanitize(&error.to_string(), &credential.token, &basic, "").0)
    })?;
    if !allowed {
        return Err(ToolError::message(
            "The current caller is not authorized to run this GitHub command.",
        ));
    }
    let session_id = ctx.session().id.clone();
    let abort = ctx.abort().clone();
    let token = credential.token.clone();
    let provider = credential.provider.clone();
    let options = credential.options.clone();
    // A retained child owns async cleanup even when the harness drops its waiting tool future.
    // No user callback runs inside it: identity, token selection and authorization are fixed above.
    let context = adam_context::current_context();
    let task = tokio::spawn(async move {
        let run_sandbox = sandbox.clone();
        let work = async {
            run_authorized(run_sandbox, prepared, argv, credential, &session_id, &abort).await
        };
        match context {
            Some(context) => adam_context::scoped(context, work).await,
            None => work.await,
        }
    });
    let (result,rejected)=task.await.map_err(|_|ToolError::message("GitHub command execution ended unexpectedly; check remote effects before retrying."))?.map_err(|error|ToolError::message(sanitize(&error.to_string(),&token,&basic,"").0))?;
    if rejected && let Some(provider) = provider {
        let current = ctx
            .session()
            .auth
            .current
            .as_ref()
            .ok_or_else(|| ToolError::message("GitHub credential was rejected."))?;
        provider
            .evict(adam_definitions::connection::TokenRequest {
                connection: options
                    .and_then(|options| options.connection)
                    .unwrap_or_else(|| ConnectionAuthorizationContext {
                        url: "https://api.github.com".into(),
                    }),
                principal: adam_definitions::connection::ConnectionPrincipal::User {
                    id: current.principal_id.clone(),
                    issuer: current.issuer.clone(),
                    attributes: Some(current.attributes.clone()),
                },
            })
            .await;
        let sign_in = ctx.tool_name().strip_suffix("gh").map_or_else(
            || "Git sign_in tool".to_string(),
            |prefix| format!("{prefix}sign_in"),
        );
        return Err(ToolError::message(format!(
            "GitHub rejected the credential after the command started; some effects may already have happened. Use {sign_in} to sign in, check remote state, and decide whether to retry."
        )));
    }
    Ok(ToolOutcome::Value(
        serde_json::to_value(result).map_err(|error| ToolError::Other(Box::new(error)))?,
    ))
}

fn queue(session: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut queues = QUEUES.lock();
    queues.retain(|_, queue| queue.strong_count() > 0);
    if let Some(queue) = queues.get(session).and_then(Weak::upgrade) {
        return queue;
    }
    let queue = Arc::new(tokio::sync::Mutex::new(()));
    queues.insert(session.into(), Arc::downgrade(&queue));
    queue
}

fn rules(
    token: &str,
    placeholder: &str,
    basic_placeholder: &str,
) -> BTreeMap<String, Vec<DomainRule>> {
    let rule = |value: SandboxNetworkMatcher, actual: String| DomainRule {
        match_: Some(SandboxNetworkMatch {
            headers: Some(vec![SandboxNetworkHeaderMatch {
                key: Some(SandboxNetworkMatcher::Exact("authorization".into())),
                value: Some(value),
            }]),
        }),
        transform: Some(vec![HeaderTransform {
            headers: BTreeMap::from([("authorization".into(), actual)]),
        }]),
    };
    let api = vec![rule(
        SandboxNetworkMatcher::Regex(format!("^(?:token|Bearer) {}$", regex::escape(placeholder))),
        format!("Bearer {token}"),
    )];
    BTreeMap::from([
        ("api.github.com".into(), api.clone()),
        ("uploads.github.com".into(), api),
        (
            "github.com".into(),
            vec![rule(
                SandboxNetworkMatcher::Exact(basic_placeholder.into()),
                format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD
                        .encode(format!("x-access-token:{token}"))
                ),
            )],
        ),
    ])
}

pub(crate) fn git_environment(placeholder: &str, basic: &str) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([
        ("GH_TOKEN".into(), placeholder.into()),
        ("GH_PROMPT_DISABLED".into(), "1".into()),
        ("GIT_TERMINAL_PROMPT".into(), "0".into()),
        ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
        ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ("PATH".into(), "/usr/bin:/bin".into()),
    ]);
    let values = [
        (
            "http.https://github.com/.extraheader",
            format!("Authorization: {basic}"),
        ),
        (
            "url.https://github.com/.insteadOf",
            "git@github.com:".into(),
        ),
        (
            "url.https://github.com/.insteadOf",
            "ssh://git@github.com/".into(),
        ),
        ("core.hooksPath", "/dev/null".into()),
        ("core.fsmonitor", "false".into()),
        ("credential.helper", "".into()),
        ("credential.interactive", "false".into()),
        ("protocol.allow", "never".into()),
        ("protocol.https.allow", "always".into()),
    ];
    env.insert("GIT_CONFIG_COUNT".into(), values.len().to_string());
    for (index, (key, value)) in values.into_iter().enumerate() {
        env.insert(format!("GIT_CONFIG_KEY_{index}"), key.into());
        env.insert(format!("GIT_CONFIG_VALUE_{index}"), value);
    }
    env
}

// Native command deadlines run outside durable workflow bodies.
#[allow(clippy::disallowed_methods)]
async fn run_authorized(
    sandbox: Arc<dyn RuntimeSandboxSession>,
    prepared: PreparedCommand,
    argv: Vec<String>,
    credential: Credential,
    session: &str,
    abort: &CancelToken,
) -> Result<(GitHubShellOutput, bool), BoxError> {
    let _queue = tokio::select! {biased;_=abort.cancelled()=>return Err("GitHub command was cancelled before acquiring its credential lease.".into()),guard=tokio::time::timeout(Duration::from_secs(60),queue(session).lock_owned())=>guard.map_err(|_|"Another GitHub command is still using its credentials. Try again shortly.")?};
    let lease = Uuid::new_v4().to_string();
    let placeholder = format!("adam-github-{}", Uuid::new_v4());
    let basic_placeholder = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{placeholder}"))
    );
    let basic = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD
            .encode(format!("x-access-token:{}", credential.token))
    );
    let mut env = git_environment(&placeholder, &basic_placeholder);
    env.insert("GH_CONFIG_DIR".into(), format!("/tmp/adam-git-gh-{lease}"));
    let overlay = SandboxCredentialOverlay {
        owner: GITHUB_CREDENTIAL_OVERLAY_OWNER.into(),
        lease_id: lease.clone(),
        rules: rules(&credential.token, &placeholder, &basic_placeholder),
    };
    let result=with_sandbox_lease_lock(sandbox.as_ref(),&prepared.control_path,&lease,abort,||async {
        sandbox.install_credential_overlay(overlay).await?;
        let signal=CancelToken::any([abort.clone()]);
        let call=sandbox.run(SandboxRunOptions {cmd:prepared.gh_binary.clone(),args:argv[1..].to_vec(),cwd:Some(prepared.cwd.clone()),env:env.clone(),timeout_ms:Some(COMMAND_TIMEOUT.as_millis() as u64),abort:Some(signal.clone()),..Default::default()});
        match tokio::time::timeout(COMMAND_TIMEOUT,call).await {Ok(result)=>result,Err(_)=>{signal.cancel();Err("GitHub command timed out and may already have applied effects. Check the remote state before retrying.".into())}}
    },||async {sandbox.remove_credential_overlay(GITHUB_CREDENTIAL_OVERLAY_OWNER.into(),lease.clone()).await}).await;
    let _ = sandbox
        .remove_path(adam_definitions::sandbox::SandboxRemovePathOptions {
            path: format!("/tmp/adam-git-gh-{lease}"),
            force: true,
            recursive: true,
            ..Default::default()
        })
        .await;
    let result = result
        .map_err(|error| sanitize(&error.to_string(), &credential.token, &basic, &placeholder).0)?;
    let rejected = result.exit_code != 0
        && [
            "HTTP 401",
            "Bad credentials",
            "Authentication failed for",
            "failed: 401",
        ]
        .iter()
        .any(|pattern| result.stderr.contains(pattern));
    let (stdout, a) = sanitize(&result.stdout, &credential.token, &basic, &placeholder);
    let (stderr, b) = sanitize(&result.stderr, &credential.token, &basic, &placeholder);
    let (stdout, c) = truncate(stdout, MAX_OUTPUT_BYTES - stderr.len());
    Ok((
        GitHubShellOutput {
            exit_code: result.exit_code,
            stdout,
            stderr,
            truncated: a || b || c,
        },
        rejected,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_redacts_all_credential_forms_before_bounding_utf8() {
        let text = format!(
            "{} raw-token Basic-token placeholder",
            "é".repeat(MAX_OUTPUT_BYTES)
        );
        let (clean, truncated) = sanitize(&text, "raw-token", "Basic-token", "placeholder");
        assert!(truncated);
        assert!(clean.len() <= MAX_OUTPUT_BYTES);
        assert!(!clean.contains("raw-token"));
        assert!(!clean.contains("Basic-token"));
        assert!(!clean.contains("placeholder"));
        assert_eq!(
            sanitize("unchanged", "", "", ""),
            ("unchanged".into(), false)
        );
    }

    #[test]
    fn environment_contains_only_placeholder_credentials_and_disables_git_helpers() {
        let env = git_environment("opaque-placeholder", "Basic opaque-placeholder");
        assert_eq!(env["GH_TOKEN"], "opaque-placeholder");
        let count = env["GIT_CONFIG_COUNT"].parse::<usize>().unwrap();
        let values: BTreeMap<_, _> = (0..count)
            .map(|index| {
                (
                    env[&format!("GIT_CONFIG_KEY_{index}")].clone(),
                    env[&format!("GIT_CONFIG_VALUE_{index}")].clone(),
                )
            })
            .collect();
        assert_eq!(values["credential.helper"], "");
        assert_eq!(values["core.hooksPath"], "/dev/null");
        assert_eq!(values["core.fsmonitor"], "false");
    }
}
