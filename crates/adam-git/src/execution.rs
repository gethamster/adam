//! Caller authorization precedes one ephemeral credential lease and one command.
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    Arc, LazyLock, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use adam_channel_github::auth::{
    GitHubInstallationScope, ScopedGitHubInstallationTokenInput,
    resolve_scoped_github_installation_token,
};
use adam_channel_github::credential_lock::with_sandbox_lease_lock;
use adam_definitions::{
    BoxError,
    connection::{CredentialOwner, ToolAuthOptions, ToolAuthProvider},
    context::CancelToken,
    sandbox::{
        DomainRule, HeaderTransform, SandboxCredentialOverlay, SandboxNetworkHeaderMatch,
        SandboxNetworkMatch, SandboxNetworkMatcher, SandboxRunOptions, SandboxSession,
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

const GITHUB_COMMAND_OVERLAY_OWNER: &str = "adam.github.commands";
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
                    permissions: credential.permissions,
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
    for secret in [
        token,
        basic,
        basic.strip_prefix("Basic ").unwrap_or(basic),
        placeholder,
        basic_placeholder.as_str(),
        basic_placeholder
            .strip_prefix("Basic ")
            .unwrap_or(&basic_placeholder),
    ] {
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Executable {
    Gh,
    Git,
}

pub(crate) struct ValidatedCommand {
    executable: Executable,
    argv: Vec<String>,
    target: crate::GitHubTarget,
    signed: Option<crate::signed_commit::SignedCommitInput>,
    fetch: Option<crate::git_fetch_input::GitFetchCommand>,
    pull: Option<crate::git_pull_input::GitPullCommand>,
    repository_command: bool,
    mutates_repository_object: bool,
}

pub(crate) fn validate_command(input: &GitHubShellInput) -> Result<ValidatedCommand, BoxError> {
    let (argv, mut target) = validate_input(input)?;
    let mut actual_argv = argv.clone();
    let mut executable = Executable::Gh;
    let mut repository_command = false;
    let mut mutates_repository_object = false;
    let mut fetch = None;
    let mut pull = None;
    let signed_input = if argv
        .first()
        .is_some_and(|command| command == "gh-signed-commit")
    {
        let signed = crate::signed_commit::parse_signed_commit_args(&argv[1..])?;
        if signed.base.as_ref() == Some(&signed.branch) {
            return Err("Signed-commit base must differ from its new branch.".into());
        }
        if target
            .repository
            .as_ref()
            .is_some_and(|repository| repository != &signed.repository)
            || target.owner.is_some() && target.repository.is_none()
        {
            return Err(
                "The declared repository must match signed-commit --repo owner/name.".into(),
            );
        }
        target = crate::declared_target(Some(&signed.repository))?;
        if target.repository.as_deref() != Some(signed.repository.as_str()) {
            return Err(
                "Signed-commit --repo must use the exact owner/name without a .git suffix.".into(),
            );
        }
        Some(signed)
    } else if argv.first().is_some_and(|value| value == "git") {
        let (repository, canonical) = if argv.get(1).is_some_and(|value| value == "fetch") {
            let command = crate::git_fetch_input::validate(&argv)?;
            let values = (command.repository.clone(), command.argv.clone());
            fetch = Some(command);
            values
        } else if argv.get(1).is_some_and(|value| value == "pull") {
            let command = crate::git_pull_input::validate(&argv)?;
            let values = (command.repository.clone(), command.argv.clone());
            pull = Some(command);
            values
        } else {
            let command = crate::git_refs_input::validate(&argv)?;
            (command.repository, command.argv)
        };
        if target
            .repository
            .as_ref()
            .is_some_and(|value| value != &repository)
            || target.owner.is_some() && target.repository.is_none()
        {
            return Err("The declared repository must match the literal GitHub Git URL.".into());
        }
        target = crate::declared_target(Some(&repository))?;
        actual_argv = canonical;
        executable = Executable::Git;
        None
    } else if argv
        .get(1)
        .is_some_and(|value| matches!(value.as_str(), "pr" | "issue"))
    {
        let command = crate::pr_input::validate(&argv)?;
        if target
            .repository
            .as_ref()
            .is_some_and(|repository| repository != &command.repository)
            || target.owner.is_some() && target.repository.is_none()
        {
            return Err(
                "The declared repository must match repository command --repo owner/name.".into(),
            );
        }
        target = crate::declared_target(Some(&command.repository))?;
        actual_argv = command.argv;
        repository_command = true;
        mutates_repository_object = command.mutates;
        None
    } else {
        crate::api_input::validate_api_command(&argv)?;
        None
    };
    Ok(ValidatedCommand {
        executable,
        argv: actual_argv,
        target,
        signed: signed_input,
        fetch,
        pull,
        repository_command,
        mutates_repository_object,
    })
}

fn selected_source(
    input: &GitHubShellInput,
    uses_source: bool,
    root: &str,
) -> Result<String, BoxError> {
    let relative = crate::input::source_relative(input.working_directory.as_deref(), root)?;
    if !relative.is_empty() && !uses_source {
        return Err(
            "workingDirectory selects a source checkout only for explicit git fetch, git pull --ff-only or gh-signed-commit.".into(),
        );
    }
    Ok(relative)
}

// Native cleanup/eviction deadlines are outside durable workflow replay.
#[allow(clippy::disallowed_methods)]
pub async fn execute(
    input: GitHubShellInput,
    config: Arc<Config>,
    ctx: Arc<dyn ToolContext>,
) -> Result<ToolOutcome, ToolError> {
    let ValidatedCommand {
        executable,
        argv,
        target,
        signed: signed_input,
        fetch,
        pull,
        repository_command,
        mutates_repository_object,
    } = validate_command(&input).map_err(ToolError::Other)?;
    config.validate().map_err(ToolError::Other)?;
    let github = config
        .github
        .as_ref()
        .ok_or_else(|| ToolError::message("GitHub command access is not configured."))?;
    let completion = ctx.completion_lease().ok_or_else(|| {
        ToolError::message(
            "GitHub execution requires the workflow's private durable completion lease.",
        )
    })?;
    let sandbox = ctx.get_sandbox().await.map_err(ToolError::Other)?;
    let source_relative = selected_source(
        &input,
        fetch.is_some() || pull.is_some() || signed_input.is_some(),
        &sandbox.resolve_path(""),
    )
    .map_err(ToolError::Other)?;
    let isolated = preflight::prepare(
        sandbox.as_ref(),
        &config,
        ctx.abort(),
        completion,
        &ctx.session().id,
        ctx.tool_name(),
        repository_command || executable == Executable::Git,
    )
    .await
    .map_err(ToolError::Other)?;
    let prepared = isolated.command;
    let operation = isolated.operation;
    let guard = isolated.guard;
    let sandbox = operation.handle.session();
    if let Err(error) = operation.record_resource().await {
        operation.clone().close().await.map_err(ToolError::Other)?;
        return Err(ToolError::Other(error));
    }
    let pr_dispatch = if mutates_repository_object {
        let dispatch = crate::pr_dispatch::RepositoryMutationDispatch::new(
            operation.handle.clone(),
            &ctx.session().id,
            ctx.tool_name(),
            ctx.call_id(),
        );
        let dispatch = match dispatch {
            Ok(dispatch) => dispatch,
            Err(error) => {
                operation.clone().close().await.map_err(ToolError::Other)?;
                return Err(ToolError::Other(error));
            }
        };
        if let Err(error) = dispatch.check().await {
            operation.clone().close().await.map_err(ToolError::Other)?;
            return Err(ToolError::Other(error));
        }
        Some(dispatch)
    } else {
        None
    };
    let signed = if let Some(input) = signed_input {
        let prepared = async {
            let transaction = crate::signed_transaction::SignedTransaction::new(
                operation.handle.clone(),
                &prepared.cwd,
                &source_relative,
                &input,
                &ctx.session().id,
                ctx.tool_name(),
                ctx.call_id(),
            )?;
            operation.set_signed(transaction.clone())?;
            transaction.snapshot(ctx.abort()).await?;
            Ok::<_, BoxError>((input, transaction))
        }
        .await;
        match prepared {
            Ok(signed) => Some(signed),
            Err(error) => {
                operation.clone().close().await.map_err(ToolError::Other)?;
                return Err(ToolError::Other(error));
            }
        }
    } else {
        None
    };
    let fetch = if let Some(command) = fetch {
        let result = async {
            let transaction = crate::fetch_transaction::FetchTransaction::new(
                operation.handle.clone(),
                &prepared.cwd,
                &source_relative,
                command,
                &ctx.session().id,
                ctx.tool_name(),
                ctx.call_id(),
            )?;
            operation.set_fetch(transaction.clone())?;
            transaction.snapshot(ctx.abort()).await?;
            Ok::<_, BoxError>(transaction)
        }
        .await;
        match result {
            Ok(transaction) => Some(transaction),
            Err(error) => {
                operation.clone().close().await.map_err(ToolError::Other)?;
                return Err(ToolError::Other(error));
            }
        }
    } else {
        None
    };
    let pull = if let Some(command) = pull {
        let result = async {
            let transaction = crate::pull_transaction::PullTransaction::new(
                operation.handle.clone(),
                &prepared.cwd,
                &source_relative,
                command,
                &ctx.session().id,
                ctx.tool_name(),
                ctx.call_id(),
            )?;
            operation.set_pull(transaction.clone())?;
            transaction.snapshot(ctx.abort()).await?;
            Ok::<_, BoxError>(transaction)
        }
        .await;
        match result {
            Ok(transaction) => Some(transaction),
            Err(error) => {
                operation.clone().close().await.map_err(ToolError::Other)?;
                return Err(ToolError::Other(error));
            }
        }
    } else {
        None
    };
    let selected = tokio::select! {
        biased;
        _=ctx.abort().cancelled()=>Err(ToolError::Cancelled),
        result=credential(github,&target,ctx.as_ref())=>result,
    };
    let credential = match selected {
        Ok(credential) => credential,
        Err(error) => {
            operation.clone().close().await.map_err(ToolError::Other)?;
            return Err(error);
        }
    };
    if credential.token.is_empty() {
        operation.clone().close().await.map_err(ToolError::Other)?;
        return Err(ToolError::message(
            "GitHub authorization returned an empty credential.",
        ));
    }
    let basic = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD
            .encode(format!("x-access-token:{}", credential.token))
    );
    let authorization = authorization(github)(GitHubAuthorizeRequest {
        argv: argv.clone(),
        auth: ctx.session().auth.current.clone(),
        scope: credential.scope.clone(),
        token: credential.token.clone(),
    });
    let allowed = tokio::select! {
        biased;
        _=ctx.abort().cancelled()=>{
            operation.clone().close().await.map_err(ToolError::Other)?;
            return Err(ToolError::Cancelled);
        },
        result=authorization=>result,
    };
    match allowed {
        Ok(true) => {}
        denied => {
            operation.clone().close().await.map_err(ToolError::Other)?;
            return Err(match denied {
                Ok(false) => ToolError::message(
                    "The current caller is not authorized to run this GitHub command.",
                ),
                Err(error) => ToolError::Other(redact_error(error, &credential.token, &basic, "")),
                Ok(true) => unreachable!(),
            });
        }
    }
    let session_id = ctx.session().id.clone();
    let abort = ctx.abort().clone();
    let token = credential.token.clone();
    let user_credential = credential.provider.is_some();
    let rejection_scope = credential.provider.clone().and_then(|provider| {
        let options = credential.options.as_ref()?;
        Some(
            adam_connections::scoped_authorization::ScopedAuthorization {
                bound_responder: ctx.session().auth.current.clone(),
                principal_binding: adam_connections::scoped_authorization::PrincipalBinding::Frozen,
                instance_id: None,
                scope: options.auth_key.clone()?,
                authorization: provider,
                connection: options.connection.clone()?,
            },
        )
    });
    if user_credential && rejection_scope.is_none() {
        operation.clone().close().await.map_err(ToolError::Other)?;
        return Err(ToolError::message(
            "GitHub authorization lost its caller-bound credential scope.",
        ));
    }
    // A retained child owns async cleanup even when the harness drops its waiting tool future.
    // Identity, token selection and command authorization are fixed above. Only exact-token
    // rejection invalidation may call the provider after command completion.
    let context = adam_context::current_context();
    let rejected_token = token.clone();
    let task = tokio::spawn(async move {
        let _guard = guard;
        let work = async {
            let rejected = Arc::new(AtomicBool::new(false));
            let result = run_authorized(
                AuthorizedCommand {
                    executable,
                    sandbox: sandbox.clone(),
                    prepared: prepared.clone(),
                    argv,
                    credential,
                    signed,
                    fetch,
                    pull,
                    pr_dispatch,
                },
                &session_id,
                &abort,
                rejected.clone(),
            )
            .await;
            let close = operation.clone().close().await;
            if rejected.load(Ordering::SeqCst)
                && let Some(scope) = rejection_scope
            {
                // The exact framework cache entry is removed before the provider callback is
                // polled. Bound the optional provider eviction without losing critical cleanup.
                let _ = tokio::time::timeout(
                    Duration::from_secs(5),
                    adam_connections::scoped_authorization::invalidate_rejected_scoped_token(
                        &scope,
                        &rejected_token,
                    ),
                )
                .await;
            }
            close?;
            result
        };
        match context {
            Some(context) => adam_context::scoped(context, work).await,
            None => work.await,
        }
    });
    let (result, rejected) = task
        .await
        .map_err(|_| ToolError::Other(crate::credential_boundary::cleanup_error()))?
        .map_err(|error| ToolError::Other(redact_error(error, &token, &basic, "")))?;
    if rejected && user_credential {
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
        ("http.followRedirects", "false".into()),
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
struct AuthorizedCommand {
    fetch: Option<Arc<crate::fetch_transaction::FetchTransaction>>,
    pull: Option<Arc<crate::pull_transaction::PullTransaction>>,
    pr_dispatch: Option<crate::pr_dispatch::RepositoryMutationDispatch>,
    executable: Executable,
    sandbox: Arc<dyn SandboxSession>,
    prepared: PreparedCommand,
    argv: Vec<String>,
    credential: Credential,
    signed: Option<(
        crate::signed_commit::SignedCommitInput,
        Arc<crate::signed_transaction::SignedTransaction>,
    )>,
}

// Native command deadlines run outside durable workflow replay.
#[allow(clippy::disallowed_methods)]
async fn run_authorized(
    command: AuthorizedCommand,
    session: &str,
    abort: &CancelToken,
    rejected: Arc<AtomicBool>,
) -> Result<(GitHubShellOutput, bool), BoxError> {
    let AuthorizedCommand {
        executable,
        sandbox,
        prepared,
        argv,
        credential,
        signed,
        fetch,
        pull,
        pr_dispatch,
    } = command;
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
    env.extend(BTreeMap::from([
        (
            "GH_CONFIG_DIR".into(),
            format!("{}/config/gh", prepared.cwd),
        ),
        ("HOME".into(), prepared.cwd.clone()),
        ("XDG_CONFIG_HOME".into(), format!("{}/config", prepared.cwd)),
        ("XDG_CACHE_HOME".into(), format!("{}/cache", prepared.cwd)),
        ("XDG_DATA_HOME".into(), format!("{}/data", prepared.cwd)),
        ("GH_HOST".into(), "github.com".into()),
        ("GH_ENTERPRISE_TOKEN".into(), String::new()),
        ("GITHUB_ENTERPRISE_TOKEN".into(), String::new()),
        ("GITHUB_TOKEN".into(), placeholder.clone()),
        ("GH_NO_UPDATE_NOTIFIER".into(), "1".into()),
        ("GH_NO_EXTENSION_UPDATE_NOTIFIER".into(), "1".into()),
        ("GH_PATH".into(), prepared.gh_binary.clone()),
        ("GH_FORCE_TTY".into(), String::new()),
        ("GH_EDITOR".into(), "/bin/false".into()),
        ("GIT_EDITOR".into(), "/bin/false".into()),
        ("VISUAL".into(), "/bin/false".into()),
        ("EDITOR".into(), "/bin/false".into()),
        ("GH_REPO".into(), String::new()),
        ("GH_DEBUG".into(), String::new()),
        ("GH_PAGER".into(), String::new()),
        ("PAGER".into(), String::new()),
        ("GIT_PAGER".into(), String::new()),
        ("GH_BROWSER".into(), "/bin/false".into()),
        ("BROWSER".into(), "/bin/false".into()),
        ("GIT_DIR".into(), format!("{}/no-repository", prepared.cwd)),
        ("GIT_WORK_TREE".into(), prepared.cwd.clone()),
        ("PATH".into(), "/usr/bin:/bin".into()),
    ]));
    let git_refs = executable == Executable::Git;
    if git_refs {
        env.insert("LC_ALL".into(), "C".into());
        env.insert("LANG".into(), "C".into());
        env.insert(
            "GIT_EXEC_PATH".into(),
            prepared
                .git_exec_path
                .clone()
                .ok_or("Trusted Git HTTPS helpers are unavailable.")?,
        );
        env.insert("GIT_OPTIONAL_LOCKS".into(), "0".into());
        env.insert(
            "GIT_CEILING_DIRECTORIES".into(),
            prepared.control_path.clone(),
        );
        env.insert("GIT_ASKPASS".into(), "/bin/false".into());
        env.insert("SSH_ASKPASS".into(), "/bin/false".into());
        // ls-remote is a repository-free query; prevent parent discovery rather than
        // forcing Git to open a nonexistent repository through the gh-only sentinel.
        env.remove("GIT_DIR");
        env.remove("GIT_WORK_TREE");
    }
    let executable = match executable {
        Executable::Gh => prepared.gh_binary.clone(),
        Executable::Git => prepared
            .git_binary
            .clone()
            .ok_or("Trusted Git tooling is unavailable.")?,
    };
    let signed = signed
        .map(|(input, transaction)| {
            let options = crate::signed_commit::SignedCommitOptions {
                input,
                working_directory: transaction.working_directory()?,
                git_binary: "/usr/bin/git".into(),
                git_env: transaction.environment(env.clone())?,
                api_base: "https://api.github.com".into(),
                token: credential.token.clone(),
                abort: abort.clone(),
            };
            Ok::<_, BoxError>((options, transaction))
        })
        .transpose()?;
    let accepted = Arc::new(Mutex::new(None::<String>));
    let overlay = SandboxCredentialOverlay {
        owner: GITHUB_COMMAND_OVERLAY_OWNER.into(),
        lease_id: lease.clone(),
        rules: rules(&credential.token, &placeholder, &basic_placeholder),
    };
    let result=with_sandbox_lease_lock(sandbox.as_ref(),&prepared.control_path,&lease,abort,||async {
        sandbox.install_credential_overlay(overlay).await?;
        if let Some((options,transaction))=&signed {
            let sha=crate::signed_commit::publish_private_snapshot(sandbox.as_ref(),options,||transaction.before_publish()).await?;
            *accepted.lock()=Some(sha.clone());
            crate::signed_commit::fetch_private_publication(sandbox.as_ref(),options,&sha).await?;
            return Ok(adam_definitions::sandbox::SandboxCommandResult {exit_code:0,stdout:format!("Published signed commit {sha}.\n"),stderr:String::new()});
        }
        if let Some(transaction) = &pull {
            let result=transaction.fetch(env.clone(),abort).await;
            if result.as_ref().is_ok_and(|result| credential_rejected(result) || git_credential_rejected(result)) {
                rejected.store(true,Ordering::SeqCst);
            }
            return result;
        }
        if let Some(transaction) = &fetch {
            let result=transaction.fetch(env.clone(),abort).await;
            if result.as_ref().is_ok_and(|result|credential_rejected(result) || git_credential_rejected(result)) {
                rejected.store(true,Ordering::SeqCst);
            }
            return result;
        }
        if let Some(dispatch) = &pr_dispatch { dispatch.request().await?; }
        let signal=CancelToken::any([abort.clone()]);
        let call=sandbox.run(SandboxRunOptions {cmd:executable,args:argv[1..].to_vec(),cwd:Some(prepared.cwd.clone()),env:env.clone(),timeout_ms:Some(COMMAND_TIMEOUT.as_millis() as u64),abort:Some(signal.clone()),..Default::default()});
        let result=match tokio::time::timeout(COMMAND_TIMEOUT,call).await {Ok(result)=>result,Err(_)=>{signal.cancel();Err("GitHub command timed out and may already have applied effects. Check the remote state before retrying.".into())}};
        if result.as_ref().is_ok_and(|result| credential_rejected(result) || (git_refs && git_credential_rejected(result))) {
            rejected.store(true, Ordering::SeqCst);
        }
        result
    },||async {sandbox.remove_credential_overlay(GITHUB_COMMAND_OVERLAY_OWNER.into(),lease.clone()).await.map_err(|_|crate::credential_boundary::cleanup_error())}).await;
    if result.as_ref().is_err_and(|error| {
        error
            .downcast_ref::<crate::signed_commit::SignedCredentialRejected>()
            .is_some()
    }) {
        rejected.store(true, Ordering::SeqCst);
    }
    let result = result.map_err(|error| {
        if signed.as_ref().is_some_and(|(_,transaction)|transaction.publication_requested())
            && !crate::credential_boundary::is_cleanup_boundary(error.as_ref()) {
            return "The branch or signed commit may already have been published. Local state was preserved or repaired; inspect the remote branch before making a new call.".into();
        }
        if pr_dispatch.as_ref().is_some_and(|dispatch| dispatch.requested())
            && !crate::credential_boundary::is_cleanup_boundary(error.as_ref()) {
            return "PR creation may already have applied effects. Inspect the repository before making a new call; this call will not be dispatched again.".into();
        }
        redact_error(error, &credential.token, &basic, &placeholder)
    })?;
    if let Some((_, transaction)) = &signed {
        let sha = accepted
            .lock()
            .clone()
            .ok_or("Signed-commit publication result is missing.")?;
        transaction.apply(&sha).await.map_err(|error| {
            if crate::credential_boundary::is_cleanup_boundary(error.as_ref()) {error}
            else {format!("The signed commit was published, but its local update was not confirmed: {error} Inspect remote state before retrying.").into()}
        })?;
    }
    if result.exit_code == 0
        && let Some(transaction) = &fetch
    {
        transaction.apply().await?;
    }
    if result.exit_code == 0
        && let Some(transaction) = &pull
    {
        transaction.apply().await?;
    }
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
        rejected.load(Ordering::SeqCst),
    ))
}

fn credential_rejected(result: &adam_definitions::sandbox::SandboxCommandResult) -> bool {
    result.exit_code != 0
        && [
            "HTTP 401",
            "Bad credentials",
            "Authentication failed for",
            "failed: 401",
        ]
        .iter()
        .any(|pattern| result.stderr.contains(pattern))
}

// With an explicit placeholder extraHeader, Git cannot refill a rejected credential because
// helpers and prompts are disabled. This fixed-host C-locale diagnostic follows its HTTP
// authentication challenge; arbitrary local errors and other hosts do not invalidate a token.
fn git_credential_rejected(result: &adam_definitions::sandbox::SandboxCommandResult) -> bool {
    result.exit_code == 128 && result.stderr.lines().any(|line| {
        line == "fatal: could not read Username for 'https://github.com': terminal prompts disabled"
    })
}

fn redact_error(error: BoxError, token: &str, basic: &str, placeholder: &str) -> BoxError {
    if crate::credential_boundary::is_cleanup_boundary(error.as_ref()) {
        return crate::credential_boundary::cleanup_error();
    }
    sanitize(&error.to_string(), token, basic, placeholder)
        .0
        .into()
}

#[cfg(test)]
#[path = "execution_tests.rs"]
mod tests;
