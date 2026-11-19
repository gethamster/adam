//! Open provider-owned execution isolation and verify immutable tooling before credentials.
use crate::config::Config;
use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{SandboxCredentialCommandSession, SandboxRunOptions, SandboxSession},
    tool::ToolCompletionLease,
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PreparedCommand {
    pub cwd: String,
    pub gh_binary: String,
    pub control_path: String,
    pub git_binary: Option<String>,
    pub git_exec_path: Option<String>,
}

pub(crate) struct PreparedSession {
    pub command: PreparedCommand,
    pub operation: Arc<crate::operation::Operation>,
    pub guard: crate::operation::OperationGuard,
}

const VERIFY: &str = r#"import json,os,stat,subprocess,sys
root,control,private,gh,verify_git=sys.argv[1:]
root=os.path.realpath(root)
control=os.path.realpath(control)
def inside(path,base): return path==base or path.startswith(base+os.sep)
if inside(control,root) or not os.path.isdir(control): raise SystemExit(71)
def binary(path):
    if not os.path.isabs(path): raise SystemExit(72)
    path=os.path.realpath(path)
    if inside(path,root) or inside(path,control): raise SystemExit(72)
    info=os.stat(path)
    if not stat.S_ISREG(info.st_mode) or not os.access(path,os.X_OK): raise SystemExit(72)
    current=path
    while True:
        info=os.stat(current)
        if info.st_uid!=0 or info.st_mode & 0o022: raise SystemExit(72)
        parent=os.path.dirname(current)
        if parent==current: break
        current=parent
    return path
gh=binary(gh)
for tool in ['/bin/sh','/bin/bash','/bin/rm','/bin/cat','/usr/bin/python3','/usr/bin/mkdir','/usr/bin/rmdir','/usr/bin/date','/usr/bin/stat','/usr/bin/sleep']:
    binary(tool)
if os.path.dirname(private)!=control: raise SystemExit(73)
os.mkdir(private,0o700)
git=None
execution=None
if verify_git=='true':
    git=binary('/usr/bin/git')
    environment={'PATH':'/usr/bin:/bin','HOME':private,'XDG_CONFIG_HOME':private,'GIT_CONFIG_NOSYSTEM':'1','GIT_CONFIG_SYSTEM':'/dev/null','GIT_CONFIG_GLOBAL':'/dev/null','GIT_CONFIG_COUNT':'0','GIT_TERMINAL_PROMPT':'0'}
    execution=subprocess.check_output([git,'--exec-path'],cwd=private,env=environment,stderr=subprocess.DEVNULL,timeout=5).decode().strip()
    if not os.path.isabs(execution): raise SystemExit(74)
    execution=os.path.realpath(execution)
    binary(os.path.join(execution,'git-remote-https'))
print(json.dumps({'cwd':private,'ghBinary':gh,'controlPath':control,'gitBinary':git,'gitExecPath':execution}))
"#;

// Native provider setup and cleanup run outside durable workflow bodies.
#[allow(clippy::disallowed_methods)]
pub(crate) async fn prepare(
    parent: &dyn SandboxSession,
    config: &Config,
    abort: &CancelToken,
    completion: Arc<dyn ToolCompletionLease>,
    session_id: &str,
    tool: &str,
    verify_git: bool,
) -> Result<PreparedSession, BoxError> {
    let handle:Arc<dyn SandboxCredentialCommandSession> = Arc::from(parent.open_credential_command_session().await
        .map_err(|_| "Could not establish the isolated GitHub credential environment.")?
        .ok_or("This sandbox does not support provider-owned isolated GitHub credential execution.")?);
    let (operation, guard) = crate::operation::Operation::register(
        handle.clone(),
        completion,
        session_id,
        tool,
        abort.clone(),
    )?;
    let result = verify(handle.as_ref(), config, abort, &operation, verify_git).await;
    match result {
        Ok(command) => Ok(PreparedSession {
            command,
            operation,
            guard,
        }),
        Err(error) => {
            operation.close().await?;
            Err(error)
        }
    }
}

async fn verify(
    handle: &dyn SandboxCredentialCommandSession,
    config: &Config,
    abort: &CancelToken,
    operation: &crate::operation::Operation,
    verify_git: bool,
) -> Result<PreparedCommand, BoxError> {
    let sandbox = handle.session();
    let control = sandbox
        .run_credential_control(
            adam_definitions::sandbox::SandboxCredentialControlCommand::Probe,
            Some(abort.clone()),
        )
        .await?;
    if control.exit_code != 0 {
        return Err("This sandbox does not support native credential controls.".into());
    }
    if !sandbox.supports_conditional_header_transforms()
        || !sandbox.supports_ephemeral_credential_overlays()
    {
        return Err(
            "Isolated GitHub commands require verified conditional credential overlays.".into(),
        );
    }
    if !sandbox.command_uid().await?.is_some_and(|uid| uid > 0) {
        return Err("Isolated GitHub commands require host-verified non-root execution.".into());
    }
    let control = handle.control_path().trim_end_matches('/');
    if handle.parent_scope_id().is_empty()
        || !control.starts_with('/')
        || control.chars().any(char::is_control)
        || control.split('/').any(|part| matches!(part, "." | ".."))
    {
        return Err(
            "Isolated GitHub execution returned invalid provider-owned control storage.".into(),
        );
    }
    let private = format!("{control}/command-{}", uuid::Uuid::new_v4());
    operation.set_directory(private.clone());
    let gh = config
        .gh_binary
        .as_deref()
        .ok_or("Configure a trusted absolute gh executable.")?;
    let result = sandbox
        .run(SandboxRunOptions {
            cmd: "/usr/bin/python3".into(),
            args: vec![
                "-I".into(),
                "-c".into(),
                VERIFY.into(),
                sandbox.resolve_path(""),
                control.into(),
                private.clone(),
                gh.into(),
                verify_git.to_string(),
            ],
            abort: Some(abort.clone()),
            ..Default::default()
        })
        .await
        .map_err(|_| "GitHub tooling verification could not run.")?;
    if result.exit_code != 0 || result.stdout.len() > 16_384 {
        return Err("GitHub execution requires private control storage and root-owned, non-writable gh tooling outside the model workspace.".into());
    }
    let prepared: PreparedCommand = serde_json::from_str(&result.stdout)
        .map_err(|_| "GitHub tooling verification returned invalid metadata.")?;
    if prepared.cwd != private
        || prepared.control_path != control
        || (verify_git
            && (!prepared
                .git_binary
                .as_deref()
                .is_some_and(|path| path.starts_with('/') && !path.chars().any(char::is_control))
                || !prepared.git_exec_path.as_deref().is_some_and(|path| {
                    path.starts_with('/') && !path.chars().any(char::is_control)
                })))
    {
        return Err("GitHub tooling verification returned inconsistent private paths.".into());
    }
    Ok(prepared)
}
