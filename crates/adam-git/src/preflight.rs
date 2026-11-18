//! Verify the host-attested command identity and immutable executable paths before credentials.
use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{SandboxRunOptions, SandboxSession},
};
use serde::Deserialize;

use crate::config::Config;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PreparedCommand {
    pub cwd: String,
    pub gh_binary: String,
    pub control_path: String,
}

const VERIFY: &str = r#"import json,os,stat,sys
root,cwd,gh=sys.argv[1:]
root=os.path.realpath(root)
cwd=os.path.realpath(cwd)
def inside(path): return path==root or path.startswith(root+os.sep)
if not inside(cwd) or not os.path.isdir(cwd): raise SystemExit(71)
def binary(path):
    if not os.path.isabs(path): raise SystemExit(72)
    path=os.path.realpath(path)
    if inside(path): raise SystemExit(72)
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
print(json.dumps({'cwd':cwd,'ghBinary':binary(gh)}))
"#;

pub(crate) async fn prepare(
    sandbox: &dyn SandboxSession,
    config: &Config,
    working_directory: Option<&str>,
    abort: &CancelToken,
) -> Result<PreparedCommand, BoxError> {
    require_isolated_execution()?;
    if !sandbox.supports_conditional_header_transforms()
        || !sandbox.supports_ephemeral_credential_overlays()
    {
        return Err(
            "Authenticated Git requires a sandbox with verified conditional credential overlays."
                .into(),
        );
    }
    if !sandbox.command_uid().await?.is_some_and(|uid| uid > 0) {
        return Err("Authenticated Git requires host-verified non-root sandbox execution.".into());
    }
    let root = sandbox.resolve_path("");
    let cwd = sandbox.resolve_path(working_directory.unwrap_or(""));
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
                root,
                cwd,
                gh.into(),
            ],
            abort: Some(abort.clone()),
            ..Default::default()
        })
        .await?;
    if result.exit_code != 0 || result.stdout.len() > 16_384 {
        return Err("Authenticated Git requires an existing workspace directory and root-owned, non-writable tooling outside that workspace.".into());
    }
    serde_json::from_str(&result.stdout)
        .map_err(|_| "Git tooling verification returned invalid metadata.".into())
}

fn require_isolated_execution() -> Result<(), BoxError> {
    // An ordinary command shares its process namespace with untrusted model commands.
    // A conditional proxy placeholder is a credential capability while its lease is live:
    // another process must not be able to read it through /proc or inherited execution state.
    // Keep authentication disabled until a provider-owned isolated execution API attests this.
    Err("Authenticated Git commands require provider-owned credential execution isolation; this sandbox path is not yet supported.".into())
}

#[cfg(test)]
mod tests {
    #[test]
    fn ordinary_sandbox_execution_never_claims_credential_isolation() {
        assert!(super::require_isolated_execution().is_err());
    }
}
