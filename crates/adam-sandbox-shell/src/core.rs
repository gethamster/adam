//! Interpreter state owned exclusively by the confined worker process.

use std::path::Path;
use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxSpawnOptions;
use brush_builtins::{BuiltinSet, ShellBuilderExt as _};
use brush_core::{ExecutionParameters, Shell, ShellVariable, SourceInfo};

use crate::capture::StdinSource;
use crate::coreutils::{self, JAIL_ROOT_VAR};
use crate::jail::Jail;
use crate::jailed_cd::JailedCdCommand;
use crate::shell_quote::shell_quote;

/// Environment variables an authored `SandboxRunOptions.env` may not override, because doing so
/// would either widen the jail (`__ADAM_SANDBOX_JAIL_ROOT`) or reintroduce real-binary lookup
/// (`PATH`; this backend runs no external processes, matching eve's just-bash).
const PROTECTED_VARS: &[&str] = &[JAIL_ROOT_VAR, "PATH"];

/// One session's persistent bash interpreter.
pub(crate) struct InterpreterCore {
    shell: Shell,
    _jail: Arc<Jail>,
}

impl InterpreterCore {
    /// Join shell-owned jobs before the IPC command is acknowledged. Nested subshells
    /// can drop their job handles; the worker separately drains runtime-owned tasks.
    pub(crate) async fn finish_jobs(&mut self) -> Result<(), BoxError> {
        self.shell
            .jobs_mut()
            .wait_all()
            .await
            .map_err(|error| -> BoxError { error.to_string().into() })?;
        Ok(())
    }

    /// Builds a fresh interpreter rooted at `root_path` (created if missing), with `HOME` and
    /// the jail-root marker pointed at it, `PATH` empty (so command lookup can only ever resolve
    /// a registered builtin — no real binaries, matching eve's just-bash), and `env` applied as
    /// additional exported variables.
    pub async fn new(
        root_path: &Path,
        env: &std::collections::BTreeMap<String, String>,
    ) -> Result<Self, BoxError> {
        let jail = Arc::new(Jail::open(root_path)?);
        let root_display = jail.root_path.to_string_lossy().into_owned();

        let mut jail_root_var = ShellVariable::new(root_display.clone());
        jail_root_var.set_readonly();

        let mut builder = Shell::builder()
            .working_dir(jail.root_path.clone())
            .do_not_inherit_env(true)
            .default_builtins(BuiltinSet::BashMode)
            .var(JAIL_ROOT_VAR, jail_root_var)
            .var("HOME", ShellVariable::new(root_display.clone()))
            .var("PWD", ShellVariable::new(root_display))
            .var("PATH", ShellVariable::new(String::new()));

        for (key, value) in env {
            if PROTECTED_VARS.contains(&key.as_str()) {
                continue;
            }
            builder = builder.var(key.clone(), ShellVariable::new(value.clone()));
        }

        let mut shell = builder
            .build()
            .await
            .map_err(|error| -> BoxError { error.to_string().into() })?;

        coreutils::register(&mut shell);
        shell.register_builtin(
            "cd",
            brush_core::builtins::builtin::<
                JailedCdCommand,
                brush_core::extensions::DefaultShellExtensions,
            >(),
        );

        Ok(Self { shell, _jail: jail })
    }

    pub(crate) async fn execute(
        &mut self,
        options: SandboxSpawnOptions,
        stdout: brush_core::openfiles::OpenFile,
        stderr: brush_core::openfiles::OpenFile,
    ) -> Result<i32, BoxError> {
        let script = build_script(&options);
        let stdin = StdinSource::new(
            options
                .stdin
                .map(|bytes| bytes.to_vec())
                .unwrap_or_default(),
        );
        let mut params = ExecutionParameters::default();
        params.set_fd(
            brush_core::openfiles::OpenFiles::STDIN_FD,
            stdin.open_file(),
        );
        params.set_fd(brush_core::openfiles::OpenFiles::STDOUT_FD, stdout);
        params.set_fd(brush_core::openfiles::OpenFiles::STDERR_FD, stderr);
        for (key, value) in &options.env {
            if !PROTECTED_VARS.contains(&key.as_str()) {
                let _ = self
                    .shell
                    .set_env_global(key, ShellVariable::new(value.clone()));
            }
        }
        let source = SourceInfo::from("adam-sandbox-shell");
        let result = self
            .shell
            .run_string(script, &source, &params)
            .await
            .map_err(|error| -> BoxError { error.to_string().into() })?;
        Ok(i32::from(u8::from(result.exit_code)))
    }
}

fn build_script(options: &SandboxSpawnOptions) -> String {
    let inner = match options.shell_command() {
        Some(command) => command.to_string(),
        None => {
            let mut parts = vec![shell_quote(&options.cmd)];
            parts.extend(options.args.iter().map(|arg| shell_quote(arg)));
            parts.join(" ")
        }
    };
    match &options.cwd {
        Some(cwd) => format!("( cd {} && {inner} )", shell_quote(cwd)),
        None => inner,
    }
}
