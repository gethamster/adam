//! Wraps a [`SandboxSession`] with progress logging for bootstrap hooks
//! (`execution/sandbox/logging-session.ts`).
//!
//! Every mutating call is logged before it runs; `run` additionally throws when the command
//! exits with the well-known bootstrap-failure code, embedding a truncated tail of stdout and
//! stderr so bootstrap authors see why the snapshot build failed. Reads and `id`/`resolve_path`
//! pass through unlogged, matching eve's `{ ...session, ... }` spread.

use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxCommandResult, SandboxLogFn, SandboxNetworkPolicy, SandboxReadTextFileOptions,
    SandboxRemovePathOptions, SandboxRunOptions, SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;

const MAX_LOG_VALUE_LENGTH: usize = 240;
const BOOTSTRAP_FAILURE_EXIT_CODE: i32 = 1;
/// Local, minimal stand-in for `adam_tools::truncate_output::truncate_tail`: adam-sandbox must
/// not depend on adam-tools (the plan has the dependency edge the other way round), so this
/// keeps only the small slice this diagnostic formatter needs rather than re-exporting the full
/// byte/line-budget algorithm.
const MAX_DIAGNOSTIC_LINES: usize = 40;

/// Wraps `session` so every mutating call is logged, for use during sandbox `bootstrap` hooks.
pub fn create_logging_sandbox_session(
    session: Arc<dyn SandboxSession>,
    log: Option<SandboxLogFn>,
) -> Arc<dyn SandboxSession> {
    Arc::new(LoggingSandboxSession { session, log })
}

struct LoggingSandboxSession {
    session: Arc<dyn SandboxSession>,
    log: Option<SandboxLogFn>,
}

impl LoggingSandboxSession {
    fn log(&self, message: String) {
        if let Some(log) = &self.log {
            log(&message);
        }
    }
}

impl SandboxSession for LoggingSandboxSession {
    fn id(&self) -> &str {
        self.session.id()
    }

    fn resolve_path(&self, path: &str) -> String {
        self.session.resolve_path(path)
    }

    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            self.log(format!("bootstrap run: {}", format_command(&options)));
            let result = self.session.run(options.clone()).await?;
            if result.exit_code == BOOTSTRAP_FAILURE_EXIT_CODE {
                return Err(format_bootstrap_run_failure(&options, &result).into());
            }
            Ok(result)
        })
    }

    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn adam_definitions::sandbox::SandboxProcess>, BoxError>> {
        self.log(format!("bootstrap spawn: {}", format_command(&options)));
        self.session.spawn(options)
    }

    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        self.session.read_file(path)
    }

    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        self.session.read_binary_file(path)
    }

    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        self.session.read_text_file(options)
    }

    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.log(format!("bootstrap write file: {path}"));
        self.session.write_file(path, data)
    }

    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.log(format!(
            "bootstrap write binary file: {path} ({} bytes)",
            data.len()
        ));
        self.session.write_binary_file(path, data)
    }

    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.log(format!(
            "bootstrap write text file: {path} ({} chars)",
            text.chars().count()
        ));
        self.session.write_text_file(path, text)
    }

    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.log(format!("bootstrap remove path: {}", options.path));
        self.session.remove_path(options)
    }

    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.log(format!(
            "bootstrap set network policy: {}",
            format_network_policy(&policy)
        ));
        self.session.set_network_policy(policy)
    }
}

fn format_bootstrap_run_failure(
    options: &SandboxRunOptions,
    result: &SandboxCommandResult,
) -> String {
    format!(
        "Sandbox bootstrap failed because sandbox.run command exited with code {BOOTSTRAP_FAILURE_EXIT_CODE}:\n{}\n\nstdout:\n{}\n\nstderr:\n{}",
        format_command(options),
        format_captured_output("stdout", &result.stdout),
        format_captured_output("stderr", &result.stderr),
    )
}

fn format_captured_output(stream: &str, output: &str) -> String {
    let lines: Vec<&str> = output.split('\n').collect();
    if lines.len() <= MAX_DIAGNOSTIC_LINES {
        return output.to_string();
    }
    let tail = &lines[lines.len() - MAX_DIAGNOSTIC_LINES..];
    format!(
        "[{stream} truncated: showing last {} of {} lines]\n{}",
        tail.len(),
        lines.len(),
        tail.join("\n")
    )
}

fn format_command(options: &SandboxRunOptions) -> String {
    let command = options
        .shell_command()
        .map(str::to_string)
        .unwrap_or_else(|| format!("{} {}", options.cmd, options.args.join(" ")));
    truncate_one_line(&command)
}

fn format_network_policy(policy: &SandboxNetworkPolicy) -> String {
    let json = serde_json::to_string(policy).unwrap_or_else(|_| "<unserializable>".to_string());
    truncate_one_line(&json)
}

fn truncate_one_line(value: &str) -> String {
    let single_line: String = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.chars().count() <= MAX_LOG_VALUE_LENGTH {
        return single_line;
    }
    let truncated: String = single_line.chars().take(MAX_LOG_VALUE_LENGTH - 1).collect();
    format!("{truncated}…")
}

#[cfg(test)]
mod tests {
    use adam_definitions::sandbox::{InternalSandboxSession, SandboxProcess};
    use futures::StreamExt;

    use super::*;
    use crate::session_builder::build_sandbox_session;

    struct FakePrimitives;
    impl InternalSandboxSession for FakePrimitives {
        fn id(&self) -> &str {
            "s1"
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn spawn(
            &self,
            options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            Box::pin(async move {
                let exit_code = if options.shell_command() == Some("fail") {
                    1
                } else {
                    0
                };
                Ok(Box::new(FakeProcess { exit_code }) as Box<dyn SandboxProcess>)
            })
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            Box::pin(async { Ok(None) })
        }
        fn write_file(
            &self,
            _path: &str,
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    struct FakeProcess {
        exit_code: i32,
    }
    impl SandboxProcess for FakeProcess {
        fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::empty::<Result<Bytes, BoxError>>().boxed()
        }
        fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::empty::<Result<Bytes, BoxError>>().boxed()
        }
        fn write_stdin(&self, _bytes: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn close_stdin(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn wait(&self) -> BoxFuture<'_, Result<i32, BoxError>> {
            let code = self.exit_code;
            Box::pin(async move { Ok(code) })
        }
        fn kill(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn logs_and_passes_through_successful_run() {
        let session = build_sandbox_session(std::sync::Arc::new(FakePrimitives));
        let messages = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let messages2 = messages.clone();
        let logging = create_logging_sandbox_session(
            session,
            Some(std::sync::Arc::new(move |m: &str| {
                messages2.lock().push(m.to_string());
            })),
        );
        let result = logging.run(SandboxRunOptions::shell("ok")).await.unwrap();
        assert_eq!(result.exit_code, 0);
        assert!(messages.lock()[0].starts_with("bootstrap run:"));
    }

    #[tokio::test]
    async fn fails_run_on_bootstrap_failure_exit_code() {
        let session = build_sandbox_session(std::sync::Arc::new(FakePrimitives));
        let logging = create_logging_sandbox_session(session, None);
        let error = logging.run(SandboxRunOptions::shell("fail")).await;
        assert!(error.is_err());
        assert!(error.unwrap_err().to_string().contains("bootstrap failed"));
    }

    #[test]
    fn truncates_long_single_line_values() {
        let long = "x".repeat(300);
        let truncated = truncate_one_line(&long);
        assert_eq!(truncated.chars().count(), MAX_LOG_VALUE_LENGTH);
        assert!(truncated.ends_with('…'));
    }
}
