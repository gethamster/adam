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
    fn run_credential_control(
        &self,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
        abort: Option<adam_definitions::context::CancelToken>,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxCommandResult, BoxError>> {
        let action = match &command {
            adam_definitions::sandbox::SandboxCredentialControlCommand::Probe => "probe",
            adam_definitions::sandbox::SandboxCredentialControlCommand::Acquire { .. } => "acquire",
            adam_definitions::sandbox::SandboxCredentialControlCommand::BeginRelease { .. } => {
                "begin-release"
            }
            adam_definitions::sandbox::SandboxCredentialControlCommand::FinishRelease {
                ..
            } => "finish-release",
        };
        tracing::debug!(action, "sandbox native credential control");
        self.session.run_credential_control(command, abort)
    }

    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        self.session.current_base_network_policy()
    }

    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<
        '_,
        Result<
            Option<Box<dyn adam_definitions::sandbox::SandboxCredentialCommandSession>>,
            BoxError,
        >,
    > {
        self.session.open_credential_command_session()
    }

    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        self.session.command_uid()
    }

    fn supports_ephemeral_credential_overlays(&self) -> bool {
        self.session.supports_ephemeral_credential_overlays()
    }
    fn install_credential_overlay(
        &self,
        overlay: adam_definitions::sandbox::SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if !self.supports_ephemeral_credential_overlays() {
            return Box::pin(async {
                Err("This sandbox does not support ephemeral credential overlays.".into())
            });
        }
        self.session.install_credential_overlay(overlay)
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease_id: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        if !self.supports_ephemeral_credential_overlays() {
            return Box::pin(async {
                Err("This sandbox does not support ephemeral credential overlays.".into())
            });
        }
        self.session.remove_credential_overlay(owner, lease_id)
    }

    fn supports_conditional_header_transforms(&self) -> bool {
        self.session.supports_conditional_header_transforms()
    }

    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<
        '_,
        Result<Option<Box<dyn adam_definitions::sandbox::SandboxOperationLease>>, BoxError>,
    > {
        self.session.acquire_operation_lease()
    }

    fn filesystem(
        &self,
    ) -> Option<Arc<dyn adam_definitions::sandbox_filesystem::SandboxFileSystem>> {
        self.session
            .filesystem()
            .map(|inner| crate::pi_remote_ops::logging::wrap(inner, self.log.clone()))
    }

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
        if let Err(error) =
            policy.ensure_conditional_header_support(self.supports_conditional_header_transforms())
        {
            return Box::pin(async move { Err(error) });
        }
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
    let json = serde_json::to_value(policy)
        .map(|value| redact_policy_headers(&value))
        .and_then(|value| serde_json::to_string(&value))
        .unwrap_or_else(|_| "<unserializable>".to_string());
    truncate_one_line(&json)
}

fn redact_policy_headers(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;

    // Credentials can use arbitrary header names, and matching headers can contain lease tokens.
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, value)| {
                    let redacted = if key == "headers" {
                        match value {
                            Value::Object(headers) => Value::Object(
                                headers
                                    .keys()
                                    .map(|name| (name.clone(), Value::String("[redacted]".into())))
                                    .collect(),
                            ),
                            _ => Value::String("[redacted]".into()),
                        }
                    } else {
                        redact_policy_headers(value)
                    };
                    (key.clone(), redacted)
                })
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.iter().map(redact_policy_headers).collect()),
        value => value.clone(),
    }
}

pub(crate) fn truncate_one_line(value: &str) -> String {
    let single_line: String = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.chars().count() <= MAX_LOG_VALUE_LENGTH {
        return single_line;
    }
    let truncated: String = single_line.chars().take(MAX_LOG_VALUE_LENGTH - 1).collect();
    format!("{truncated}…")
}

/// Ports eve `execution/sandbox/logging-session.test.ts`'s
/// `describe("createLoggingSandboxSession")`: "logs preparation commands and file operations
/// without logging contents" (adam: "bootstrap", its own internal naming for the same hook —
/// HANDOFF pins wire names, not internal identifiers), "wraps the original session when no
/// logger is provided", "fails preparation when a run command exits with code 1", and
/// "truncates preparation failure stdout and stderr" (scaled to [`MAX_DIAGNOSTIC_LINES`] rather
/// than eve's `MAX_OUTPUT_LINES` since adam-sandbox cannot depend on adam-tools's truncation
/// budget). Network policy diagnostics preserve header names but withhold their values.
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use adam_definitions::sandbox::{
        DomainRule, HeaderTransform, InternalSandboxSession, NetworkPolicyPreset, SandboxProcess,
    };
    use futures::StreamExt;

    use super::*;
    use crate::session_builder::build_sandbox_session;

    struct FakePrimitives {
        exit_code: i32,
        stdout: String,
        stderr: String,
        policies: Arc<parking_lot::Mutex<Vec<SandboxNetworkPolicy>>>,
    }

    impl FakePrimitives {
        fn success() -> Self {
            Self {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
                policies: Default::default(),
            }
        }

        fn failure(exit_code: i32, stdout: impl Into<String>, stderr: impl Into<String>) -> Self {
            Self {
                exit_code,
                stdout: stdout.into(),
                stderr: stderr.into(),
                policies: Default::default(),
            }
        }
    }

    impl InternalSandboxSession for FakePrimitives {
        fn current_base_network_policy(
            &self,
        ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
            let policy = self.policies.lock().last().cloned();
            Box::pin(async move { Ok(policy) })
        }
        fn id(&self) -> &str {
            "s1"
        }
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            let process = FakeProcess {
                exit_code: self.exit_code,
                stdout: Bytes::from(self.stdout.clone()),
                stderr: Bytes::from(self.stderr.clone()),
            };
            Box::pin(async move { Ok(Box::new(process) as Box<dyn SandboxProcess>) })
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
            policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.policies.lock().push(policy);
            Box::pin(async { Ok(()) })
        }
    }

    struct FakeProcess {
        exit_code: i32,
        stdout: Bytes,
        stderr: Bytes,
    }
    impl SandboxProcess for FakeProcess {
        fn stdout(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::iter(vec![Ok(self.stdout.clone())]).boxed()
        }
        fn stderr(&self) -> BoxStream<'_, Result<Bytes, BoxError>> {
            futures::stream::iter(vec![Ok(self.stderr.clone())]).boxed()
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
    async fn current_base_snapshot_forwards_legacy_headers_without_logging_them() {
        let policy: SandboxNetworkPolicy =
            serde_json::from_value(serde_json::json!({"allow":{"github.com":[{
                "transform":[{"headers":{"Authorization":"synthetic-legacy-secret"}}]
            }]}}))
            .unwrap();
        let primitives = FakePrimitives::success();
        primitives.policies.lock().push(policy.clone());
        let messages = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let emitted = messages.clone();
        let session = create_logging_sandbox_session(
            build_sandbox_session(Arc::new(primitives)),
            Some(Arc::new(move |message| {
                emitted.lock().push(message.to_string())
            })),
        );
        assert_eq!(
            session.current_base_network_policy().await.unwrap(),
            Some(policy)
        );
        assert!(
            messages.lock().is_empty(),
            "a confidential read must remain unlogged"
        );
    }

    #[tokio::test]
    async fn logs_bootstrap_commands_and_file_operations_without_logging_contents() {
        let session = build_sandbox_session(Arc::new(FakePrimitives::success()));
        let messages = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let messages2 = messages.clone();
        let logging = create_logging_sandbox_session(
            session,
            Some(Arc::new(move |m: &str| {
                messages2.lock().push(m.to_string())
            })),
        );

        logging
            .run(SandboxRunOptions::shell("echo secret-value"))
            .await
            .unwrap();
        logging
            .write_text_file("/workspace/config.txt", "do-not-log".to_string())
            .await
            .unwrap();
        logging
            .write_binary_file("asset.bin", Bytes::from_static(&[1, 2, 3]))
            .await
            .unwrap();
        logging
            .remove_path(SandboxRemovePathOptions {
                path: "old.txt".to_string(),
                ..Default::default()
            })
            .await
            .unwrap();

        assert_eq!(
            messages.lock().clone(),
            vec![
                "bootstrap run: echo secret-value".to_string(),
                "bootstrap write text file: /workspace/config.txt (10 chars)".to_string(),
                "bootstrap write binary file: asset.bin (3 bytes)".to_string(),
                "bootstrap remove path: old.txt".to_string(),
            ]
        );
        assert!(!messages.lock().join("\n").contains("do-not-log"));
    }

    #[tokio::test]
    async fn redacts_policy_header_values_without_changing_the_applied_policy() {
        let primitives = FakePrimitives::success();
        let applied = primitives.policies.clone();
        let session = build_sandbox_session(Arc::new(primitives));
        let messages = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let captured = messages.clone();
        let logging = create_logging_sandbox_session(
            session,
            Some(Arc::new(move |message| {
                captured.lock().push(message.to_string())
            })),
        );
        let secrets = [
            "Basic fixture-authorization-secret".to_string(),
            "fixture-cookie-secret".to_string(),
            format!("large-secret-marker-{}", "x".repeat(8192)),
        ];
        let policy = SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([(
                "api.example.test".into(),
                vec![DomainRule {
                    match_: None,
                    transform: Some(vec![HeaderTransform {
                        headers: BTreeMap::from([
                            ("Authorization".into(), secrets[0].clone()),
                            ("Cookie".into(), secrets[1].clone()),
                            ("X-Arbitrary".into(), secrets[2].clone()),
                        ]),
                    }]),
                }],
            )]),
        };
        logging.set_network_policy(policy.clone()).await.unwrap();
        let preset = SandboxNetworkPolicy::Preset(NetworkPolicyPreset::AllowAll);
        logging.set_network_policy(preset.clone()).await.unwrap();

        assert_eq!(*applied.lock(), vec![policy, preset]);
        let messages = messages.lock();
        let log = messages.join("\n");
        for secret in &secrets {
            assert!(!log.contains(secret));
        }
        assert!(!log.contains("large-secret-marker"));
        assert!(log.contains("api.example.test"));
        let logged: serde_json::Value = serde_json::from_str(
            messages[0]
                .strip_prefix("bootstrap set network policy: ")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            logged["allow"]["api.example.test"][0]["transform"][0]["headers"],
            serde_json::json!({
                "Authorization":"[redacted]", "Cookie":"[redacted]", "X-Arbitrary":"[redacted]"
            })
        );
        assert_eq!(messages[1], "bootstrap set network policy: \"allow-all\"");
    }

    #[test]
    fn redacts_nested_match_headers_and_keeps_logs_bounded() {
        let policy = serde_json::json!({"allow":{"api.example.test":[{
            "match":{"headers":{"Authorization":{"equals":"placeholder-secret"}}},
            "transform":[{"headers":{"Authorization":"Bearer broker-secret"}}]
        }]}});
        let logged = redact_policy_headers(&policy);
        assert_eq!(
            logged["allow"]["api.example.test"][0]["match"]["headers"]["Authorization"],
            "[redacted]"
        );
        assert!(!logged.to_string().contains("secret"));
        assert_eq!(
            policy["allow"]["api.example.test"][0]["match"]["headers"]["Authorization"]["equals"],
            "placeholder-secret"
        );
        let long = SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([(
                "api.example.test".into(),
                (0..100)
                    .map(|_| DomainRule {
                        match_: None,
                        transform: Some(vec![HeaderTransform {
                            headers: BTreeMap::from([("X-Key".into(), "not-for-logs".into())]),
                        }]),
                    })
                    .collect(),
            )]),
        };
        let diagnostic = format_network_policy(&long);
        assert_eq!(diagnostic.chars().count(), MAX_LOG_VALUE_LENGTH);
        assert!(diagnostic.ends_with('…'));
        assert!(!diagnostic.contains("not-for-logs"));
    }

    #[tokio::test]
    async fn wraps_the_original_session_when_no_logger_is_provided() {
        let session = build_sandbox_session(Arc::new(FakePrimitives::success()));
        let wrapped = create_logging_sandbox_session(session.clone(), None);
        assert!(!Arc::ptr_eq(&session, &wrapped));
    }

    #[tokio::test]
    async fn fails_run_on_bootstrap_failure_exit_code() {
        let session = build_sandbox_session(Arc::new(FakePrimitives::failure(
            1,
            "installing package\n",
            "install failed\nmissing package\n",
        )));
        let logging = create_logging_sandbox_session(session, None);

        let error = logging
            .run(SandboxRunOptions::shell("pnpm install --frozen-lockfile"))
            .await
            .unwrap_err();

        assert_eq!(
            error.to_string(),
            [
                "Sandbox bootstrap failed because sandbox.run command exited with code 1:",
                "pnpm install --frozen-lockfile",
                "",
                "stdout:",
                "installing package\n",
                "",
                "stderr:",
                "install failed\nmissing package\n",
            ]
            .join("\n")
        );
    }

    #[tokio::test]
    async fn truncates_bootstrap_failure_stdout_and_stderr() {
        let stdout = (1..=MAX_DIAGNOSTIC_LINES + 2)
            .map(|i| format!("stdout {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let stderr = (1..=MAX_DIAGNOSTIC_LINES + 3)
            .map(|i| format!("stderr {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let session = build_sandbox_session(Arc::new(FakePrimitives::failure(1, stdout, stderr)));
        let logging = create_logging_sandbox_session(session, None);

        let error = logging
            .run(SandboxRunOptions::shell("python -m pip install packages"))
            .await
            .unwrap_err();
        let message = error.to_string();

        assert!(message.contains(&format!(
            "[stdout truncated: showing last {MAX_DIAGNOSTIC_LINES} of {} lines]",
            MAX_DIAGNOSTIC_LINES + 2
        )));
        assert!(message.contains("stdout 3"));
        assert!(message.contains(&format!("stdout {}", MAX_DIAGNOSTIC_LINES + 2)));
        assert!(!message.contains("stdout 1\n"));
        assert!(message.contains(&format!(
            "[stderr truncated: showing last {MAX_DIAGNOSTIC_LINES} of {} lines]",
            MAX_DIAGNOSTIC_LINES + 3
        )));
        assert!(message.contains("stderr 4"));
        assert!(message.contains(&format!("stderr {}", MAX_DIAGNOSTIC_LINES + 3)));
        assert!(!message.contains("stderr 1\n"));
    }

    #[test]
    fn truncates_long_single_line_values() {
        let long = "x".repeat(300);
        let truncated = truncate_one_line(&long);
        assert_eq!(truncated.chars().count(), MAX_LOG_VALUE_LENGTH);
        assert!(truncated.ends_with('…'));
    }
}
