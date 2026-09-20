//! Publishes the collected assistant reply through the local Buzz CLI
//! (`eve-buzz-acp-adapter/src/publisher.ts`).

use std::collections::HashMap;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};

use crate::types::BuzzRoute;

const OUTPUT_LIMIT: usize = 64 * 1024;

/// The result of attempting to publish through the Buzz CLI, matching eve's `PublicationOutcome`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationOutcome {
    Delivered { event_id: String },
    NotDelivered { reason: String },
    Unknown { reason: String },
}

/// The `buzz` CLI argument vector for replying to `route` with content piped over stdin,
/// matching eve's `publicationArguments`.
pub fn publication_arguments(route: &BuzzRoute) -> Vec<String> {
    let mut args = vec![
        "messages".to_string(),
        "send".to_string(),
        "--channel".to_string(),
        route.channel_id.clone(),
        "--content".to_string(),
        "-".to_string(),
    ];
    if let Some(reply_to) = &route.reply_to {
        args.push("--reply-to".to_string());
        args.push(reply_to.clone());
    }
    args
}

/// Spawns a child process given a command, argument vector, and the exact environment it should
/// see (replacing, not merging with, the current process's own environment — matching eve's
/// `spawn(command, args, { env, stdio: ["pipe", "pipe", "pipe"] })`). An `/** @internal Test
/// seam. */` in eve's own words: [`publish_buzz_reply`] takes an optional override of this so
/// tests can answer without a real `buzz` binary on `PATH`.
pub type SpawnPublicationProcess =
    dyn Fn(&str, &[String], &HashMap<String, String>) -> std::io::Result<Child> + Send + Sync;

fn default_spawn(
    command: &str,
    args: &[String],
    environment: &HashMap<String, String>,
) -> std::io::Result<Child> {
    Command::new(command)
        .args(args)
        .env_clear()
        .envs(environment)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
}

/// Publishes `text` as the reply for `route` by spawning `buzz_cli`, feeding `text` over stdin,
/// and waiting up to `timeout` for it to exit with a parseable delivery response, matching eve's
/// `publishBuzzReply`.
pub async fn publish_buzz_reply(
    buzz_cli: &str,
    environment: &HashMap<String, String>,
    route: &BuzzRoute,
    text: &str,
    timeout: Duration,
) -> PublicationOutcome {
    publish_buzz_reply_with_spawn(buzz_cli, environment, route, text, timeout, &default_spawn).await
}

/// [`publish_buzz_reply`] with an injectable spawn function, for tests.
pub async fn publish_buzz_reply_with_spawn(
    buzz_cli: &str,
    environment: &HashMap<String, String>,
    route: &BuzzRoute,
    text: &str,
    timeout: Duration,
    spawn: &SpawnPublicationProcess,
) -> PublicationOutcome {
    let mut child = match spawn(buzz_cli, &publication_arguments(route), environment) {
        Ok(child) => child,
        Err(error) => {
            return PublicationOutcome::NotDelivered {
                reason: format!("Could not start buzz CLI: {error}"),
            };
        }
    };

    let mut stdin = child.stdin.take().expect("piped stdin");
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let text = text.to_string();

    let write_task = tokio::spawn(async move {
        let result = stdin.write_all(text.as_bytes()).await;
        let _ = stdin.shutdown().await;
        result
    });
    let read_stdout = tokio::spawn(async move { read_capped(&mut stdout).await });
    let read_stderr = tokio::spawn(async move { read_capped(&mut stderr).await });

    let wait_outcome = tokio::time::timeout(timeout, child.wait()).await;
    let (stdout_bytes, stdout_overflow) = read_stdout.await.unwrap_or((Vec::new(), false));
    let (stderr_bytes, _) = read_stderr.await.unwrap_or((Vec::new(), false));
    let input_error = write_task.await.ok().and_then(Result::err);

    match wait_outcome {
        Err(_) => {
            let _ = child.kill().await;
            PublicationOutcome::Unknown {
                reason: format!(
                    "buzz CLI timed out after {}ms; delivery could not be confirmed",
                    timeout.as_millis()
                ),
            }
        }
        Ok(Err(error)) => PublicationOutcome::Unknown {
            reason: format!("{error}; delivery could not be confirmed"),
        },
        Ok(Ok(status)) => {
            let stdout_text = String::from_utf8_lossy(&stdout_bytes).to_string();
            let response = if stdout_overflow {
                None
            } else {
                parse_publication_response(&stdout_text)
            };
            match response {
                Some(PublicationResponse::Accepted { event_id }) => {
                    PublicationOutcome::Delivered { event_id }
                }
                Some(PublicationResponse::Rejected) => PublicationOutcome::NotDelivered {
                    reason: "buzz rejected the message".to_string(),
                },
                None => {
                    let stderr_text = String::from_utf8_lossy(&stderr_bytes);
                    let detail = if !stderr_text.trim().is_empty() {
                        stderr_text.trim().to_string()
                    } else if let Some(error) = &input_error {
                        error.to_string()
                    } else {
                        format!("buzz CLI exited with {status}")
                    };
                    PublicationOutcome::Unknown {
                        reason: format!("{detail}; delivery could not be confirmed"),
                    }
                }
            }
        }
    }
}

async fn read_capped(reader: &mut (impl tokio::io::AsyncRead + Unpin)) -> (Vec<u8>, bool) {
    let mut buffer = Vec::new();
    let mut overflow = false;
    let mut chunk = [0u8; 8192];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => {
                let remaining = OUTPUT_LIMIT.saturating_sub(buffer.len());
                if n > remaining {
                    overflow = true;
                }
                let take = n.min(remaining);
                buffer.extend_from_slice(&chunk[..take]);
            }
            Err(_) => break,
        }
    }
    (buffer, overflow)
}

enum PublicationResponse {
    Accepted { event_id: String },
    Rejected,
}

/// Parses a `buzz messages send` stdout payload, accepting only an authoritative accepted (with a
/// well-formed event id) or rejected response, matching eve's `parsePublicationResponse`.
fn parse_publication_response(output: &str) -> Option<PublicationResponse> {
    let value: serde_json::Value = serde_json::from_str(output.trim()).ok()?;
    let object = value.as_object()?;
    match object.get("accepted") {
        Some(serde_json::Value::Bool(false)) => Some(PublicationResponse::Rejected),
        Some(serde_json::Value::Bool(true)) => {
            let event_id = object.get("event_id")?.as_str()?;
            if event_id.len() == 64 && event_id.chars().all(|c| c.is_ascii_hexdigit()) {
                Some(PublicationResponse::Accepted {
                    event_id: event_id.to_string(),
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Exposed for tests that need to distinguish "accepted" from "rejected" without going through
/// process spawning.
pub fn parse_publication_response_for_test(output: &str) -> Option<(bool, Option<String>)> {
    match parse_publication_response(output)? {
        PublicationResponse::Accepted { event_id } => Some((true, Some(event_id))),
        PublicationResponse::Rejected => Some((false, None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route() -> BuzzRoute {
        BuzzRoute {
            channel_id: "8bdf2680-5c6d-52e6-be27-8c688fb81262".to_string(),
            triggering_event_id: "a".repeat(64),
            reply_to: Some("a".repeat(64)),
        }
    }

    #[test]
    fn passes_content_over_stdin_and_preserves_the_selected_reply_anchor() {
        assert_eq!(
            publication_arguments(&route()),
            vec![
                "messages",
                "send",
                "--channel",
                "8bdf2680-5c6d-52e6-be27-8c688fb81262",
                "--content",
                "-",
                "--reply-to",
                &"a".repeat(64),
            ]
        );
    }

    #[test]
    fn omits_a_reply_anchor_for_a_top_level_message() {
        let mut r = route();
        r.reply_to = None;
        assert_eq!(
            publication_arguments(&r),
            vec![
                "messages",
                "send",
                "--channel",
                "8bdf2680-5c6d-52e6-be27-8c688fb81262",
                "--content",
                "-",
            ]
        );
    }

    #[test]
    fn accepts_only_an_authoritative_delivered_response() {
        let event_id = "a".repeat(64);
        let accepted = format!(r#"{{"accepted":true,"event_id":"{event_id}"}}"#);
        assert_eq!(
            parse_publication_response_for_test(&accepted),
            Some((true, Some(event_id)))
        );
        assert_eq!(
            parse_publication_response_for_test(r#"{"accepted":false}"#),
            Some((false, None))
        );
    }

    #[test]
    fn rejects_malformed_or_incomplete_delivery_responses() {
        assert_eq!(parse_publication_response_for_test("not json"), None);
        assert_eq!(
            parse_publication_response_for_test(r#"{"accepted":true}"#),
            None
        );
        assert_eq!(
            parse_publication_response_for_test(r#"{"accepted":true,"event_id":"not-an-event"}"#),
            None
        );
    }

    /// A spawn seam that ignores the requested command/args and instead runs a fixed shell
    /// script against a real `sh` — the closest Rust analog to eve's `EventEmitter`-based fake
    /// child process (Rust has no `tokio::process::Child` construction path outside a real
    /// spawn), matching eve's own `/** @internal Test seam. */ spawnProcess` pattern.
    fn responding_with(response_json: &'static str) -> Box<SpawnPublicationProcess> {
        Box::new(move |_command, _args, _environment| {
            Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "cat >/dev/null; printf %s {}",
                    shell_quote(response_json)
                ))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
        })
    }

    fn shell_quote(value: &str) -> String {
        format!("'{}'", value.replace('\'', "'\\''"))
    }

    #[tokio::test]
    async fn reports_delivery_only_when_the_buzz_process_confirms_acceptance() {
        let event_id = "a".repeat(64);
        let accepted_json = format!(r#"{{"accepted": true, "event_id": "{event_id}"}}"#);
        let spawn = responding_with(Box::leak(accepted_json.into_boxed_str()));
        let outcome = publish_buzz_reply_with_spawn(
            "buzz",
            &HashMap::new(),
            &route(),
            "hello",
            Duration::from_secs(5),
            &spawn,
        )
        .await;
        assert_eq!(outcome, PublicationOutcome::Delivered { event_id });

        let spawn = responding_with(r#"{"accepted": false}"#);
        let outcome = publish_buzz_reply_with_spawn(
            "buzz",
            &HashMap::new(),
            &route(),
            "hello",
            Duration::from_secs(5),
            &spawn,
        )
        .await;
        assert_eq!(
            outcome,
            PublicationOutcome::NotDelivered {
                reason: "buzz rejected the message".to_string()
            }
        );
    }

    #[tokio::test]
    async fn reports_not_delivered_when_the_buzz_cli_cannot_start() {
        let spawn: Box<SpawnPublicationProcess> = Box::new(|_command, _args, _environment| {
            Command::new("/nonexistent/buzz-cli-binary")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
        });
        let outcome = publish_buzz_reply_with_spawn(
            "buzz",
            &HashMap::new(),
            &route(),
            "hello",
            Duration::from_secs(5),
            &spawn,
        )
        .await;
        assert!(matches!(outcome, PublicationOutcome::NotDelivered { .. }));
    }
}
