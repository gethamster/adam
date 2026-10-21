//! 1:1 port of eve's `packages/eve/test/grep-tool.test.ts` (`executeGrepOnSandbox`).
//!
//! eve's fake `SandboxAccess` answers the `$HOME` and ripgrep probes itself and hands every other
//! command to a per-test handler; here the shared [`common::FakeSandbox`] does the same, with the
//! grep command's canned response registered by prefix and the issued command read back from
//! its command log. Each test uses a distinct sandbox id so the per-session ripgrep probe cache
//! does not leak across tests (eve uses a fresh UUID per fake session). No case is adapted.

mod common;

use std::sync::Arc;

use adam_tools::tools::{GrepInput, GrepResult, execute_grep_on_sandbox};
use common::FakeSandbox;

/// A fake sandbox whose ripgrep probe succeeds (`probeExitCode: 0` in eve) unless `ripgrep` is
/// false (eve's `probeExitCode: 127`), answering the grep command with the given result.
fn sandbox(
    id: &str,
    ripgrep: bool,
    exit_code: i32,
    stdout: &str,
    stderr: &str,
) -> Arc<FakeSandbox> {
    let sandbox = Arc::new(FakeSandbox {
        id: format!("test-grep-sandbox-{id}"),
        home: Some("/home/agent".into()),
        ripgrep,
        ..Default::default()
    });
    let prefix = if ripgrep { "rg " } else { "grep " };
    sandbox.respond(prefix, exit_code, stdout, stderr)
}

fn input(pattern: &str) -> GrepInput {
    GrepInput {
        pattern: pattern.into(),
        ..Default::default()
    }
}

/// The last non-probe command the sandbox ran (eve's `capturedCommand`).
fn captured(sandbox: &FakeSandbox) -> String {
    sandbox
        .commands
        .lock()
        .iter()
        .rfind(|c| !c.starts_with("command -v rg") && !c.starts_with("printf '%s\\n' \"$HOME\""))
        .cloned()
        .unwrap_or_default()
}

async fn grep(sandbox: &Arc<FakeSandbox>, input: GrepInput) -> GrepResult {
    execute_grep_on_sandbox(&**sandbox, &input)
        .await
        .expect("grep succeeds")
}

async fn grep_err(sandbox: &Arc<FakeSandbox>, input: GrepInput) -> String {
    execute_grep_on_sandbox(&**sandbox, &input)
        .await
        .expect_err("grep fails")
        .to_string()
}

/// Runs a no-match grep and returns the command it issued.
async fn command_for(id: &str, input: GrepInput) -> String {
    let sandbox = sandbox(id, true, 1, "", "");
    grep(&sandbox, input).await;
    captured(&sandbox)
}

#[tokio::test]
async fn uses_workspace_as_default_path_when_path_omitted() {
    let sandbox = sandbox(
        "default-path",
        true,
        0,
        "/workspace/foo.ts:10:const x = 1;\n",
        "",
    );
    let result = grep(&sandbox, input("const x")).await;
    assert!(captured(&sandbox).contains("/workspace"));
    assert_eq!(result.path, "/workspace");
    assert_eq!(result.match_count, 1);
}

#[tokio::test]
async fn passes_explicit_absolute_path_through() {
    let sandbox = sandbox("absolute", true, 0, "/workspace/src/foo.ts:1:match\n", "");
    grep(
        &sandbox,
        GrepInput {
            path: Some("/workspace/src".into()),
            ..input("match")
        },
    )
    .await;
    assert!(captured(&sandbox).contains("/workspace/src"));
}

#[tokio::test]
async fn rejects_relative_paths() {
    let sandbox = sandbox("relative", true, 0, "", "");
    let error = grep_err(
        &sandbox,
        GrepInput {
            path: Some("src".into()),
            ..input("foo")
        },
    )
    .await;
    assert!(
        error.contains("filePath must be an absolute path"),
        "{error}"
    );
}

#[tokio::test]
async fn expands_a_leading_home_before_searching() {
    let sandbox = sandbox(
        "home",
        true,
        0,
        "/home/agent/.agents/skills/research/SKILL.md:1:Research\n",
        "",
    );
    let result = grep(
        &sandbox,
        GrepInput {
            path: Some("$HOME/.agents/skills/research".into()),
            ..input("Research")
        },
    )
    .await;
    assert!(captured(&sandbox).contains("'/home/agent/.agents/skills/research'"));
    assert_eq!(result.path, "/home/agent/.agents/skills/research");
}

#[tokio::test]
async fn returns_no_matches_found_for_empty_output() {
    let sandbox = sandbox("empty", true, 1, "", "");
    let result = grep(&sandbox, input("nonexistent")).await;
    assert_eq!(result.content, "No matches found");
    assert_eq!(result.match_count, 0);
    assert!(!result.truncated);
}

#[tokio::test]
async fn parses_match_lines_correctly_and_counts_matches() {
    let stdout = [
        "/workspace/foo.ts:10:const x = 1;",
        "/workspace/foo.ts:20:const y = 2;",
        "/workspace/bar.ts:5:const z = 3;",
        "",
    ]
    .join("\n");
    let sandbox = sandbox("parse", true, 0, &stdout, "");
    let result = grep(&sandbox, input("const")).await;
    assert_eq!(result.match_count, 3);
    assert!(result.content.contains("/workspace/foo.ts:10:const x = 1;"));
    assert!(result.content.contains("/workspace/bar.ts:5:const z = 3;"));
    assert!(!result.truncated);
}

#[tokio::test]
async fn preserves_interior_blank_lines_while_dropping_the_trailing_split_line() {
    let stdout = [
        "/workspace/foo.ts:10:const x = 1;",
        "",
        "/workspace/foo.ts:12:const y = 2;",
        "",
    ]
    .join("\n");
    let sandbox = sandbox("blank-lines", true, 0, &stdout, "");
    let result = grep(
        &sandbox,
        GrepInput {
            context: Some(1),
            ..input("const")
        },
    )
    .await;
    assert_eq!(result.match_count, 2);
    assert_eq!(
        result.content,
        "/workspace/foo.ts:10:const x = 1;\n\n/workspace/foo.ts:12:const y = 2;"
    );
}

#[tokio::test]
async fn adds_ignore_case_flag_when_ignore_case_is_true() {
    let command = command_for(
        "ignore-case",
        GrepInput {
            ignore_case: Some(true),
            ..input("foo")
        },
    )
    .await;
    assert!(command.contains("--ignore-case"), "{command}");
}

#[tokio::test]
async fn adds_fixed_strings_flag_when_literal_is_true() {
    let command = command_for(
        "literal",
        GrepInput {
            literal: Some(true),
            ..input("foo.bar")
        },
    )
    .await;
    assert!(command.contains("--fixed-strings"), "{command}");
}

#[tokio::test]
async fn adds_glob_filter_when_glob_is_provided() {
    let command = command_for(
        "glob",
        GrepInput {
            glob: Some("*.ts".into()),
            ..input("foo")
        },
    )
    .await;
    assert!(command.contains("--glob '*.ts'"), "{command}");
}

#[tokio::test]
async fn adds_context_flag_when_context_gt_0() {
    let command = command_for(
        "context",
        GrepInput {
            context: Some(3),
            ..input("foo")
        },
    )
    .await;
    assert!(command.contains("--context 3"), "{command}");
}

#[tokio::test]
async fn does_not_add_context_flag_when_context_is_0() {
    let command = command_for(
        "context-zero",
        GrepInput {
            context: Some(0),
            ..input("foo")
        },
    )
    .await;
    assert!(!command.contains("--context"), "{command}");
}

#[tokio::test]
async fn truncates_lines_longer_than_2000_characters() {
    let long_line = format!("/workspace/foo.ts:1:{}", "x".repeat(3000));
    let sandbox = sandbox("long-line", true, 0, &format!("{long_line}\n"), "");
    let result = grep(&sandbox, input("x")).await;
    assert!(result.content.contains("[truncated]"));
    let first_line = result.content.split('\n').next().unwrap_or("");
    assert!(first_line.len() < 3000);
}

#[tokio::test]
async fn caps_output_at_50_kib() {
    let lines: Vec<String> = (0..2000)
        .map(|i| {
            format!(
                "/workspace/file.ts:{}:{}",
                i + 1,
                "match content ".repeat(5)
            )
        })
        .collect();
    let stdout = format!("{}\n", lines.join("\n"));
    let sandbox = sandbox("byte-cap", true, 0, &stdout, "");
    let result = grep(
        &sandbox,
        GrepInput {
            limit: Some(1000),
            ..input("match")
        },
    )
    .await;
    assert!(result.truncated);
    assert!(result.content.len() <= 55 * 1024);
}

#[tokio::test]
async fn default_limit_is_100() {
    let command = command_for("default-limit", input("foo")).await;
    assert!(command.contains("--max-count 100"), "{command}");
}

#[tokio::test]
async fn respects_explicit_limit() {
    let command = command_for(
        "explicit-limit",
        GrepInput {
            limit: Some(50),
            ..input("foo")
        },
    )
    .await;
    assert!(command.contains("--max-count 50"), "{command}");
}

#[tokio::test]
async fn hard_caps_limit_at_1000() {
    let command = command_for(
        "hard-cap",
        GrepInput {
            limit: Some(5000),
            ..input("foo")
        },
    )
    .await;
    assert!(command.contains("--max-count 1000"), "{command}");
}

#[tokio::test]
async fn shell_quotes_patterns_with_regex_special_characters() {
    let command = command_for("quote-pattern", input("log.*Error")).await;
    assert!(command.contains("'log.*Error'"), "{command}");
}

#[tokio::test]
async fn shell_quotes_glob_filters() {
    let command = command_for(
        "quote-glob",
        GrepInput {
            glob: Some("*.{ts,tsx}".into()),
            ..input("foo")
        },
    )
    .await;
    assert!(command.contains("'*.{ts,tsx}'"), "{command}");
}

#[tokio::test]
async fn normalizes_paths_with_dot_segments() {
    let sandbox = sandbox(
        "dot-segments",
        true,
        0,
        "/workspace/src/foo.ts:1:match\n",
        "",
    );
    let result = grep(
        &sandbox,
        GrepInput {
            path: Some("/workspace/./src".into()),
            ..input("match")
        },
    )
    .await;
    assert_eq!(result.path, "/workspace/src");
}

#[tokio::test]
async fn appends_truncation_notice_when_match_limit_reached() {
    let lines: Vec<String> = (0..5)
        .map(|i| format!("/workspace/file.ts:{}:match", i + 1))
        .collect();
    let sandbox = sandbox(
        "limit-notice",
        true,
        0,
        &format!("{}\n", lines.join("\n")),
        "",
    );
    let result = grep(
        &sandbox,
        GrepInput {
            limit: Some(5),
            ..input("match")
        },
    )
    .await;
    assert!(result.truncated);
    assert!(result.content.contains("Match limit reached"));
}

#[tokio::test]
async fn passes_the_logical_workspace_path_directly_into_the_rg_command() {
    let command = command_for("logical-path", input("foo")).await;
    assert!(command.ends_with("'/workspace'"), "{command}");
}

#[tokio::test]
async fn preserves_workspace_rooted_output_paths_exactly_as_emitted() {
    let stdout = [
        "/workspace/src/foo.ts:10:const x = 1;",
        "/workspace/src/bar.ts:5:const y = 2;",
        "",
    ]
    .join("\n");
    let sandbox = sandbox("rooted-output", true, 0, &stdout, "");
    let result = grep(&sandbox, input("const")).await;
    assert_eq!(result.match_count, 2);
    assert!(
        result
            .content
            .contains("/workspace/src/foo.ts:10:const x = 1;")
    );
    assert!(
        result
            .content
            .contains("/workspace/src/bar.ts:5:const y = 2;")
    );
}

#[tokio::test]
async fn falls_back_to_posix_grep_when_the_probe_reports_rg_is_not_installed() {
    let sandbox = sandbox("posix", false, 0, "/workspace/foo.ts:10:match\n", "");
    let result = grep(&sandbox, input("foo")).await;
    let command = captured(&sandbox);
    assert!(command.starts_with("grep -r -n"), "{command}");
    assert!(!command.starts_with("rg "), "{command}");
    assert_eq!(result.match_count, 1);
}

#[tokio::test]
async fn throws_when_the_underlying_grep_command_fails_exit_2() {
    let sandbox = sandbox("posix-exit-2", false, 2, "", "grep: IO error\n");
    let error = grep_err(&sandbox, input("foo")).await;
    assert!(error.contains("grep failed (exit 2)"), "{error}");
    assert!(error.contains("IO error"), "{error}");
}

#[tokio::test]
async fn throws_when_ripgrep_reports_a_runtime_error_exit_2() {
    let sandbox = sandbox("rg-exit-2", true, 2, "", "rg: regex parse error\n");
    let error = grep_err(&sandbox, input("[[[")).await;
    assert!(error.contains("grep failed (exit 2)"), "{error}");
    assert!(error.contains("regex parse error"), "{error}");
}

#[tokio::test]
async fn does_not_pass_no_messages_so_rg_errors_surface_on_stderr() {
    let command = command_for("no-messages", input("foo")).await;
    assert!(!command.contains("--no-messages"), "{command}");
}

#[tokio::test]
async fn throws_when_ripgrep_exits_1_with_an_error_message() {
    let sandbox = sandbox("rg-exit-1-stderr", true, 1, "", "rg: invalid option\n");
    let error = grep_err(&sandbox, input("needle")).await;
    assert!(error.contains("grep failed (exit 1)"), "{error}");
    assert!(error.contains("invalid option"), "{error}");
}

#[tokio::test]
async fn treats_exit_1_as_legitimate_no_matches() {
    let sandbox = sandbox("exit-1", true, 1, "", "");
    let result = grep(&sandbox, input("nonexistent")).await;
    assert_eq!(result.content, "No matches found");
    assert_eq!(result.match_count, 0);
}

// Pre-baseline AI a0f7700 regression scenarios, independent of the later PR ledger.
#[tokio::test]
async fn preserves_useful_matches_with_bounded_traversal_diagnostics() {
    let diagnostic = format!("grep: Permission denied: {}", "x".repeat(20_000));
    let sandbox = sandbox(
        "traversal-matches",
        false,
        2,
        "/workspace/match.txt:1:needle\n",
        &diagnostic,
    );
    let result = grep(&sandbox, input("needle")).await;
    assert_eq!(result.match_count, 1);
    assert!(result.content.contains("match.txt:1:needle"));
    let (_, diagnostic) = result.content.split_once('\n').unwrap();
    assert!(diagnostic.len() <= 8192);
    assert!(diagnostic.contains("Permission denied"));
}

#[tokio::test]
async fn stderr_without_matches_is_an_error_even_when_exit_status_is_zero() {
    let sandbox = sandbox("diagnostic-zero", true, 0, "", "rg: invalid option\n");
    let error = grep_err(&sandbox, input("needle")).await;
    assert!(error.contains("invalid option"));
}

#[tokio::test]
async fn does_not_accept_unexplained_sigpipe_before_a_real_output_fence() {
    let sandbox = sandbox(
        "unexpected-sigpipe",
        true,
        141,
        "/workspace/a:1:needle\n",
        "",
    );
    let error = grep_err(&sandbox, input("needle")).await;
    assert!(error.contains("141"));
}

#[tokio::test]
async fn accepts_sigpipe_only_after_the_actual_global_result_fence() {
    let sandbox = sandbox(
        "budget-sigpipe",
        true,
        141,
        "/workspace/a:1:needle\n/workspace/b:1:needle\n",
        "",
    );
    let result = grep(
        &sandbox,
        GrepInput {
            limit: Some(1),
            ..input("needle")
        },
    )
    .await;
    assert_eq!(result.match_count, 1);
    assert!(result.truncated);
    assert!(!result.content.contains("/workspace/b"));
}
