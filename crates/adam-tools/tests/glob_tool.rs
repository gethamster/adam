//! 1:1 port of eve's `packages/eve/test/glob-tool.test.ts` (`executeGlobOnSandbox`).
//!
//! eve's fake `SandboxAccess` answers the `$HOME` and ripgrep probes itself and hands every other
//! command to a per-test handler; here the shared [`common::FakeSandbox`] does the same, with the
//! glob command's canned response registered by prefix (`rg ` or `find `) and the issued command
//! read back from its command log. Each test uses a distinct sandbox id so the per-session
//! ripgrep probe cache does not leak across tests. No case is adapted.

mod common;

use std::sync::Arc;

use adam_tools::tools::{GlobInput, GlobResult, execute_glob_on_sandbox};
use common::FakeSandbox;

/// A fake sandbox whose ripgrep probe succeeds unless `ripgrep` is false (eve's
/// `probeExitCode: 127`), answering the glob command with the given result.
fn sandbox(
    id: &str,
    ripgrep: bool,
    exit_code: i32,
    stdout: &str,
    stderr: &str,
) -> Arc<FakeSandbox> {
    let sandbox = Arc::new(FakeSandbox {
        id: format!("test-glob-sandbox-{id}"),
        home: Some("/home/agent".into()),
        ripgrep,
        ..Default::default()
    });
    let prefix = if ripgrep { "rg " } else { "find " };
    sandbox.respond(prefix, exit_code, stdout, stderr)
}

fn input(pattern: &str) -> GlobInput {
    GlobInput {
        limit: None,
        path: None,
        pattern: pattern.into(),
    }
}

fn at(pattern: &str, path: &str) -> GlobInput {
    GlobInput {
        path: Some(path.into()),
        ..input(pattern)
    }
}

fn limited(pattern: &str, limit: u64) -> GlobInput {
    GlobInput {
        limit: Some(limit),
        ..input(pattern)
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

async fn glob(sandbox: &Arc<FakeSandbox>, input: GlobInput) -> GlobResult {
    execute_glob_on_sandbox(&**sandbox, &input)
        .await
        .expect("glob succeeds")
}

async fn glob_err(sandbox: &Arc<FakeSandbox>, input: GlobInput) -> String {
    execute_glob_on_sandbox(&**sandbox, &input)
        .await
        .expect_err("glob fails")
        .to_string()
}

fn files(count: usize) -> String {
    let lines: Vec<String> = (0..count)
        .map(|i| format!("/workspace/file{i}.ts"))
        .collect();
    format!("{}\n", lines.join("\n"))
}

// Default behavior

#[tokio::test]
async fn uses_workspace_as_default_path_when_path_omitted() {
    let sandbox = sandbox("default", true, 0, "/workspace/foo.ts\n", "");
    let result = glob(&sandbox, input("**/*.ts")).await;
    assert!(captured(&sandbox).contains("/workspace"));
    assert_eq!(result.path, "/workspace");
    assert_eq!(result.count, 1);
    assert!(result.content.contains("/workspace/foo.ts"));
}

#[tokio::test]
async fn passes_explicit_absolute_path_through() {
    let sandbox = sandbox("absolute", true, 0, "/workspace/src/foo.ts\n", "");
    let result = glob(&sandbox, at("*.ts", "/workspace/src")).await;
    assert!(captured(&sandbox).contains("/workspace/src"));
    assert_eq!(result.path, "/workspace/src");
}

// Path validation

#[tokio::test]
async fn rejects_relative_paths() {
    let sandbox = sandbox("relative", true, 0, "", "");
    let error = glob_err(&sandbox, at("*.ts", "src")).await;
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
        "/home/agent/.agents/skills/research/SKILL.md\n",
        "",
    );
    let result = glob(&sandbox, at("**/*.md", "$HOME/.agents/skills/research")).await;
    assert!(captured(&sandbox).contains("'/home/agent/.agents/skills/research'"));
    assert_eq!(result.path, "/home/agent/.agents/skills/research");
}

// Empty results

#[tokio::test]
async fn returns_no_files_found_when_rg_returns_empty_output() {
    let sandbox = sandbox("empty", true, 1, "", "");
    let result = glob(&sandbox, input("**/*.xyz")).await;
    assert_eq!(result.content, "No files found");
    assert_eq!(result.count, 0);
    assert!(!result.truncated);
}

// Parsing

#[tokio::test]
async fn parses_multiple_file_paths_from_rg_stdout() {
    let sandbox = sandbox(
        "parse",
        true,
        0,
        "/workspace/a.ts\n/workspace/b.ts\n/workspace/c.ts\n",
        "",
    );
    let result = glob(&sandbox, input("**/*.ts")).await;
    assert_eq!(result.count, 3);
    for path in ["/workspace/a.ts", "/workspace/b.ts", "/workspace/c.ts"] {
        assert!(result.content.contains(path));
    }
    assert!(!result.truncated);
}

// Limit and truncation

#[tokio::test]
async fn truncates_when_result_count_exceeds_limit() {
    let sandbox = sandbox("truncate", true, 0, &files(6), "");
    let result = glob(&sandbox, limited("**/*.ts", 5)).await;
    assert_eq!(result.count, 5);
    assert!(result.truncated);
    assert!(result.content.contains("Results truncated"));
    assert!(!result.content.contains("/workspace/file5.ts"));
}

#[tokio::test]
async fn default_limit_is_100() {
    let sandbox = sandbox("default-limit", true, 0, &files(101), "");
    let result = glob(&sandbox, input("**/*.ts")).await;
    assert_eq!(result.count, 100);
    assert!(result.truncated);
}

#[tokio::test]
async fn respects_explicit_limit() {
    let sandbox = sandbox("explicit-limit", true, 0, &files(60), "");
    let result = glob(&sandbox, limited("**/*.ts", 50)).await;
    assert_eq!(result.count, 50);
    assert!(result.truncated);
}

#[tokio::test]
async fn hard_caps_limit_at_1000() {
    let sandbox = sandbox("hard-cap", true, 0, &files(1100), "");
    let result = glob(&sandbox, limited("**/*.ts", 5000)).await;
    // Short filenames stay well under the 50 KiB byte cap so the 1000-file hard cap takes effect.
    assert_eq!(result.count, 1000);
    assert!(result.truncated);
}

#[tokio::test]
async fn does_not_pipe_to_head_which_would_mask_rg_s_exit_code() {
    let sandbox = sandbox("no-head", true, 0, "", "");
    glob(&sandbox, input("**/*.ts")).await;
    let command = captured(&sandbox);
    assert!(!command.contains("head"), "{command}");
    assert!(!command.contains('|'), "{command}");
}

// Shell quoting

#[tokio::test]
async fn shell_quotes_patterns_with_special_characters() {
    let sandbox = sandbox("quote-pattern", true, 0, "", "");
    glob(&sandbox, input("**/*.{ts,tsx}")).await;
    assert!(captured(&sandbox).contains("'**/*.{ts,tsx}'"));
}

#[tokio::test]
async fn shell_quotes_paths_with_spaces() {
    let sandbox = sandbox("quote-path", true, 0, "", "");
    glob(&sandbox, at("*.ts", "/workspace/my project")).await;
    assert!(captured(&sandbox).contains("'/workspace/my project'"));
}

// Path normalization

#[tokio::test]
async fn normalizes_paths_with_dot_segments() {
    let sandbox = sandbox("dot-segments", true, 0, "/workspace/src/foo.ts\n", "");
    let result = glob(&sandbox, at("*.ts", "/workspace/./src")).await;
    assert_eq!(result.path, "/workspace/src");
}

// Workspace path invariant

#[tokio::test]
async fn passes_the_logical_workspace_path_directly_into_the_rg_command() {
    let sandbox = sandbox("logical-path", true, 0, "", "");
    glob(&sandbox, input("**/*.ts")).await;
    let command = captured(&sandbox);
    assert!(command.ends_with("'/workspace'"), "{command}");
}

#[tokio::test]
async fn preserves_workspace_rooted_output_paths_exactly_as_emitted() {
    let sandbox = sandbox(
        "rooted-output",
        true,
        0,
        "/workspace/src/a.ts\n/workspace/src/b.ts\n",
        "",
    );
    let result = glob(&sandbox, input("**/*.ts")).await;
    assert_eq!(result.count, 2);
    assert!(result.content.contains("/workspace/src/a.ts"));
    assert!(result.content.contains("/workspace/src/b.ts"));
}

// Error handling: sandbox-level failures surface as errors, never as "No files found".

#[tokio::test]
async fn falls_back_to_posix_find_when_the_probe_reports_rg_is_not_installed() {
    let sandbox = sandbox("posix", false, 0, "/workspace/foo.ts\n", "");
    let result = glob(&sandbox, input("**/*.ts")).await;
    let command = captured(&sandbox);
    assert!(command.starts_with("find "), "{command}");
    assert!(!command.starts_with("rg"), "{command}");
    assert_eq!(result.count, 1);
}

#[tokio::test]
async fn throws_when_ripgrep_reports_a_runtime_error_exit_2() {
    let sandbox = sandbox("exit-2", true, 2, "", "rg: IO error\n");
    let error = glob_err(&sandbox, input("**/*.ts")).await;
    assert!(error.contains("glob failed (exit 2)"), "{error}");
    assert!(error.contains("IO error"), "{error}");
}

#[tokio::test]
async fn throws_when_ripgrep_exits_1_with_an_error_message() {
    let sandbox = sandbox(
        "exit-1-stderr",
        true,
        1,
        "",
        "rg: unrecognized option '--'\n",
    );
    let error = glob_err(&sandbox, input("**/*.ts")).await;
    assert!(error.contains("glob failed (exit 1)"), "{error}");
    assert!(error.contains("unrecognized option"), "{error}");
}

#[tokio::test]
async fn treats_exit_1_as_legitimate_no_files() {
    let sandbox = sandbox("exit-1", true, 1, "", "");
    let result = glob(&sandbox, input("**/*.xyz")).await;
    assert_eq!(result.content, "No files found");
    assert_eq!(result.count, 0);
    assert!(!result.truncated);
}
