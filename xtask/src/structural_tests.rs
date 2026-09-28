//! Port of eve's `internal/structural-tests/file-length.test.ts`: "keeps production source files
//! below the line-count cap".
//!
//! Walks every `.rs` file under `crates/` and `xtask/`, excluding integration-test directories
//! (`tests/`) and files whose stem marks them as tests (`_test`, `_tests`, `_eve_tests`,
//! `_eve_ports`, `_ported`, `scenario`/`scenarios`), and fails if any remaining file exceeds
//! [`MAX_SOURCE_FILE_LINES`] or if [`LONG_SOURCE_FILE_ALLOWLIST`] holds a stale entry that has
//! dropped back under the cap (eve's `staleAllowlist` check). Before counting lines, a file's
//! trailing `#[cfg(test)] mod tests { .. }` block is removed — found precisely via `syn`'s parsed
//! item span rather than a blind "cut to EOF", since this repo's dominant test style is inline unit
//! tests, which would otherwise swamp the signal this check exists to give.

use std::fs;
use std::path::{Path, PathBuf};

const MAX_SOURCE_FILE_LINES: usize = 700;
const SCAN_ROOTS: &[&str] = &["crates", "xtask"];

/// Existing long files are baseline debt, carried over from a first real run of this check. This
/// set should only shrink.
const LONG_SOURCE_FILE_ALLOWLIST: &[&str] = &[
    "crates/adam-acp/src/adapter.rs",
    "crates/adam-channel-auth/src/auth.rs",
    "crates/adam-channel-chat/src/channel.rs",
    "crates/adam-channel-discord/src/channel.rs",
    "crates/adam-channel-eve/src/channel.rs",
    "crates/adam-channel-eve/src/request.rs",
    "crates/adam-channel-github/src/api.rs",
    "crates/adam-channel-mcp/src/streamable_http_server.rs",
    "crates/adam-channel-slack/src/activity.rs",
    "crates/adam-channel-slack/src/api.rs",
    "crates/adam-channel-slack/src/defaults.rs",
    "crates/adam-channel-slack/src/interactions.rs",
    "crates/adam-channel-slack/src/slack_channel.rs",
    "crates/adam-channel-teams/src/api.rs",
    "crates/adam-channel-teams/src/teams_channel.rs",
    "crates/adam-channel-telegram/src/channel.rs",
    "crates/adam-channel-twilio/src/twilio_channel.rs",
    "crates/adam-channel/src/invocation/workflow_execution.rs",
    "crates/adam-cli/src/bridge.rs",
    "crates/adam-cli/src/init.rs",
    "crates/adam-cli/src/invoke.rs",
    "crates/adam-cli/src/main.rs",
    "crates/adam-cli/src/setup_tui_bridge.rs",
    "crates/adam-client/src/agent_info.rs",
    "crates/adam-client/src/client.rs",
    "crates/adam-client/src/eve_agent_store.rs",
    "crates/adam-client/src/message_reducer.rs",
    "crates/adam-client/src/open_stream.rs",
    "crates/adam-compiler/src/manifest.rs",
    "crates/adam-compiler/src/normalize_manifest.rs",
    "crates/adam-compiler/src/source_graph.rs",
    "crates/adam-connections/src/openapi_client.rs",
    "crates/adam-definitions/src/tool.rs",
    "crates/adam-evals/src/cli/eval.rs",
    "crates/adam-evals/src/runner/reporters/datadog.rs",
    "crates/adam-evals/src/session.rs",
    "crates/adam-evals/src/types.rs",
    "crates/adam-harness/src/approval_delivery_coordinator.rs",
    "crates/adam-harness/src/emission.rs",
    "crates/adam-harness/src/model_call.rs",
    "crates/adam-harness/src/tool_loop.rs",
    "crates/adam-host/src/agent_info.rs",
    "crates/adam-instrumentation-runtime/src/agent_otel_provider.rs",
    "crates/adam-instrumentation-runtime/src/native_events.rs",
    "crates/adam-instrumentation-runtime/src/runtime.rs",
    "crates/adam-instrumentation/src/lifecycle.rs",
    "crates/adam-memory/src/dispatch.rs",
    "crates/adam-model/src/mock_authored.rs",
    "crates/adam-model/src/providers/anthropic.rs",
    "crates/adam-model/src/providers/openai_responses.rs",
    "crates/adam-protocol/src/message.rs",
    "crates/adam-protocol/src/session.rs",
    "crates/adam-runs/src/http.rs",
    "crates/adam-runs/src/store.rs",
    "crates/adam-runtime/src/lifecycles/dynamic_tool_lifecycle.rs",
    "crates/adam-sandbox-docker/src/backend.rs",
    "crates/adam-sandbox-microvm/src/backend.rs",
    "crates/adam-self-modification/src/extension/subagents/agent/tools/search_registry.rs",
    "crates/adam-session/src/session/turn.rs",
    "crates/adam-session/src/session/turn_step.rs",
    "crates/adam-session/src/tasks/parent/tool_execution.rs",
    "crates/adam-session/src/tools/workflow/workflow.rs",
    "crates/adam-setup/src/ask/mod.rs",
    "crates/adam-setup/src/cli/prompt_ui.rs",
    "crates/adam-setup/src/flows/chatgpt_auth.rs",
    "crates/adam-setup/src/integrations/photon/management.rs",
    "crates/adam-setup/src/integrations/self_modification/setup.rs",
    "crates/adam-setup/src/registry_setup/client.rs",
    "crates/adam-setup/src/slack/slackbot.rs",
    "crates/adam-subagents/src/remote_dispatch.rs",
    "crates/adam-subagents/src/runtime.rs",
    "crates/adam-subagents/src/tools/invoke_step.rs",
    "crates/adam-tasks/src/workflow_tool_runs.rs",
    "crates/adam-test-runtime/src/lib.rs",
    "crates/adam-tui/src/blocks.rs",
    "crates/adam-tui/src/client_turns.rs",
    "crates/adam-tui/src/line_editor.rs",
    "crates/adam-tui/src/markdown.rs",
    "crates/adam-tui/src/run_loop.rs",
    "crates/adam-tui/src/runner.rs",
    "crates/adam-tui/src/runner/harness.rs",
    "crates/adam-tui/src/setup_commands.rs",
    "crates/adam-tui/src/setup_flow_pump.rs",
    "crates/adam-tui/src/setup_panel.rs",
    "crates/adam-tui/src/subagent_pump.rs",
    "crates/adam-tui/src/terminal_renderer.rs",
    "crates/adam-tui/src/terminal_renderer/live_input.rs",
    "crates/adam-tui/src/tool_block_groups.rs",
    "crates/adam-tui/src/traces/trace_conversation.rs",
    "crates/adam-tui/src/traces/trace_view.rs",
    "crates/adam-tui/src/traces/trace_viewer_state.rs",
    "crates/adam-tui/src/tui_prompter.rs",
    "crates/adam-workflow/src/executor.rs",
    "crates/adam-workflow/src/memory_store.rs",
    "crates/adam-workflow/src/postgres_store.rs",
    "crates/adam-workflow/src/sqlite_store.rs",
    "crates/adam/src/channels.rs",
    "crates/adam/src/models.rs",
    "crates/adam/src/serve.rs",
    "xtask/src/main.rs",
];

/// Byte offsets marking the source range covered by a file's trailing `#[cfg(test)] mod tests`
/// item, so it can be excised before counting production lines.
fn trailing_cfg_test_mod_range(content: &str) -> Option<std::ops::Range<usize>> {
    let file = syn::parse_file(content).ok()?;
    file.items.iter().find_map(|item| {
        let syn::Item::Mod(item_mod) = item else {
            return None;
        };
        if item_mod.ident != "tests" || !has_cfg_test_attr(&item_mod.attrs) {
            return None;
        }
        use syn::spanned::Spanned;
        Some(item_mod.span().byte_range())
    })
}

fn has_cfg_test_attr(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg")
            && attr
                .parse_args::<syn::Path>()
                .is_ok_and(|path| path.is_ident("test"))
    })
}

fn count_production_lines(content: &str) -> usize {
    match trailing_cfg_test_mod_range(content) {
        Some(range) => {
            let spliced = format!("{}{}", &content[..range.start], &content[range.end..]);
            count_lines(&spliced)
        }
        None => count_lines(content),
    }
}

fn count_lines(content: &str) -> usize {
    if content.is_empty() {
        return 0;
    }
    content.lines().count()
}

fn is_production_source_file(path: &Path) -> bool {
    if path.extension().and_then(|ext| ext.to_str()) != Some("rs") {
        return false;
    }
    let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
        return false;
    };
    const TEST_SUFFIXES: &[&str] = &[
        "_test",
        "_tests",
        "_eve_tests",
        "_eve_ports",
        "_ported",
        "scenario",
        "scenarios",
    ];
    // Test modules split out of a production file (`foo/tests.rs`, `foo/eve_tests/*.rs`) are tests
    // too, even though their own stem carries no suffix.
    let in_test_module_dir = path
        .parent()
        .into_iter()
        .flat_map(Path::components)
        .any(|part| {
            part.as_os_str()
                .to_str()
                .is_some_and(|dir| TEST_SUFFIXES.iter().any(|suffix| dir.ends_with(suffix)))
        });
    stem != "tests"
        && !in_test_module_dir
        && !TEST_SUFFIXES.iter().any(|suffix| stem.ends_with(suffix))
}

fn list_source_files(root: &Path) -> Vec<PathBuf> {
    let mut entries: Vec<_> = match fs::read_dir(root) {
        Ok(entries) => entries.filter_map(Result::ok).collect(),
        Err(_) => return Vec::new(),
    };
    entries.sort_by_key(|entry| entry.file_name());

    let mut files = Vec::new();
    for entry in entries {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if file_type.is_dir() {
            let name = entry.file_name();
            if name == "target" || name == "tests" {
                continue;
            }
            files.extend(list_source_files(&path));
        } else if file_type.is_file() && is_production_source_file(&path) {
            files.push(path);
        }
    }
    files
}

fn to_posix(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask has a parent directory")
        .to_path_buf()
}

/// Runs the check; `Err` carries eve's failure-report formatting.
fn check() -> Result<(), String> {
    let root = workspace_root();
    let allowlist: std::collections::BTreeSet<&str> =
        LONG_SOURCE_FILE_ALLOWLIST.iter().copied().collect();
    let mut observed_allowlist = std::collections::BTreeSet::new();
    let mut long_files = Vec::new();

    for scan_root in SCAN_ROOTS {
        for file in list_source_files(&root.join(scan_root)) {
            let content = fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("reading {}: {error}", file.display()));
            let lines = count_production_lines(&content);
            if lines <= MAX_SOURCE_FILE_LINES {
                continue;
            }
            let rel = to_posix(file.strip_prefix(&root).unwrap_or(&file));
            if allowlist.contains(rel.as_str()) {
                observed_allowlist.insert(rel);
            } else {
                long_files.push((rel, lines));
            }
        }
    }

    let stale_allowlist: Vec<&str> = allowlist
        .iter()
        .copied()
        .filter(|file| !observed_allowlist.contains(*file))
        .collect();

    if long_files.is_empty() && stale_allowlist.is_empty() {
        return Ok(());
    }
    Err(format_failure(&long_files, &stale_allowlist))
}

fn format_failure(long_files: &[(String, usize)], stale_allowlist: &[&str]) -> String {
    let mut sections = vec![format!(
        "Production source files must stay at or below {MAX_SOURCE_FILE_LINES} lines."
    )];
    sections.push(
        "Long files are an anti-pattern because they usually mix multiple concerns and are \
         harder for agents to edit safely."
            .to_string(),
    );

    if !long_files.is_empty() {
        sections.push(String::new());
        sections.push(
            "Split each file by concern, or add a temporary allowlist entry only when the file \
             already existed above the cap and the follow-up cleanup is tracked:"
                .to_string(),
        );
        sections.extend(
            long_files
                .iter()
                .map(|(file, lines)| format!("  - {file}: {lines} lines")),
        );
    }

    if !stale_allowlist.is_empty() {
        sections.push(String::new());
        sections.push(
            "Remove stale allowlist entries for files that no longer exist or are now under the \
             cap:"
                .to_string(),
        );
        sections.extend(stale_allowlist.iter().map(|file| format!("  - {file}")));
    }

    sections.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// eve `internal/structural-tests/file-length.test.ts`: "keeps production source files below
    /// the line-count cap".
    #[test]
    fn keeps_production_source_files_below_the_line_count_cap() {
        if let Err(message) = check() {
            panic!("{message}");
        }
    }
}
