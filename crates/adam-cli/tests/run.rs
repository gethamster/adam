//! Ports of eve's `cli/run.test.ts`: command registration, bare-command dispatch, init flags,
//! malformed-argument handling, and the `dev`/`invoke`/`eval`/`acp` target rules.
//!
//! eve drives `runCli` with mocked command runners; adam's command surface is the `adam` binary
//! (clap in `src/main.rs`), so registration and argument cases run the binary, while the `dev`
//! target cases call [`adam_cli::dev::run`] with a recording [`TuiBridge`] (eve's mocked
//! `runDevelopmentTui`). Cases eve can only express against Vercel (`--scope`, OIDC, the
//! `EVE_INTERNAL_*` build output contract, `--profile`) or against its mocked local host
//! (`startHost` boot progress and ownership) have no adam counterpart and are not ported here;
//! adam covers local dev-server ownership in `tests/dev_supervisor.rs`/`tests/dev_tui_live.rs`.
#![allow(clippy::disallowed_methods)]

use std::path::Path;
use std::process::{Command, Output};
use std::sync::Mutex;

use adam_cli::bridge::{PlainTerminalSetupBridge, TuiAttachOptions, TuiBridge};
use adam_cli::dev::{self, DevOptions, DevUiMode};
use adam_tui::{LogDisplayMode, TerminalPartDisplayMode};
use base64::Engine as _;

fn adam(cwd: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.current_dir(cwd);
    for marker in adam_setup::primitives::CODING_AGENT_ENV_MARKERS {
        command.env_remove(marker);
    }
    command.env_remove("ADAM_LOCAL_PATH");
    command.stdin(std::process::Stdio::null());
    command
}

fn run(cwd: &Path, args: &[&str]) -> Output {
    adam(cwd).args(args).output().expect("run adam")
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn help(args: &[&str]) -> String {
    let dir = tempfile::tempdir().unwrap();
    let mut args = args.to_vec();
    args.push("--help");
    let output = run(dir.path(), &args);
    assert!(output.status.success(), "{}", text(&output));
    text(&output)
}

const AGENT: &str = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";

/// A minimal adam application: enough for discovery and `adam set`, never built.
fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("agent")).unwrap();
    std::fs::write(dir.path().join("agent/agent.rs"), AGENT).unwrap();
    dir
}

// --- CLI command registration -----------------------------------------------------------------

#[test]
fn lists_the_current_project_creation_and_deploy_commands() {
    let help = help(&[]);
    for command in ["init", "set", "link", "deploy", "registry", "telemetry"] {
        assert!(help.contains(command), "{command} missing from:\n{help}");
    }
    assert!(!help.contains("setup [options] <item>"));
}

#[test]
fn forwards_model_settings_to_the_set_command() {
    let project = project();
    let output = run(
        project.path(),
        &[
            "set",
            "--model",
            "openai/gpt-5.6-sol",
            "--reasoning",
            "high",
        ],
    );
    assert!(output.status.success(), "{}", text(&output));
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert!(agent.contains("gpt-5.6-sol"), "{agent}");
    assert!(agent.contains("reasoning: \"high\""), "{agent}");
}

#[test]
fn runs_project_commands_with_the_resolved_application_root() {
    let project = project();
    let nested = project.path().join("agent");
    let output = run(&nested, &["set", "--model", "openai/gpt-5.6-sol"]);
    assert!(output.status.success(), "{}", text(&output));
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert!(agent.contains("gpt-5.6-sol"), "{agent}");
}

#[test]
fn does_not_resolve_an_application_root_for_command_help() {
    // An empty directory has no application to resolve; help still succeeds.
    let help = help(&["set"]);
    assert!(help.contains("Usage: adam set"), "{help}");
}

#[test]
fn lists_model_and_reasoning_options_for_the_set_command() {
    let help = help(&["set"]);
    assert!(help.contains("--model <model>"), "{help}");
    assert!(help.contains("--reasoning <effort>"), "{help}");
}

#[test]
fn rejects_unsupported_reasoning_before_running_the_set_command() {
    let project = project();
    let output = run(project.path(), &["set", "--reasoning", "extreme"]);
    assert!(!output.status.success(), "{}", text(&output));
    let agent = std::fs::read_to_string(project.path().join("agent/agent.rs")).unwrap();
    assert_eq!(agent, AGENT);
}

#[test]
fn lists_registry_installation_and_setup_options() {
    let help = help(&["add"]);
    for option in ["--overwrite", "--skip-install", "--skip-setup", "--yes"] {
        assert!(help.contains(option), "{option} missing from:\n{help}");
    }
    for removed in ["--silent", "--skip-fonts", "--path"] {
        assert!(!help.contains(removed), "{removed} present in:\n{help}");
    }
}

#[test]
fn shows_add_help_and_registry_search_guidance_when_no_item_is_provided() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["add"]);
    assert!(output.status.success(), "{}", text(&output));
    assert!(output.stderr.is_empty(), "{}", text(&output));
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("Usage: adam add [OPTIONS] [ITEM]"), "{help}");
    assert!(help.contains("adam registry search <query>"), "{help}");
}

#[test]
fn registers_json_output_and_a_search_result_limit_for_registry_discovery_commands() {
    let help = format!(
        "{}\n{}",
        help(&["registry", "list"]),
        help(&["registry", "search"])
    );
    assert!(help.contains("--json"), "{help}");
    assert!(help.contains("--limit <count>"), "{help}");
    assert!(help.contains("default: 10"), "{help}");
}

#[test]
fn registers_only_supported_shadcn_registry_commands() {
    let help = help(&["registry"]);
    for command in ["add", "list", "search", "view"] {
        assert!(
            help.contains(&format!("  {command}")),
            "{command} missing:\n{help}"
        );
    }
    assert!(!help.contains("remove"), "{help}");
    assert!(!help.contains("sources"), "{help}");
}

#[test]
fn registers_the_diagnostic_logs_commands() {
    let help = help(&["logs"]);
    assert!(help.contains("  show"), "{help}");
    assert!(help.contains("  ls"), "{help}");
    let show = self::help(&["logs", "show"]);
    assert!(
        show.contains("Usage: adam logs show [OPTIONS] [LOGID]"),
        "{show}"
    );
}

#[test]
fn registers_the_local_trace_inspection_commands() {
    let help = help(&["traces"]);
    assert!(
        help.contains("Usage: adam traces [OPTIONS] [TRACE]"),
        "{help}"
    );
    assert!(!help.contains("show <trace>"), "{help}");
    assert!(help.contains("  ls"), "{help}");
}

// --- bare adam command ------------------------------------------------------------------------

#[test]
fn runs_init_in_the_current_directory_when_no_adam_project_is_detected() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("weather");
    std::fs::create_dir(&cwd).unwrap();
    let output = adam(&cwd)
        .env(
            "ADAM_LOCAL_PATH",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../.."),
        )
        .output()
        .unwrap();
    // Without a terminal, init scaffolds in place and prints the handoff instead of launching dev.
    assert!(output.status.success(), "{}", text(&output));
    assert!(cwd.join("agent/agent.rs").is_file(), "{}", text(&output));
    assert!(cwd.join("Cargo.toml").is_file());
}

// --- adam init compatibility flags ------------------------------------------------------------

#[test]
fn lists_the_supported_init_options() {
    let help = help(&["init"]);
    assert!(help.contains("-y, --yes"), "{help}");
    assert!(help.contains("--model <model>"), "{help}");
    assert!(help.contains("--reasoning <effort>"), "{help}");
}

#[test]
fn rejects_unsupported_reasoning_before_running_the_init_command() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["init", "my-agent", "--reasoning", "extreme"]);
    assert!(!output.status.success(), "{}", text(&output));
    assert!(!dir.path().join("my-agent").exists());
}

#[test]
fn still_rejects_unknown_init_options() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["init", "my-agent", "--template"]);
    assert!(!output.status.success(), "{}", text(&output));
    assert!(!dir.path().join("my-agent").exists());
}

// --- malformed argument handling --------------------------------------------------------------

#[test]
fn prints_the_setup_guide_for_a_coding_agent_when_init_has_too_many_targets() {
    let dir = tempfile::tempdir().unwrap();
    let output = adam(dir.path())
        .env("CLAUDECODE", "1")
        .args(["init", "first", "second"])
        .output()
        .unwrap();
    assert!(!output.status.success(), "{}", text(&output));
    assert!(
        text(&output).contains("Set up an adam agent"),
        "{}",
        text(&output)
    );

    // Without a coding agent, only the usage error is printed.
    let output = run(dir.path(), &["init", "first", "second"]);
    assert!(!output.status.success());
    assert!(!text(&output).contains("Set up an adam agent"));
}

#[test]
fn still_surfaces_the_usage_error_for_commands_other_than_init() {
    let dir = tempfile::tempdir().unwrap();
    let output = adam(dir.path())
        .env("CLAUDECODE", "1")
        .args(["dev", "--unknown-flag"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let text = text(&output);
    assert!(text.contains("--unknown-flag"), "{text}");
    assert!(!text.contains("Set up an adam agent"), "{text}");
}

#[test]
fn rejects_invalid_registry_search_limit() {
    let dir = tempfile::tempdir().unwrap();
    for limit in ["0", "101", "many"] {
        let output = run(dir.path(), &["registry", "search", "web", "--limit", limit]);
        assert!(!output.status.success(), "limit {limit}: {}", text(&output));
        assert!(text(&output).contains("--limit"), "{}", text(&output));
    }
}

// --- adam dev: a recording TUI bridge stands in for eve's mocked runDevelopmentTui -------------

#[derive(Default)]
struct RecordingTui {
    attached: Mutex<Vec<TuiAttachOptions>>,
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for RecordingTui {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        self.attached.lock().unwrap().push(options.clone());
        Ok(())
    }
}

/// Runs `adam dev` against a directory with no adam application, as an interactive terminal.
fn run_dev(options: DevOptions) -> (anyhow::Result<i32>, Vec<TuiAttachOptions>) {
    let dir = tempfile::tempdir().unwrap();
    let tui = RecordingTui::default();
    let setup = PlainTerminalSetupBridge::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let root = dir.path().display().to_string();
    let result = runtime.block_on(dev::run(&root, options, &setup, &tui));
    let attached = tui.attached.into_inner().unwrap();
    (result, attached)
}

fn run_interactive_dev(options: DevOptions) -> TuiAttachOptions {
    let (result, mut attached) = run_dev(options);
    assert_eq!(result.unwrap(), 0);
    assert_eq!(attached.len(), 1, "the TUI should attach exactly once");
    attached.remove(0)
}

fn remote(url: &str) -> DevOptions {
    DevOptions {
        url: Some(url.to_string()),
        ..DevOptions::default()
    }
}

fn header(name: &str, value: &str) -> (String, String) {
    (name.to_string(), value.to_string())
}

fn dev_error(options: DevOptions) -> String {
    let (result, attached) = run_dev(options);
    assert!(attached.is_empty(), "the TUI must not start");
    format!("{:#}", result.expect_err("dev should fail"))
}

#[test]
fn forwards_the_initial_draft_to_the_interactive_tui() {
    let attached = run_interactive_dev(DevOptions {
        input: Some("/model".into()),
        ..remote("https://example.com")
    });
    assert_eq!(attached.initial_input.as_deref(), Some("/model"));
    assert_eq!(attached.server_url, "https://example.com/");
    assert!(attached.remote);
}

#[test]
fn rejects_the_input_option_when_the_terminal_cannot_run_the_interactive_ui() {
    let error = dev_error(DevOptions {
        input: Some("/model".into()),
        non_interactive_terminal: true,
        ..remote("https://example.com")
    });
    assert!(
        error.contains("--input requires the interactive UI"),
        "{error}"
    );
}

#[test]
fn forwards_the_internal_init_onboarding_handoff_to_the_tui() {
    let attached = run_interactive_dev(DevOptions {
        onboard: true,
        ..remote("https://example.com")
    });
    assert!(attached.onboard);
}

#[test]
fn rejects_the_input_option_with_explicit_no_ui() {
    let error = dev_error(DevOptions {
        input: Some("/model".into()),
        no_ui: true,
        ..DevOptions::default()
    });
    assert!(
        error.contains("--input requires the interactive UI"),
        "{error}"
    );
}

#[test]
fn does_not_resolve_a_local_application_for_a_remote_url() {
    // The dev root holds no adam application; a bare remote URL never looks for one.
    let attached = run_interactive_dev(DevOptions {
        bare_url: Some("https://example.com".into()),
        ..DevOptions::default()
    });
    assert_eq!(attached.server_url, "https://example.com/");
}

#[test]
fn preserves_query_parameters_on_the_remote_target_url() {
    let attached = run_interactive_dev(DevOptions {
        bare_url: Some("https://example.com?x-vercel-protection-bypass=secret".into()),
        ..DevOptions::default()
    });
    assert_eq!(
        attached.server_url,
        "https://example.com/?x-vercel-protection-bypass=secret"
    );
    assert!(attached.remote);
}

#[test]
fn lowers_url_userinfo_to_a_basic_authorization_header_and_strips_it_from_the_target_url() {
    let attached = run_interactive_dev(DevOptions {
        bare_url: Some("https://test%40user:p%20ss@example.com".into()),
        ..DevOptions::default()
    });
    let encoded = base64::engine::general_purpose::STANDARD.encode("test@user:p ss");
    assert_eq!(
        attached.headers,
        vec![header("Authorization", &format!("Basic {encoded}"))]
    );
    assert_eq!(attached.server_url, "https://example.com/");
}

#[test]
fn prefers_explicit_authorization_headers_over_url_userinfo() {
    let attached = run_interactive_dev(DevOptions {
        bare_url: Some("https://user:pass@example.com".into()),
        headers: vec![header("Authorization", "Bearer explicit-token")],
        ..DevOptions::default()
    });
    assert_eq!(
        attached.headers,
        vec![header("Authorization", "Bearer explicit-token")]
    );
    assert_eq!(attached.server_url, "https://example.com/");
}

#[test]
fn forwards_repeatable_request_headers_to_the_remote_tui() {
    let headers = vec![
        header("Authorization", "Basic dGVzdDpzZWNyZXQ="),
        header("X-Tenant", "acme"),
    ];
    let attached = run_interactive_dev(DevOptions {
        headers: headers.clone(),
        ..remote("https://example.com")
    });
    assert_eq!(attached.headers, headers);
}

#[test]
fn rejects_malformed_request_headers() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(
        dir.path(),
        &["dev", "--url", "https://example.com", "-H", "Authorization"],
    );
    assert!(!output.status.success());
    assert!(
        text(&output).contains("Expected header in \\\"Name: value\\\" format")
            || text(&output).contains("Expected header in \"Name: value\" format"),
        "{}",
        text(&output)
    );
}

#[test]
fn rejects_request_headers_without_a_url_target() {
    let error = dev_error(DevOptions {
        headers: vec![header("Authorization", "Bearer dev-token")],
        ..DevOptions::default()
    });
    assert!(
        error.contains("The --header option can only be used with --url or a bare URL."),
        "{error}"
    );
}

/// eve asks whether the URL is this app's running dev server (`isActiveDevelopmentServerForApp`);
/// adam keeps no such registry and treats a loopback URL as the local credential path.
#[test]
fn uses_the_local_tui_credential_path_for_a_loopback_dev_server() {
    let attached = run_interactive_dev(remote("http://127.0.0.1:2000"));
    assert!(!attached.remote);
    assert_eq!(attached.server_url, "http://127.0.0.1:2000/");
}

#[test]
fn rejects_an_http_remote_url_up_front_instead_of_crashing_during_connect() {
    let error = dev_error(remote("http://my-app.example.com"));
    assert!(error.contains("https"), "{error}");

    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["dev", "--url", "http://my-app.example.com"]);
    assert!(!output.status.success());
    assert!(text(&output).contains("https"), "{}", text(&output));
}

#[test]
fn rejects_both_a_url_flag_and_a_bare_url() {
    let error = dev_error(DevOptions {
        bare_url: Some("https://example.com".into()),
        ..remote("https://example.com")
    });
    assert!(
        error.contains("Pass either --url or a bare URL, not both."),
        "{error}"
    );
}

#[test]
fn accepts_sandbox_as_the_initial_tui_log_mode() {
    let attached = run_interactive_dev(DevOptions {
        logs: Some(LogDisplayMode::Sandbox),
        ..remote("https://example.com")
    });
    assert_eq!(attached.display.logs, LogDisplayMode::Sandbox);
    assert_eq!(attached.server_url, "https://example.com/");
}

// --- adam eval --url / adam acp / adam invoke -------------------------------------------------

#[test]
fn eval_rejects_an_http_remote_url_up_front() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["eval", "--url", "http://my-app.example.com"]);
    assert!(!output.status.success());
    assert!(text(&output).contains("https"), "{}", text(&output));
}

#[test]
fn acp_documents_the_client_workspace_boundary() {
    let help = help(&["acp"]);
    assert!(
        help.contains("ACP does not grant the agent access to the client's workspace or terminal."),
        "{help}"
    );
}

#[test]
fn prints_the_json_schema_without_resolving_or_invoking_an_agent() {
    // No application in this directory: the schema is printed without resolving one.
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["invoke", "--json-schema"]);
    assert!(output.status.success(), "{}", text(&output));
    let schema: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(schema["title"], "adam invoke result");
}

#[test]
fn requires_a_prompt_for_a_fresh_invocation() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(dir.path(), &["invoke", "--url", "https://example.com"]);
    assert!(!output.status.success());
    assert!(
        text(&output).contains("requires a prompt"),
        "{}",
        text(&output)
    );
}

// --- resolveDevUiMode / resolveTuiDisplayOptions ----------------------------------------------

#[test]
fn defaults_to_the_terminal_ui_in_an_interactive_terminal() {
    assert_eq!(dev::resolve_dev_ui_mode(false, true), DevUiMode::Tui);
}

#[test]
fn forces_headless_when_no_ui_is_set() {
    assert_eq!(dev::resolve_dev_ui_mode(true, true), DevUiMode::Headless);
}

#[test]
fn forces_headless_in_a_non_interactive_terminal_regardless_of_flags() {
    assert_eq!(dev::resolve_dev_ui_mode(false, false), DevUiMode::Headless);
}

#[test]
fn defaults_tools_and_reasoning_to_auto_collapsed_with_stderr_logs_visible() {
    let display = dev::resolve_tui_display_options(&DevOptions::default());
    assert_eq!(display.logs, LogDisplayMode::Stderr);
    assert_eq!(display.reasoning, TerminalPartDisplayMode::AutoCollapsed);
    assert_eq!(display.tools, TerminalPartDisplayMode::AutoCollapsed);
}

#[test]
fn passes_through_every_provided_display_dimension() {
    let display = dev::resolve_tui_display_options(&DevOptions {
        tools: Some(TerminalPartDisplayMode::Hidden),
        reasoning: Some(TerminalPartDisplayMode::Collapsed),
        subagents: Some(TerminalPartDisplayMode::AutoCollapsed),
        connection_auth: Some(TerminalPartDisplayMode::Full),
        assistant_response_stats: Some(adam_tui::AssistantResponseStatsMode::Tokens),
        context_size: Some(200_000),
        logs: Some(LogDisplayMode::Stderr),
        ..DevOptions::default()
    });
    assert_eq!(display.tools, TerminalPartDisplayMode::Hidden);
    assert_eq!(display.reasoning, TerminalPartDisplayMode::Collapsed);
    assert_eq!(display.subagents, TerminalPartDisplayMode::AutoCollapsed);
    assert_eq!(display.connection_auth, TerminalPartDisplayMode::Full);
    assert_eq!(
        display.assistant_response_stats,
        adam_tui::AssistantResponseStatsMode::Tokens
    );
    assert_eq!(display.context_size, Some(200_000));
    assert_eq!(display.logs, LogDisplayMode::Stderr);
}

#[test]
fn omits_optional_display_dimensions_that_were_not_provided() {
    let defaults = adam_tui::TuiDisplayOptions::default();
    let display = dev::resolve_tui_display_options(&DevOptions {
        tools: Some(TerminalPartDisplayMode::Full),
        ..DevOptions::default()
    });
    assert_eq!(display.subagents, defaults.subagents);
    assert_eq!(display.context_size, None);
    assert_eq!(display.logs, LogDisplayMode::Stderr);
}
