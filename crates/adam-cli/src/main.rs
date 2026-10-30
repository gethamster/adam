//! The `adam` command line (`cli/run.ts`).
//!
//! The CLI reads process configuration, spawns cargo, and supervises worker processes; the
//! `dev` supervisor is the only long-running async piece and gets its own tokio runtime
//! ([`block_on`]). Everything else runs synchronously, like eve's commander actions do.
//!
//! This binary is a thin clap surface over the `adam_cli` library crate (`src/lib.rs`), split out
//! so `tests/dev_supervisor.rs` can drive the `dev` supervisor's internals directly.
#![allow(clippy::disallowed_methods)]

use adam_cli::{
    acp, bridge, build, channels, dev, eval, extension_cmd, info, init, integration, invoke, logs,
    registry_cmd, set, start, telemetry, traces,
};
// Retain the shell worker's inventory registration in the installed helper binary.
use adam_sandbox_shell as _;
use clap::{Parser, Subcommand};

use bridge::{
    AdamSetupBridge, AdamTuiBridge, DeployOptions, DeployTargetKind, IntegrationSetupOptions,
    LinkOptions, SetupAnswers, SetupBridge, TuiBridge,
};

#[derive(Parser)]
#[command(
    name = "adam",
    term_width = 100,
    version,
    about = "Build and run an adam agent application."
)]
struct Cli {
    /// Project directory (defaults to the current directory).
    #[arg(long, global = true)]
    cwd: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

/// `parseDevelopmentHeaderOption` (`cli/dev/url-target.ts`): `Name: value`, with a non-empty name.
fn parse_header(raw: &str) -> Result<(String, String), String> {
    let (name, value) = match raw.split_once(':') {
        Some((name, value)) if !name.is_empty() => (name.trim(), value.trim()),
        _ => {
            return Err(format!(
                "Expected header in \"Name: value\" format, received {raw:?}."
            ));
        }
    };
    let valid_name = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
    if !valid_name || value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err(format!("Expected a valid HTTP header, received {raw:?}."));
    }
    Ok((name.to_string(), value.to_string()))
}

/// `parseDevelopmentServerUrl` (`cli/dev/url.ts`).
fn parse_server_url(raw: &str) -> Result<String, String> {
    adam_cli::url_target::parse_development_server_url(raw)
}

/// `parseSetupAnswer` (`cli/commands/setup-answers.ts`): one `--answer key=<JSON value>`.
fn parse_answer(raw: &str) -> Result<(String, serde_json::Value), String> {
    adam_setup::setup_answers::parse_setup_answer(raw)
}

/// `parseDisplayMode` (`cli/option-parsers.ts`): `--tools`/`--reasoning`/`--subagents`/
/// `--connection-auth`.
fn parse_display_mode(raw: &str) -> Result<adam_tui::TerminalPartDisplayMode, String> {
    adam_tui::TerminalPartDisplayMode::parse(raw).ok_or_else(|| {
        format!("Expected one of full, collapsed, auto-collapsed, hidden, received {raw:?}.")
    })
}

/// `parseStatsMode`: `--assistant-response-stats`.
fn parse_stats_mode(raw: &str) -> Result<adam_tui::AssistantResponseStatsMode, String> {
    adam_tui::AssistantResponseStatsMode::parse(raw)
        .ok_or_else(|| format!("Expected one of tokens, tokensPerSecond, received {raw:?}."))
}

/// `parseLogsMode`: `--logs`.
fn parse_logs_mode(raw: &str) -> Result<adam_tui::LogDisplayMode, String> {
    adam_tui::log_display_mode::parse_log_display_mode(raw)
        .ok_or_else(|| format!("Expected one of all, stderr, sandbox, none, received {raw:?}."))
}

/// `parseContextSizeOption`: `--context-size`.
fn parse_context_size(raw: &str) -> Result<u64, String> {
    let size: f64 = raw
        .parse()
        .map_err(|_| format!("Expected a positive number, received {raw:?}."))?;
    if !size.is_finite() || size <= 0.0 {
        return Err(format!("Expected a positive number, received {raw:?}."));
    }
    Ok(size as u64)
}

/// eve `parsePortOption`: a whole number between 0 and 65535.
fn parse_port(raw: &str) -> Result<u16, String> {
    let value: i64 = raw
        .trim()
        .parse()
        .map_err(|_| format!("Expected a numeric port, received \"{raw}\"."))?;
    u16::try_from(value)
        .map_err(|_| format!("Expected a port between 0 and 65535, received \"{raw}\"."))
}

/// [`parse_port`], kept as text for the `serve` argument it is forwarded as.
fn parse_port_text(raw: &str) -> Result<String, String> {
    parse_port(raw).map(|port| port.to_string())
}

/// `adam init --agents` names (eve `parseAgentNamesOption`), wrapped so clap treats the list as
/// one value.
#[derive(Clone, Debug)]
struct AgentNames(Vec<String>);

fn parse_agent_names(raw: &str) -> Result<AgentNames, String> {
    adam_cli::init_agent_workspace::parse_agent_names_option(raw).map(AgentNames)
}

#[derive(Subcommand)]
enum Command {
    /// Create a new adam agent, or add one to an existing project directory.
    Init {
        target: Option<String>,
        /// Set the agent model (provider/model-id)
        #[arg(long, value_name = "model")]
        model: Option<String>,
        /// Set reasoning (provider-default|none|minimal|low|medium|high|xhigh)
        #[arg(long, value_name = "effort")]
        reasoning: Option<String>,
        /// Package name (defaults to the target directory name)
        #[arg(long)]
        name: Option<String>,
        /// Use path dependencies on a local adam checkout instead of the release-tagged git crates
        #[arg(long, env = "ADAM_LOCAL_PATH")]
        adam_path: Option<String>,
        /// Skip interactive prompts (refuses instead of guessing where a prompt is required)
        #[arg(short = 'y', long)]
        yes: bool,
        /// Add the Web Chat client (eve: --channel-web-nextjs)
        #[arg(long = "channel-web")]
        channel_web: bool,
        /// Create an agents/ workspace with comma-separated agent names
        #[arg(long, value_name = "names", value_parser = parse_agent_names)]
        agents: Option<AgentNames>,
        /// Run without interactive prompts; answer them with --answer
        #[arg(short = 'n', long)]
        non_interactive: bool,
        /// Answer a setup question with JSON (init-target, init-target-name); requires --non-interactive; repeatable.
        #[arg(long = "answer", value_name = "key=value", value_parser = parse_answer)]
        answer: Vec<(String, serde_json::Value)>,
    },
    /// Start the adam development server, or connect to an existing URL.
    #[command(
        after_help = "You can also pass a bare URL, for example: adam dev https://example.com"
    )]
    Dev {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Connect to an existing server URL
        #[arg(value_parser = parse_server_url)]
        url: Option<String>,
        /// Host interface to bind
        #[arg(long)]
        host: Option<String>,
        /// Port to listen on (defaults to $PORT, then 2000)
        #[arg(long, value_parser = parse_port, allow_hyphen_values = true)]
        port: Option<u16>,
        /// Connect to an existing server URL
        #[arg(short = 'u', long = "url", value_name = "URL", value_parser = parse_server_url)]
        url_flag: Option<String>,
        /// Request header for a URL target, in "Name: value" form (repeatable)
        #[arg(short = 'H', long = "header", value_parser = parse_header)]
        header: Vec<(String, String)>,
        /// Start the server without an interactive UI
        #[arg(long = "no-ui")]
        no_ui: bool,
        /// Title shown in the terminal UI (defaults to the app folder name)
        #[arg(long)]
        name: Option<String>,
        /// Pre-fill the prompt input
        #[arg(long)]
        input: Option<String>,
        /// Start fresh-agent onboarding
        #[arg(long, hide = true)]
        onboard: bool,
        /// How tool calls render: full | collapsed | auto-collapsed | hidden
        #[arg(long, value_parser = parse_display_mode)]
        tools: Option<adam_tui::TerminalPartDisplayMode>,
        /// How reasoning renders: full | collapsed | auto-collapsed | hidden
        #[arg(long, value_parser = parse_display_mode)]
        reasoning: Option<adam_tui::TerminalPartDisplayMode>,
        /// How subagent sections render: full | collapsed | auto-collapsed | hidden
        #[arg(long, value_parser = parse_display_mode)]
        subagents: Option<adam_tui::TerminalPartDisplayMode>,
        /// How connection authorization renders: full | collapsed | auto-collapsed | hidden
        #[arg(long = "connection-auth", value_parser = parse_display_mode)]
        connection_auth: Option<adam_tui::TerminalPartDisplayMode>,
        /// Assistant header statistic: tokens | tokensPerSecond
        #[arg(long = "assistant-response-stats", value_parser = parse_stats_mode)]
        assistant_response_stats: Option<adam_tui::AssistantResponseStatsMode>,
        /// Model context window size, shown as a usage percentage
        #[arg(long = "context-size", value_parser = parse_context_size)]
        context_size: Option<u64>,
        /// Which server/agent logs to show: all | stderr | sandbox | none
        #[arg(long, value_parser = parse_logs_mode)]
        logs: Option<adam_tui::LogDisplayMode>,
    },
    /// Build the current adam application.
    Build {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Build with the release profile
        #[arg(long)]
        release: bool,
    },
    /// Deploy the agent to the linked target (links first if needed).
    Deploy {
        /// Run without interactive prompts
        #[arg(long)]
        non_interactive: bool,
        /// Confirm a non-interactive deployment
        #[arg(short = 'y', long)]
        yes: bool,
    },
    /// Link this directory to a deploy target (docker, systemd, fly or ssh).
    Link {
        /// Run without interactive prompts
        #[arg(long)]
        non_interactive: bool,
        /// Deployment name to bind (eve: Vercel project name or ID)
        #[arg(long, value_name = "name")]
        project: Option<String>,
        /// Deploy target: docker, systemd, fly or ssh
        #[arg(long)]
        target: Option<String>,
        /// Answer a link question with JSON; requires --non-interactive; repeatable.
        #[arg(long = "answer", value_name = "key=value", value_parser = parse_answer)]
        answer: Vec<(String, serde_json::Value)>,
    },
    /// Run evals against an adam agent.
    Eval {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Eval ids (or directory prefixes) to run (all discovered evals when omitted)
        eval_ids: Vec<String>,
        /// Remote agent URL (skip local host startup)
        #[arg(long, value_parser = parse_server_url)]
        url: Option<String>,
        /// Run only evals carrying a tag
        #[arg(long = "tag")]
        tags: Vec<String>,
        /// Skip evals carrying a tag
        #[arg(long = "exclude-tag")]
        exclude_tags: Vec<String>,
        /// Fail the exit code when any score falls below its threshold
        #[arg(long)]
        strict: bool,
        /// Print discovered evals without running them
        #[arg(long)]
        list: bool,
        /// Per-eval timeout in milliseconds
        #[arg(long)]
        timeout: Option<u64>,
        /// Max concurrent eval executions
        #[arg(long = "max-concurrency")]
        max_concurrency: Option<usize>,
        /// Output results as JSON
        #[arg(long)]
        json: bool,
        /// Write JUnit XML results to a file
        #[arg(long)]
        junit: Option<String>,
        /// Skip eval-defined reporters (e.g. Braintrust)
        #[arg(long = "skip-report")]
        skip_report: bool,
        /// Stream per-eval logs and workflow run IDs to stdout
        #[arg(long)]
        verbose: bool,
    },
    /// Serve an adam agent through stable ACP v1 over stdio.
    #[command(
        after_help = "Without a URL, adam supervises a local development server. You can also pass a bare URL, for example: adam acp https://example.com\nACP does not grant the agent access to the client's workspace or terminal."
    )]
    Acp {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Connect to an existing server URL
        #[arg(value_parser = parse_server_url)]
        url: Option<String>,
        /// Request header for a URL target, in "Name: value" form (repeatable)
        #[arg(short = 'H', long = "header", value_parser = parse_header)]
        header: Vec<(String, String)>,
    },
    /// Inspect local `adam dev` diagnostic logs (.adam/logs).
    Logs {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name", global = true)]
        agent: Option<String>,
        /// Log id (the most recent when omitted)
        logid: Option<String>,
        /// Prepend the log's environment dump
        #[arg(long)]
        dump: bool,
        /// Interleave session events from the local workflow store
        #[arg(long)]
        events: bool,
        #[command(subcommand)]
        action: Option<LogsAction>,
    },
    /// Show a local `adam dev` trace (the most recent when trace is omitted).
    Traces {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name", global = true)]
        agent: Option<String>,
        /// Trace id
        trace: Option<String>,
        /// Expand every span with all attributes and events
        #[arg(long)]
        verbose: bool,
        /// Output as JSON
        #[arg(long)]
        json: bool,
        #[command(subcommand)]
        action: Option<TracesAction>,
    },
    /// Print resolved application information.
    Info {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Output as JSON
        #[arg(long)]
        json: bool,
        /// Skip `cargo build` and use the existing binary and artifacts
        #[arg(long)]
        no_build: bool,
    },
    /// Change root agent model settings.
    Set {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Set the agent model (provider/model-id)
        #[arg(long, value_name = "model")]
        model: Option<String>,
        /// Set reasoning (provider-default|none|minimal|low|medium|high|xhigh)
        #[arg(long, value_name = "effort")]
        reasoning: Option<String>,
    },
    // At an agents/ workspace root without --agent, `start` serves every agent under /eve/<name>
    // behind one listener (`start::run_workspace`).
    /// Build the agent and serve it in the foreground.
    Start {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Build with the release profile
        #[arg(long)]
        release: bool,
        /// Host interface to bind (defaults to loopback)
        #[arg(long)]
        host: Option<String>,
        /// Port to listen on (defaults to $PORT, then 3000)
        #[arg(long, value_parser = parse_port_text, allow_hyphen_values = true)]
        port: Option<String>,
        /// Bind address (host:port); overrides --host and --port
        #[arg(long)]
        bind: Option<String>,
        /// Disable authored schedules on this production replica
        #[arg(long)]
        no_schedules: bool,
        /// Skip freezing the compiled manifest and run the built binary as-is
        #[arg(long)]
        no_build: bool,
    },
    /// Manage user-authored channels in the current project.
    Channels {
        #[command(subcommand)]
        action: ChannelsAction,
    },
    /// Create and build reusable adam extension packages.
    Extension {
        #[command(subcommand)]
        action: ExtensionAction,
    },
    /// Install a registry item; relative paths use the official adam registry.
    #[command(after_help = "Search the registry:\n  $ adam registry search <query>")]
    Add {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        item: Option<String>,
        /// Overwrite existing files.
        #[arg(short = 'o', long)]
        overwrite: bool,
        /// Run the item's setup flow without installing it.
        #[arg(long)]
        skip_install: bool,
        /// Skip the item's setup flow.
        #[arg(long)]
        skip_setup: bool,
        /// Run without interactive prompts
        #[arg(long)]
        non_interactive: bool,
        /// Answer a setup question with JSON; requires --non-interactive; repeat for multiple answers.
        #[arg(long = "answer", value_name = "key=value", value_parser = parse_answer)]
        answer: Vec<(String, serde_json::Value)>,
        /// Run setup and accept its recommended defaults.
        #[arg(short = 'y', long)]
        yes: bool,
    },
    /// Configure and browse extension and agent registry catalogs.
    Registry {
        #[command(subcommand)]
        action: RegistryAction,
    },
    /// Set up an adam integration.
    Integration {
        #[command(subcommand)]
        action: IntegrationAction,
    },
    /// Invoke an adam agent without a terminal UI.
    Invoke {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        /// Prompt, follow-up message, or answer to a pending input
        prompt: Option<String>,
        /// Invoke an existing server URL
        #[arg(short = 'u', long, value_parser = parse_server_url)]
        url: Option<String>,
        /// Request header for a URL target, in "Name: value" form (repeatable)
        #[arg(short = 'H', long = "header", value_parser = parse_header)]
        header: Vec<(String, String)>,
        /// Read a previous resumable result from stdin
        #[arg(long)]
        resume: bool,
        /// Print the invoke result JSON Schema and exit
        #[arg(long = "json-schema")]
        json_schema: bool,
    },
    /// Enable or disable CLI telemetry collection.
    Telemetry {
        #[command(subcommand)]
        action: TelemetryAction,
    },
}

#[derive(Subcommand)]
enum LogsAction {
    /// Print one diagnostic log (the most recent when logid is omitted).
    Show {
        /// Log id (the most recent when omitted)
        logid: Option<String>,
        /// Prepend the log's environment dump
        #[arg(long)]
        dump: bool,
        /// Interleave session events from the local workflow store
        #[arg(long)]
        events: bool,
    },
    /// List diagnostic logs, most recent first.
    Ls {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum TracesAction {
    /// List local traces, most recent first.
    Ls {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ChannelsAction {
    /// List user-authored channels in the current project.
    List {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ExtensionAction {
    /// Create a new adam extension package.
    Init {
        target: Option<String>,
        /// Accepted for compatibility; has no effect
        #[arg(short = 'y', long)]
        yes: bool,
        /// Use path dependencies on a local adam checkout instead of the release-tagged git crates
        #[arg(long, env = "ADAM_LOCAL_PATH")]
        adam_path: Option<String>,
    },
    /// Build the current package as an adam extension.
    Build,
}

#[derive(Subcommand)]
enum RegistryAction {
    /// Add registry namespace mappings to Cargo.toml.
    #[command(name = "add", visible_alias = "add-mapping")]
    AddMapping {
        #[arg(required = true)]
        registries: Vec<String>,
    },
    /// List items from all registries or one source.
    List {
        /// List items from one registry.
        #[arg(short = 'r', long, value_name = "SOURCE")]
        registry: Option<String>,
        /// Output as JSON
        #[arg(long)]
        json: bool,
    },
    /// Search all registries or one source.
    Search {
        query: String,
        /// Search one registry.
        #[arg(short = 'r', long, value_name = "SOURCE")]
        registry: Option<String>,
        /// Maximum results to return
        #[arg(long, value_name = "count", default_value_t = 10, value_parser = registry_cmd::parse_search_limit)]
        limit: usize,
        /// Output as JSON
        #[arg(long)]
        json: bool,
    },
    /// Inspect one registry item.
    #[command(name = "view", visible_alias = "show")]
    Show {
        item: String,
        /// Output the raw registry item as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum IntegrationAction {
    /// Run a built-in integration setup flow.
    Setup {
        /// Select an agent from an agents/ workspace
        #[arg(long, value_name = "name")]
        agent: Option<String>,
        kind: String,
        #[arg(short = 'y', long)]
        yes: bool,
        /// Overwrite files created by setup.
        #[arg(long)]
        force: bool,
        /// Run without interactive prompts.
        #[arg(long)]
        non_interactive: bool,
        /// Answer a setup question; requires --non-interactive.
        #[arg(long = "answer", value_name = "key=value", value_parser = parse_answer)]
        answer: Vec<(String, serde_json::Value)>,
    },
    /// List built-in integrations.
    List {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum TelemetryAction {
    /// Show whether telemetry collection is enabled.
    Status,
    /// Enable telemetry collection.
    Enable,
    /// Disable telemetry collection.
    Disable,
    /// Delivers one telemetry batch (the detached child a CLI run spawns on exit).
    #[command(hide = true)]
    Flush { payload: String },
}

/// `Cli::parse`, plus eve `runCli`'s usage-error hook: commander can reject `init` before its
/// action detects a coding agent, so a coding agent still gets the setup guide.
fn parse_cli() -> Cli {
    match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let usage_error = !matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp
                    | clap::error::ErrorKind::DisplayVersion
                    | clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            );
            finish_telemetry(if usage_error {
                telemetry::CommandOutcome::UsageError
            } else {
                telemetry::CommandOutcome::Success
            });
            let init = std::env::args().nth(1).as_deref() == Some("init");
            if usage_error
                && init
                && adam_setup::primitives::in_coding_agent(adam_setup::env::system_env().as_ref())
            {
                println!("{}", adam_setup::init_agent_instructions());
            }
            if error.kind() == clap::error::ErrorKind::DisplayVersion {
                // eve prints the bare installed version (`runCli(["--version"])`).
                println!("{}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            error.exit()
        }
    }
}

fn block_on<F: std::future::Future<Output = anyhow::Result<i32>>>(
    future: F,
) -> anyhow::Result<i32> {
    let runtime = tokio::runtime::Runtime::new()?;
    let result = runtime.block_on(future);
    // A command that returned while blocking work is still running (`adam dev` signalled during
    // its initial `cargo build`) must not wait for it on the way out.
    runtime.shutdown_timeout(std::time::Duration::from_millis(100));
    result
}

/// This run's CLI telemetry batch (`createEveCliTelemetry` in eve's `runCli`).
static TELEMETRY: std::sync::OnceLock<parking_lot::Mutex<telemetry::CliTelemetry>> =
    std::sync::OnceLock::new();

fn with_telemetry(f: impl FnOnce(&mut telemetry::CliTelemetry)) {
    if let Some(telemetry) = TELEMETRY.get() {
        f(&mut telemetry.lock());
    }
}

/// Records the outcome and hands the batch to the detached flush child.
fn finish_telemetry(outcome: telemetry::CommandOutcome) {
    with_telemetry(|telemetry| {
        telemetry.track_outcome(outcome);
        telemetry.flush();
    });
}

/// eve `dev`'s `trackDevContext`: a remote target when a URL was given, headless without the TUI.
fn track_dev_context(remote: bool, no_ui: bool) {
    with_telemetry(|telemetry| {
        telemetry.track_dev_context(
            if remote {
                telemetry::DevTarget::Remote
            } else {
                telemetry::DevTarget::Local
            },
            if no_ui {
                telemetry::DevUi::Headless
            } else {
                telemetry::DevUi::Tui
            },
        )
    });
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(code) = adam_sandbox::try_run_worker(&args) {
        std::process::exit(code);
    }
    // eve's namespaced logger writes `[eve:<namespace>] <message>` to `console.log`/`warn`/`error`
    // under `EVE_LOG_LEVEL`; the CLI binary's console is stdout, unfiltered here since
    // `adam_tracing::logging`'s own threshold check already gates what reaches this sink.
    adam_tracing::logging::set_console_sink(Some(std::sync::Arc::new(|_level, line, _fields| {
        println!("{line}");
    })));
    let command = telemetry::canonical_command(&args);
    let mut cli_telemetry = telemetry::CliTelemetry::new(env!("CARGO_PKG_VERSION"));
    cli_telemetry.track_command(command);
    if command != "telemetry" {
        cli_telemetry.notify(&mut |message| eprintln!("{message}"));
    }
    let _ = TELEMETRY.set(parking_lot::Mutex::new(cli_telemetry));
    // eve hands `trackSetupStep` / `trackSetupTerminal` to `init`, `extension init` and the
    // `dev --onboard` TUI; adam routes those flows' stages into this run's batch.
    telemetry::install_setup_sink(Some(std::sync::Arc::new(|event| {
        with_telemetry(|telemetry| telemetry.track_setup(event));
    })));

    let cli = parse_cli();
    let root = cli.cwd.clone().unwrap_or_else(|| {
        std::env::current_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| ".".into())
    });
    let setup_bridge: Box<dyn SetupBridge> = Box::new(AdamSetupBridge::default());
    let tui_bridge: Box<dyn TuiBridge> = Box::new(AdamTuiBridge::default());
    let dev_launcher = dev::RealLocalServerLauncher;

    let outcome = match cli.command {
        None => {
            // Bare `adam`: `dev` inside a resolvable project, `init` otherwise (`runCli`).
            if adam_cli::agent_command::bare_command(&root)
                == adam_cli::agent_command::BareCommand::Dev
            {
                track_dev_context(false, false);
                block_on(dev::run(
                    &agent_root(&root, None, true),
                    dev::DevOptions {
                        non_interactive_terminal: !adam_cli::link::has_interactive_terminal(),
                        ..dev::DevOptions::default()
                    },
                    setup_bridge.as_ref(),
                    tui_bridge.as_ref(),
                    &dev_launcher,
                ))
            } else {
                init::run(init::InitOptions {
                    root: root.clone(),
                    target: None,
                    model: None,
                    reasoning: None,
                    name: None,
                    // Bare `adam` is `adam init`, including its `ADAM_LOCAL_PATH` default.
                    adam_path: std::env::var("ADAM_LOCAL_PATH").ok(),
                    non_interactive: false,
                    with_web_chat: false,
                    agents: None,
                    answers: Default::default(),
                })
            }
        }
        Some(Command::Init {
            target,
            model,
            reasoning,
            name,
            adam_path,
            yes,
            channel_web,
            agents,
            non_interactive,
            answer,
        }) => init::run(init::InitOptions {
            root: root.clone(),
            target,
            model,
            reasoning,
            name,
            // Path dependencies are written into a manifest in another directory, so a relative
            // checkout path must be resolved against this process's working directory first.
            adam_path: adam_path.map(|path| {
                std::path::absolute(&path)
                    .map(|absolute| absolute.display().to_string())
                    .unwrap_or(path)
            }),
            non_interactive: yes || non_interactive,
            with_web_chat: channel_web,
            agents: agents.map(|names| names.0),
            answers: answer,
        }),
        Some(Command::Dev {
            agent,
            url,
            host,
            port,
            url_flag,
            header,
            no_ui,
            name,
            input,
            onboard,
            tools,
            reasoning,
            subagents,
            connection_auth,
            assistant_response_stats,
            context_size,
            logs,
        }) => block_on(dev::run(
            &{
                track_dev_context(url.is_some() || url_flag.is_some(), no_ui);
                agent_root(&root, agent.as_deref(), url.is_none() && url_flag.is_none())
            },
            dev::DevOptions {
                url: url_flag,
                bare_url: url,
                host,
                port,
                headers: header,
                no_ui,
                name,
                input,
                onboard,
                tools,
                reasoning,
                subagents,
                connection_auth,
                assistant_response_stats,
                context_size,
                logs,
                worker_env: Vec::new(),
                non_interactive_terminal: !adam_cli::link::has_interactive_terminal(),
                boot_row_output: None,
            },
            setup_bridge.as_ref(),
            tui_bridge.as_ref(),
            &dev_launcher,
        )),
        Some(Command::Build { agent, release }) => build::run(&root, release, agent.as_deref()),
        Some(Command::Deploy {
            non_interactive,
            yes,
        }) => match adam_cli::deploy::validate_deploy_project(std::path::Path::new(&root))
            .err()
            .or_else(|| {
                adam_cli::deploy::non_interactive_confirmation_error(non_interactive, yes)
                    .map(str::to_string)
            }) {
            Some(message) => {
                eprintln!("{message}");
                Ok(1)
            }
            None => setup_bridge.deploy(
                std::path::Path::new(&root),
                &DeployOptions {
                    non_interactive,
                    yes,
                },
            ),
        },
        Some(Command::Link {
            non_interactive,
            project,
            target,
            answer,
        }) => {
            let target = match target {
                Some(raw) => match DeployTargetKind::parse(&raw) {
                    Some(kind) => Some(kind),
                    None => {
                        eprintln!(
                            "unknown --target {raw:?}; expected docker, systemd, fly or ssh."
                        );
                        finish(Ok(1))
                    }
                },
                None => None,
            };
            adam_cli::link::run_link_command(
                std::path::Path::new(&root),
                setup_bridge.as_ref(),
                &LinkOptions {
                    target,
                    project,
                    non_interactive,
                    answers: SetupAnswers(answer),
                },
                adam_cli::link::has_interactive_terminal,
            )
        }
        Some(Command::Eval {
            agent,
            eval_ids,
            url,
            tags,
            exclude_tags,
            strict,
            list,
            timeout,
            max_concurrency,
            json,
            junit,
            skip_report,
            verbose,
        }) => eval::run(
            &agent_root(&root, agent.as_deref(), url.is_none()),
            eval::EvalOptions {
                eval_ids,
                url,
                tags,
                exclude_tags,
                strict,
                list,
                timeout_ms: timeout,
                max_concurrency,
                json,
                junit,
                skip_report,
                verbose,
            },
        ),
        Some(Command::Acp { agent, url, header }) => block_on(acp::run(
            &agent_root(&root, agent.as_deref(), url.is_none()),
            acp::AcpOptions {
                url,
                headers: header,
            },
        )),
        Some(Command::Logs {
            agent,
            logid,
            dump,
            events,
            action,
        }) => {
            let root = agent_root(&root, agent.as_deref(), true);
            match action {
                Some(LogsAction::Ls { json }) => logs::ls(&root, json),
                Some(LogsAction::Show {
                    logid: show_logid,
                    dump: show_dump,
                    events: show_events,
                }) => logs::show(
                    &root,
                    show_logid.or(logid),
                    show_dump || dump,
                    show_events || events,
                ),
                None => logs::show(&root, logid, dump, events),
            }
        }
        Some(Command::Traces {
            agent,
            trace,
            verbose,
            json,
            action,
        }) => block_on(async move {
            let root = agent_root(&root, agent.as_deref(), true);
            match action {
                Some(TracesAction::Ls { json }) => traces::ls(&root, json).await,
                None => traces::show(&root, trace, verbose, json).await,
            }
        }),
        Some(Command::Info {
            agent,
            json,
            no_build,
        }) => info::run(&agent_root(&root, agent.as_deref(), true), json, no_build),
        Some(Command::Set {
            agent,
            model,
            reasoning,
        }) => set::run(&agent_root(&root, agent.as_deref(), true), model, reasoning),
        Some(Command::Start {
            agent,
            release,
            host,
            port,
            bind,
            no_build,
            no_schedules,
        }) if agent.is_none()
            && matches!(
                adam_cli::agent_command::project_context(&root),
                Some(adam_discover::project_context::ProjectContext::Workspace { .. })
            ) =>
        {
            start::run_workspace(start::StartOptions {
                root: root.clone(),
                release,
                port,
                host,
                bind,
                no_build,
                no_schedules,
            })
        }
        Some(Command::Start {
            agent,
            release,
            host,
            port,
            bind,
            no_build,
            no_schedules,
        }) => start::run(start::StartOptions {
            root: agent_root(&root, agent.as_deref(), true),
            release,
            port,
            host,
            bind,
            no_build,
            no_schedules,
        }),
        Some(Command::Channels {
            action: ChannelsAction::List { agent, json },
        }) => channels::run(&agent_root(&root, agent.as_deref(), true), json),
        Some(Command::Extension { action }) => match action {
            ExtensionAction::Init {
                target,
                yes,
                adam_path,
            } => extension_cmd::init(&root, target, yes, adam_path),
            ExtensionAction::Build => extension_cmd::build(&root),
        },
        Some(Command::Add {
            agent,
            item,
            overwrite,
            skip_install,
            skip_setup,
            non_interactive,
            answer,
            yes,
        }) => match item {
            // `eve add` with no item prints its help (`add.outputHelp()`).
            None => {
                let mut command = <Cli as clap::CommandFactory>::command();
                // Building propagates the `adam` bin name into the subcommand's usage line.
                command.build();
                let help = command
                    .find_subcommand_mut("add")
                    .map(|add| add.render_help().to_string())
                    .unwrap_or_default();
                println!("{help}");
                Ok(0)
            }
            Some(item) => block_on(registry_cmd::add(
                &agent_root(&root, agent.as_deref(), true),
                item,
                registry_cmd::AddCliOptions {
                    overwrite,
                    skip_install,
                    skip_setup,
                    non_interactive,
                    yes,
                    answers: answer,
                },
            )),
        },
        Some(Command::Registry { action }) => block_on(async move {
            match action {
                RegistryAction::AddMapping { registries } => {
                    registry_cmd::registry_add_mapping(&root, registries).await
                }
                RegistryAction::List { registry, json } => {
                    registry_cmd::registry_list(&root, registry, json).await
                }
                RegistryAction::Search {
                    query,
                    registry,
                    limit,
                    json,
                } => registry_cmd::registry_search(&root, query, registry, limit, json).await,
                RegistryAction::Show { item, json } => {
                    registry_cmd::registry_show(&root, item, json).await
                }
            }
        }),
        Some(Command::Integration { action }) => match action {
            IntegrationAction::Setup {
                agent,
                kind,
                yes,
                force,
                non_interactive,
                answer,
            } => integration::setup(
                &agent_root(&root, agent.as_deref(), true),
                &kind,
                IntegrationSetupOptions {
                    yes,
                    force,
                    non_interactive,
                    answers: SetupAnswers(answer),
                },
                setup_bridge.as_ref(),
            ),
            IntegrationAction::List { json } => integration::list(json),
        },
        Some(Command::Invoke {
            agent,
            prompt,
            url,
            header,
            resume,
            json_schema,
        }) => block_on(invoke::run(
            &agent_root(&root, agent.as_deref(), url.is_none()),
            prompt,
            invoke::InvokeOptions {
                url,
                headers: header,
                resume,
                json_schema,
            },
        )),
        Some(Command::Telemetry { action }) => match action {
            TelemetryAction::Status => telemetry::status(),
            TelemetryAction::Enable => telemetry::enable(),
            TelemetryAction::Disable => telemetry::disable(),
            TelemetryAction::Flush { payload } => telemetry::flush(&payload),
        },
    };
    finish(outcome)
}

/// eve `agentCommand`'s `preAction` hook: the root an agent-scoped command runs against (the
/// selected member of an `agents/` workspace). A terminal gets eve's "Select an agent" prompt.
fn agent_root(root: &str, agent: Option<&str>, targets_local_agent: bool) -> String {
    let prompt = |names: &[String]| adam_cli::agent_command::terminal_agent_prompt(names);
    let prompt: adam_cli::agent_command::AgentPrompt<'_> =
        adam_cli::link::has_interactive_terminal()
            .then_some(&prompt as &dyn Fn(&[String]) -> anyhow::Result<String>);
    match adam_cli::agent_command::resolve_agent_root(root, agent, targets_local_agent, prompt) {
        Ok(root) => root,
        Err(error) => finish(Err(error)),
    }
}

fn finish(outcome: anyhow::Result<i32>) -> ! {
    finish_telemetry(match &outcome {
        Ok(_) => telemetry::CommandOutcome::Success,
        Err(_) => telemetry::CommandOutcome::Error,
    });
    match outcome {
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use clap::{CommandFactory, Parser};

    use super::Cli;

    #[test]
    fn init_short_non_interactive_matches_the_long_option() {
        for flag in ["-n", "--non-interactive"] {
            let parsed = Cli::try_parse_from(["adam", "init", "my-agent", flag]).unwrap();
            assert!(matches!(
                parsed.command,
                Some(super::Command::Init {
                    target: Some(target),
                    non_interactive: true,
                    yes: false,
                    ..
                }) if target == "my-agent"
            ));
        }
        let parsed = Cli::try_parse_from(["adam", "init", "my-agent"]).unwrap();
        assert!(matches!(
            parsed.command,
            Some(super::Command::Init {
                non_interactive: false,
                yes: false,
                ..
            })
        ));
    }

    fn command_paths(command: &clap::Command, parent: &str, paths: &mut BTreeSet<String>) {
        let path = if parent.is_empty() {
            command.get_name().to_string()
        } else {
            format!("{parent}:{}", command.get_name())
        };
        paths.insert(path.clone());
        for child in command.get_subcommands() {
            command_paths(child, &path, paths);
        }
    }

    /// eve `cli/run.test.ts`: "keeps telemetry's command allowlist aligned with registered
    /// commands". eve's commander program includes hidden subcommands in `program.commands`, so
    /// its check unions the telemetry allowlist with `internalCliCommandPaths`; clap's
    /// `get_subcommands()` is the same (`#[command(hide = true)]` only affects `--help`), so
    /// `telemetry:flush` shows up on both sides once unioned in here.
    #[test]
    fn keeps_telemetrys_command_allowlist_aligned_with_registered_commands() {
        let mut registered = BTreeSet::new();
        for command in Cli::command().get_subcommands() {
            command_paths(command, "", &mut registered);
        }
        let mut allowlisted: BTreeSet<String> = super::telemetry::command_input_paths()
            .map(str::to_string)
            .collect();
        allowlisted.insert("telemetry:flush".to_string());
        assert_eq!(registered, allowlisted);
    }

    /// Regression test for an adam-specific design decision, not a port: eve's current
    /// `register-integration-commands.test.ts` ("hides the registry-owned command group") fully
    /// hides `integration`/`setup`/`connect` from `--help`, but adam deliberately keeps
    /// `integration setup` documented and discoverable (see `integration.rs`'s module doc), so
    /// that case is eve-only. This only checks the `connect` half still holds: the `integration`
    /// subcommand's help documents `setup` and never mentions a `connect` subcommand, since adam
    /// has no CLI-driven `connect` step (see `integration.rs`'s module doc for why
    /// `integration-connect.test.ts` is adapted).
    #[test]
    fn integration_help_documents_setup_and_hides_connect() {
        let mut integration = Cli::command()
            .get_subcommands()
            .find(|command| command.get_name() == "integration")
            .cloned()
            .expect("integration subcommand is registered");
        let help = integration.render_long_help().to_string();
        assert!(help.contains("setup"), "{help}");
        assert!(!help.contains("connect"), "{help}");
    }
}
