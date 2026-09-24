//! Anonymous CLI telemetry (`cli/telemetry/index.ts`) and `adam telemetry
//! status|enable|disable|flush` (`cli/telemetry/command.ts`).
//!
//! Each CLI run collects a small batch of allowlisted events (the canonical command path, never
//! its arguments; version, platform and architecture; dev target and UI; setup-flow stages; the
//! outcome) plus an anonymous installation id and a salted project hash, and hands the batch to a
//! detached `adam telemetry flush <payload>` child that runs with telemetry disabled, so delivery
//! never delays or affects the command.
//!
//! Opt-out, as in eve: `adam telemetry disable` persists the choice (see [`preference`]), and
//! `EVE_TELEMETRY_DISABLED=1` disables it for one run. `EVE_TELEMETRY_DEBUG=1` prints the batch
//! to stderr instead of sending it. Unlike eve, which posts to Vercel's collector by default,
//! adam ships no collector: a batch is only delivered when `EVE_TELEMETRY_ENDPOINT` names one,
//! and without it no child is spawned and no first-run notice is shown.

pub mod flush;
pub mod identity;
pub mod preference;

use std::path::PathBuf;
use std::sync::Arc;

use serde::Serialize;

use self::flush::TELEMETRY_ENDPOINT_ENV;
use self::identity::{
    TelemetryIdentity, create_telemetry_identity, is_ephemeral_telemetry_environment,
    resolve_telemetry_project_id,
};
use self::preference::{
    TelemetryPreference, config_path, mark_telemetry_notified, read_or_create_telemetry_identity,
    read_telemetry_preference, set_telemetry_enabled,
};

/// Disables telemetry for one run when set to a non-empty value.
pub const TELEMETRY_DISABLED_ENV: &str = "EVE_TELEMETRY_DISABLED";
/// Prints the batch to stderr instead of delivering it.
pub const TELEMETRY_DEBUG_ENV: &str = "EVE_TELEMETRY_DEBUG";

/// One telemetry event on the wire.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CliTelemetryEvent {
    pub id: String,
    pub event_time: i64,
    pub key: String,
    pub value: String,
}

macro_rules! wire_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $wire:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $name { $($variant),+ }
        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),+ }
            }
            /// The value for a wire name.
            pub fn parse(value: &str) -> Option<Self> {
                match value { $($wire => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

wire_enum!(
    /// Which setup flow a stage belongs to.
    SetupFlow { Init => "init", ExtensionInit => "extension_init", Onboarding => "onboarding" }
);
wire_enum!(
    /// A setup stage.
    SetupStep {
        ResolveTarget => "resolve_target",
        Scaffold => "scaffold",
        InstallDependencies => "install_dependencies",
        InitializeGit => "initialize_git",
        Handoff => "handoff",
        ConnectionReady => "connection_ready",
        FirstResponse => "first_response",
        ModelProvider => "model_provider",
        ModelSettings => "model_settings",
        RegistryChannels => "registry_channels",
        RegistryIntegrations => "registry_integrations",
        RegistryReview => "registry_review",
        RegistryInstall => "registry_install",
    }
);
wire_enum!(
    /// How a setup flow ended.
    SetupTerminalResult { Completed => "completed", Cancelled => "cancelled", Error => "error" }
);
wire_enum!(
    /// A bounded, non-sensitive reason for a failed setup terminal event.
    SetupFailureCode {
        TargetResolution => "target_resolution",
        TargetConflict => "target_conflict",
        TargetInvalid => "target_invalid",
        TargetFilesystem => "target_filesystem",
        WorkspaceInput => "workspace_input",
        Scaffolding => "scaffolding",
        PackageManagerNotFound => "package_manager_not_found",
        PackageManagerStartFailed => "package_manager_start_failed",
        WorkspaceProbeFailed => "workspace_probe_failed",
        WorkspaceProbeUnrecognized => "workspace_probe_unrecognized",
        DependencyInstallation => "dependency_installation",
        GitInitialization => "git_initialization",
        Handoff => "handoff",
        Onboarding => "onboarding",
    }
);
wire_enum!(
    /// Whether `adam dev` targets a local or remote agent.
    DevTarget { Local => "local", Remote => "remote" }
);
wire_enum!(
    /// Whether `adam dev` runs the TUI or headless.
    DevUi { Tui => "tui", Headless => "headless" }
);
wire_enum!(
    /// How the command ended.
    CommandOutcome { Success => "success", UsageError => "usage_error", Error => "error" }
);

/// `trackSetupStep` input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetupStepEvent {
    pub flow: SetupFlow,
    pub step: SetupStep,
    pub registry_selected_count: Option<u64>,
}

/// `trackSetupTerminal` input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetupTerminalEvent {
    pub flow: SetupFlow,
    pub step: SetupStep,
    pub result: SetupTerminalResult,
    pub failure_code: Option<SetupFailureCode>,
}

/// A setup-flow stage reported by `init`, `extension init` or `dev --onboard` (eve passes
/// `telemetry.trackSetupStep` / `trackSetupTerminal` into those flows as callbacks).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupEvent {
    Step(SetupStepEvent),
    Terminal(SetupTerminalEvent),
}

/// Receives the setup stages of this run.
pub type SetupSink = Arc<dyn Fn(SetupEvent) + Send + Sync>;

static SETUP_SINK: parking_lot::RwLock<Option<SetupSink>> = parking_lot::const_rwlock(None);

/// Installs (or, with `None`, removes) where this process's setup stages go. The `adam` binary
/// installs its run's [`CliTelemetry`] batch; without a sink, stages are dropped.
pub fn install_setup_sink(sink: Option<SetupSink>) {
    *SETUP_SINK.write() = sink;
}

fn emit_setup(event: SetupEvent) {
    let sink = SETUP_SINK.read().clone();
    if let Some(sink) = sink {
        sink(event);
    }
}

/// `trackSetupStep({ flow, step })`.
pub fn track_setup_step(flow: SetupFlow, step: SetupStep) {
    emit_setup(SetupEvent::Step(SetupStepEvent {
        flow,
        step,
        registry_selected_count: None,
    }));
}

/// `trackSetupTerminal({ flow, step, result, failureCode })`.
pub fn track_setup_terminal(
    flow: SetupFlow,
    step: SetupStep,
    result: SetupTerminalResult,
    failure_code: Option<SetupFailureCode>,
) {
    emit_setup(SetupEvent::Terminal(SetupTerminalEvent {
        flow,
        step,
        result,
        failure_code,
    }));
}

/// The `adam dev --onboard` TUI's onboarding reporter (eve's `onOnboardingStep:
/// telemetry.trackSetupStep` / `onOnboardingTerminal: telemetry.trackSetupTerminal`), routing
/// its stages into the `onboarding` setup flow. Names outside the bounded vocabulary are
/// dropped.
pub fn onboarding_reporter() -> adam_tui::OnboardingReporter {
    adam_tui::OnboardingReporter {
        step: Arc::new(|step| {
            if let Some(step) = SetupStep::parse(step) {
                track_setup_step(SetupFlow::Onboarding, step);
            }
        }),
        terminal: Arc::new(|step, result| {
            if let (Some(step), Some(result)) =
                (SetupStep::parse(step), SetupTerminalResult::parse(result))
            {
                track_setup_terminal(SetupFlow::Onboarding, step, result, None);
            }
        }),
    }
}

fn setup_failure_code(step: SetupStep) -> SetupFailureCode {
    match step {
        SetupStep::ResolveTarget => SetupFailureCode::TargetResolution,
        SetupStep::Scaffold => SetupFailureCode::Scaffolding,
        SetupStep::InstallDependencies | SetupStep::RegistryInstall => {
            SetupFailureCode::DependencyInstallation
        }
        SetupStep::InitializeGit => SetupFailureCode::GitInitialization,
        SetupStep::Handoff => SetupFailureCode::Handoff,
        SetupStep::ConnectionReady
        | SetupStep::FirstResponse
        | SetupStep::ModelProvider
        | SetupStep::ModelSettings
        | SetupStep::RegistryChannels
        | SetupStep::RegistryIntegrations
        | SetupStep::RegistryReview => SetupFailureCode::Onboarding,
    }
}

/// Command paths telemetry may record (`CLI_TELEMETRY_COMMANDS`): input path → recorded value.
const CLI_TELEMETRY_COMMANDS: &[(&str, &str)] = &[
    ("acp", "acp"),
    ("add", "add"),
    ("build", "build"),
    ("channels", "channels"),
    ("channels:list", "channels:list"),
    ("deploy", "deploy"),
    ("dev", "dev"),
    ("eval", "eval"),
    ("extension", "extension"),
    ("extension:build", "extension:build"),
    ("extension:init", "extension:init"),
    ("info", "info"),
    ("init", "init"),
    ("integration", "integration"),
    ("integration:list", "integration:list"),
    ("integration:setup", "integration:setup"),
    ("invoke", "invoke"),
    ("link", "link"),
    ("logs", "logs:show"),
    ("logs:ls", "logs:ls"),
    ("logs:show", "logs:show"),
    ("registry", "registry"),
    ("registry:add", "registry:add"),
    ("registry:list", "registry:list"),
    ("registry:search", "registry:search"),
    ("registry:view", "registry:view"),
    ("set", "set"),
    ("start", "start"),
    ("telemetry", "telemetry"),
    ("telemetry:disable", "telemetry:disable"),
    ("telemetry:enable", "telemetry:enable"),
    ("telemetry:status", "telemetry:status"),
    ("traces", "traces:show"),
    ("traces:ls", "traces:ls"),
];

fn allowlisted(path: &str) -> Option<&'static str> {
    CLI_TELEMETRY_COMMANDS
        .iter()
        .find(|(input, _)| *input == path)
        .map(|(_, recorded)| *recorded)
}

/// The input command paths `CLI_TELEMETRY_COMMANDS` recognizes (`cliTelemetryCommandPaths`):
/// every clap subcommand path telemetry may see, before its recorded-value substitution.
pub fn command_input_paths() -> impl Iterator<Item = &'static str> {
    CLI_TELEMETRY_COMMANDS.iter().map(|(input, _)| *input)
}

/// The allowlisted command path for `argv` (arguments after the binary name); it never includes
/// user input.
pub fn canonical_command(argv: &[String]) -> &'static str {
    match argv.first().map(String::as_str) {
        Some("--help" | "-h") => return "help",
        Some("--version" | "-V") => return "version",
        _ => {}
    }
    let Some(command_index) = argv.iter().position(|argument| !argument.starts_with('-')) else {
        return "dev";
    };
    let command = argv[command_index].as_str();
    if command.starts_with("http://") || command.starts_with("https://") {
        return "dev";
    }
    if let Some(nested) = argv[command_index + 1..]
        .iter()
        .find(|argument| !argument.starts_with('-'))
        && let Some(recorded) = allowlisted(&format!("{command}:{nested}"))
    {
        return recorded;
    }
    allowlisted(command).unwrap_or("unknown")
}

/// Everything telemetry touches outside its own state: the environment, the durable preference
/// and identity, the terminal, the clock, and the flush child. [`SystemTelemetryHost`] is the
/// real one; tests substitute a recording fake (eve mocks the same modules with `vi.mock`).
pub trait TelemetryHost: Send + Sync {
    fn env(&self, key: &str) -> Option<String>;
    fn read_preference(&self) -> TelemetryPreference;
    /// Persists the opt-in/opt-out choice (`adam telemetry enable|disable`).
    fn set_preference_enabled(&self, enabled: bool) -> anyhow::Result<()>;
    fn read_or_create_identity(&self) -> anyhow::Result<TelemetryIdentity>;
    fn create_identity(&self) -> TelemetryIdentity;
    fn is_ephemeral(&self) -> bool;
    fn resolve_project_id(&self, identity: &TelemetryIdentity) -> String;
    fn mark_notified(&self) -> anyhow::Result<()>;
    fn stdin_is_tty(&self) -> bool;
    fn stderr_is_tty(&self) -> bool;
    fn write_stderr(&self, text: &str);
    /// Starts the detached flush child with `args` and the extra `env` overrides.
    fn spawn_flush(&self, args: Vec<String>, env: Vec<(String, String)>) -> anyhow::Result<()>;
    fn now_ms(&self) -> i64;
    fn random_id(&self) -> String;
    fn platform(&self) -> &'static str;
    fn arch(&self) -> &'static str;
}

/// The real host: process environment, the platform config file, the current executable.
#[derive(Default)]
pub struct SystemTelemetryHost;

fn process_env(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

fn preference_path() -> Option<PathBuf> {
    config_path(&process_env)
}

impl TelemetryHost for SystemTelemetryHost {
    fn env(&self, key: &str) -> Option<String> {
        process_env(key)
    }
    fn read_preference(&self) -> TelemetryPreference {
        read_telemetry_preference(preference_path().as_deref())
    }
    fn set_preference_enabled(&self, enabled: bool) -> anyhow::Result<()> {
        let path = preference_path().ok_or_else(|| anyhow::anyhow!("no home directory"))?;
        set_telemetry_enabled(&path, enabled)
    }
    fn read_or_create_identity(&self) -> anyhow::Result<TelemetryIdentity> {
        let path = preference_path().ok_or_else(|| anyhow::anyhow!("no home directory"))?;
        read_or_create_telemetry_identity(&path)
    }
    fn create_identity(&self) -> TelemetryIdentity {
        create_telemetry_identity()
    }
    fn is_ephemeral(&self) -> bool {
        is_ephemeral_telemetry_environment(&process_env)
    }
    fn resolve_project_id(&self, identity: &TelemetryIdentity) -> String {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        resolve_telemetry_project_id(identity, &cwd, process_env("REPOSITORY_URL"))
    }
    fn mark_notified(&self) -> anyhow::Result<()> {
        let path = preference_path().ok_or_else(|| anyhow::anyhow!("no home directory"))?;
        mark_telemetry_notified(
            &path,
            &chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        )
    }
    fn stdin_is_tty(&self) -> bool {
        use std::io::IsTerminal;
        std::io::stdin().is_terminal()
    }
    fn stderr_is_tty(&self) -> bool {
        use std::io::IsTerminal;
        std::io::stderr().is_terminal()
    }
    fn write_stderr(&self, text: &str) {
        use std::io::Write;
        let _ = std::io::stderr().write_all(text.as_bytes());
    }
    fn spawn_flush(&self, args: Vec<String>, env: Vec<(String, String)>) -> anyhow::Result<()> {
        let mut command = std::process::Command::new(std::env::current_exe()?);
        command
            .args(args)
            .envs(env)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        command.spawn()?;
        Ok(())
    }
    fn now_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
    fn random_id(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
    fn platform(&self) -> &'static str {
        match std::env::consts::OS {
            "macos" => "darwin",
            "windows" => "win32",
            other => other,
        }
    }
    fn arch(&self) -> &'static str {
        match std::env::consts::ARCH {
            "x86_64" => "x64",
            "aarch64" => "arm64",
            "x86" => "ia32",
            other => other,
        }
    }
}

/// One CLI run's telemetry batch (`createEveCliTelemetry`).
pub struct CliTelemetry {
    host: Arc<dyn TelemetryHost>,
    events: Vec<CliTelemetryEvent>,
    session_id: String,
    setup_events: Vec<CliTelemetryEvent>,
    active_setup: Option<(SetupFlow, SetupStep)>,
    setup_terminal_recorded: bool,
}

impl CliTelemetry {
    pub fn new(version: &str) -> Self {
        Self::with_host(version, Arc::new(SystemTelemetryHost))
    }

    pub fn with_host(version: &str, host: Arc<dyn TelemetryHost>) -> Self {
        let mut telemetry = Self {
            session_id: host.random_id(),
            host,
            events: Vec::new(),
            setup_events: Vec::new(),
            active_setup: None,
            setup_terminal_recorded: false,
        };
        let stdin_is_tty = if telemetry.host.stdin_is_tty() {
            "true"
        } else {
            "false"
        };
        telemetry.events = vec![
            telemetry.event("version", version),
            telemetry.event("platform", telemetry.host.platform()),
            telemetry.event("arch", telemetry.host.arch()),
            telemetry.event("stdin_is_tty", stdin_is_tty),
        ];
        telemetry
    }

    fn event(&self, key: &str, value: &str) -> CliTelemetryEvent {
        CliTelemetryEvent {
            id: self.host.random_id(),
            event_time: self.host.now_ms(),
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    fn env_set(&self, key: &str) -> bool {
        self.host.env(key).is_some_and(|value| !value.is_empty())
    }

    fn endpoint(&self) -> Option<String> {
        self.host
            .env(TELEMETRY_ENDPOINT_ENV)
            .filter(|value| !value.is_empty())
    }

    fn is_enabled(&self) -> bool {
        !self.env_set(TELEMETRY_DISABLED_ENV) && self.host.read_preference().enabled
    }

    pub fn track_command(&mut self, command: &str) {
        let event = self.event("command", command);
        self.events.push(event);
    }

    pub fn track_dev_context(&mut self, target: DevTarget, ui: DevUi) {
        let target = self.event("target", target.as_str());
        let ui = self.event("ui", ui.as_str());
        self.events.extend([target, ui]);
    }

    pub fn track_setup_step(&mut self, input: SetupStepEvent) {
        self.active_setup = Some((input.flow, input.step));
        let flow = self.event("setup_flow", input.flow.as_str());
        let step = self.event("setup_step", input.step.as_str());
        self.setup_events.extend([flow, step]);
        if let Some(count) = input.registry_selected_count {
            let count = self.event("registry_selected_count", &count.to_string());
            self.setup_events.push(count);
        }
    }

    pub fn track_setup_terminal(&mut self, input: SetupTerminalEvent) {
        self.setup_terminal_recorded = true;
        let flow = self.event("setup_flow", input.flow.as_str());
        let step = self.event("setup_terminal_step", input.step.as_str());
        let result = self.event("setup_terminal_result", input.result.as_str());
        self.setup_events.extend([flow, step, result]);
        if input.result == SetupTerminalResult::Error {
            let code = input
                .failure_code
                .unwrap_or_else(|| setup_failure_code(input.step));
            let code = self.event("setup_failure_code", code.as_str());
            self.setup_events.push(code);
        }
    }

    /// Records one [`SetupEvent`].
    pub fn track_setup(&mut self, event: SetupEvent) {
        match event {
            SetupEvent::Step(input) => self.track_setup_step(input),
            SetupEvent::Terminal(input) => self.track_setup_terminal(input),
        }
    }

    pub fn track_outcome(&mut self, outcome: CommandOutcome) {
        if let Some((flow, step)) = self.active_setup
            && !self.setup_terminal_recorded
        {
            self.track_setup_terminal(SetupTerminalEvent {
                flow,
                step,
                result: if outcome == CommandOutcome::Success {
                    SetupTerminalResult::Completed
                } else {
                    SetupTerminalResult::Error
                },
                failure_code: None,
            });
        }
        let event = self.event("outcome", outcome.as_str());
        self.events.push(event);
    }

    /// Prints the one-time notice on an interactive terminal and persists that it was shown.
    pub fn notify(&self, log: &mut dyn FnMut(&str)) {
        if self.env_set(TELEMETRY_DISABLED_ENV) || self.endpoint().is_none() {
            return;
        }
        let preference = self.host.read_preference();
        if !preference.enabled || preference.notified || !self.host.stderr_is_tty() {
            return;
        }
        log(concat!(
            "Attention: adam collects anonymous CLI telemetry to improve the command-line interface.\n",
            "Disable it with `adam telemetry disable`, or for one command set EVE_TELEMETRY_DISABLED=1."
        ));
        // Failing to persist the notice must not affect the command.
        let _ = self.host.mark_notified();
    }

    /// Hands the batch to a detached, telemetry-disabled `adam telemetry flush` child (or prints
    /// it under `EVE_TELEMETRY_DEBUG`). Never fails and never blocks on delivery.
    pub fn flush(&mut self) {
        if self.events.is_empty() || !self.is_enabled() {
            return;
        }
        let debug = self.env_set(TELEMETRY_DEBUG_ENV);
        // Without a collector there is nothing to deliver, so no identity is created or stored.
        if !debug && self.endpoint().is_none() {
            return;
        }
        let ephemeral = self.host.is_ephemeral();
        let identity = if ephemeral {
            self.host.create_identity()
        } else {
            match self.host.read_or_create_identity() {
                Ok(identity) => identity,
                Err(_) => return,
            }
        };
        let identity_kind = self.event(
            "identity_kind",
            if ephemeral { "ephemeral" } else { "persistent" },
        );
        let installation = self.event("installation_id", &identity.installation_id);
        let project = self.event("project_id", &self.host.resolve_project_id(&identity));
        self.events.extend([identity_kind, installation, project]);
        self.events.append(&mut self.setup_events);
        let Ok(events_json) = serde_json::to_string(&self.events) else {
            return;
        };
        if debug {
            self.host
                .write_stderr(&format!("[adam telemetry] {events_json}\n"));
            return;
        }
        let payload = serde_json::json!({ "events": self.events, "sessionId": self.session_id });
        // Telemetry must never affect command output or exit status.
        let _ = self.host.spawn_flush(
            vec!["telemetry".into(), "flush".into(), payload.to_string()],
            vec![(TELEMETRY_DISABLED_ENV.into(), "1".into())],
        );
    }

    /// The events recorded so far (for tests and debugging).
    pub fn events(&self) -> &[CliTelemetryEvent] {
        &self.events
    }
}

/// `adam telemetry status` (`showEveTelemetryStatus`), against an injected host and log sink.
pub fn status_with(host: &dyn TelemetryHost, log: &mut dyn FnMut(&str)) -> anyhow::Result<i32> {
    let preference = host.read_preference();
    log(&format!(
        "Telemetry status: {}",
        if preference.enabled {
            "Enabled"
        } else {
            "Disabled"
        }
    ));
    Ok(0)
}

/// `adam telemetry status`.
pub fn status() -> anyhow::Result<i32> {
    status_with(&SystemTelemetryHost, &mut |line| println!("{line}"))
}

/// `adam telemetry enable` (`enableEveTelemetry`), against an injected host and log sink.
pub fn enable_with(host: &dyn TelemetryHost, log: &mut dyn FnMut(&str)) -> anyhow::Result<i32> {
    host.set_preference_enabled(true)?;
    log("Telemetry collection enabled.");
    Ok(0)
}

/// `adam telemetry enable`.
pub fn enable() -> anyhow::Result<i32> {
    enable_with(&SystemTelemetryHost, &mut |line| println!("{line}"))
}

/// `adam telemetry disable` (`disableEveTelemetry`), against an injected host and log sink.
pub fn disable_with(host: &dyn TelemetryHost, log: &mut dyn FnMut(&str)) -> anyhow::Result<i32> {
    host.set_preference_enabled(false)?;
    log("Telemetry collection disabled. No data will be collected from this machine.");
    Ok(0)
}

/// `adam telemetry disable`.
pub fn disable() -> anyhow::Result<i32> {
    disable_with(&SystemTelemetryHost, &mut |line| println!("{line}"))
}

/// The hidden `adam telemetry flush <payload>` command the detached child runs.
pub fn flush(payload: &str) -> anyhow::Result<i32> {
    let endpoint = process_env(TELEMETRY_ENDPOINT_ENV).filter(|value| !value.is_empty());
    if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        runtime.block_on(flush::flush_cli_telemetry(payload, endpoint.as_deref()));
    }
    Ok(0)
}
