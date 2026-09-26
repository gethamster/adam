//! Port of eve's `cli/dev/tui/tui.ts`: the entry point `adam dev` calls.
//!
//! [`TuiOptions`] and [`run_tui`] are the surface `adam-cli` programs against; [`run_tui`] wires
//! [`crate::runner`] to the target's server through [`crate::client_turns::ClientTurnSource`]
//! (an `adam-client` session) unless the caller supplies its own `turns`. `setup` defaults to
//! [`unavailable_bridge`]; `adam-cli`'s `AdamTuiBridge` passes a real
//! `adam_cli::setup_tui_bridge::AdamSetupTuiBridge` instead.

use std::sync::Arc;

use crate::env::Ambient;
use crate::errors::TuiResult;
use crate::runner::TurnSource;
use crate::screen::Screen;
use crate::setup_bridge::{SharedSetupBridge, unavailable_bridge};
use crate::target::DevelopmentTuiTarget;
use crate::terminal_input::TerminalEventStream;
use crate::theme::Theme;
use crate::trace_store::{SharedTraceStore, unavailable_trace_store};
use crate::types::TuiDisplayOptions;

/// Everything `adam dev` hands the TUI (eve's `RunDevelopmentTuiInput`).
pub struct TuiOptions {
    /// The local server or remote URL used by this TUI session.
    pub target: DevelopmentTuiTarget,
    /// Display options (`--tools`, `--reasoning`, `--logs`, the title, the context size).
    pub display: TuiDisplayOptions,
    /// Additional request headers sent by this TUI client.
    pub headers: Vec<(String, String)>,
    /// Text to seed the prompt input with after the UI launches. Applies to the first prompt
    /// only.
    pub initial_input: Option<String>,
    /// Explicit fresh-agent onboarding handoff from `adam init`.
    pub onboard: bool,
    /// Onboarding telemetry callback (eve's `onOnboardingStep` / `onOnboardingTerminal`).
    pub on_onboarding: Option<crate::runner::OnboardingReporter>,
    /// Glyphs and colors.
    pub theme: Theme,
    /// Clock, sleeper and environment.
    pub ambient: Ambient,
    /// The setup wizard / `/deploy` seam. Defaults to [`unavailable_bridge`].
    pub setup: SharedSetupBridge,
    /// The `/traces` seam. Defaults to [`unavailable_trace_store`].
    pub traces: SharedTraceStore,
    /// Where turns come from. `None` opens a
    /// [`crate::client_turns::ClientTurnSource`] against `target`'s server URL with `headers`.
    pub turns: Option<Arc<dyn TurnSource>>,
    /// The surface to paint on. `None` opens the real terminal.
    pub screen: Option<Box<dyn Screen + Send>>,
    /// A terminal event source to read keys from in place of the host terminal's. `None` puts
    /// the host terminal in raw mode and reads its own events.
    pub events: Option<TerminalEventStream>,
    /// The local dev host's captured output and diagnostic recorder.
    pub dev_host: crate::dev_host::DevHost,
    /// eve's `DevBootProgressReporter`: reported around this session's own boot phases (for
    /// example connecting to the target agent), on top of whatever local-server boot phases the
    /// caller already reported through the same callback before handing it here.
    pub on_boot_progress: Option<crate::runner::BootProgressFn>,
}

impl std::fmt::Debug for TuiOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TuiOptions")
            .field("target", &self.target)
            .field("display", &self.display)
            .field("initial_input", &self.initial_input)
            .field("onboard", &self.onboard)
            .finish_non_exhaustive()
    }
}

impl TuiOptions {
    /// Options for `target` with everything else defaulted.
    #[must_use]
    pub fn new(target: DevelopmentTuiTarget) -> Self {
        Self {
            target,
            display: TuiDisplayOptions::default(),
            headers: Vec::new(),
            initial_input: None,
            onboard: false,
            on_onboarding: None,
            theme: Theme::new(),
            ambient: Ambient::system(),
            setup: unavailable_bridge(),
            traces: unavailable_trace_store(),
            turns: None,
            screen: None,
            events: None,
            dev_host: crate::dev_host::DevHost::default(),
            on_boot_progress: None,
        }
    }

    /// Installs the setup bridge `adam-cli` supplies.
    #[must_use]
    pub fn with_setup(mut self, setup: SharedSetupBridge) -> Self {
        self.setup = setup;
        self
    }

    /// Installs the trace store `adam-cli` supplies.
    #[must_use]
    pub fn with_traces(mut self, traces: SharedTraceStore) -> Self {
        self.traces = traces;
        self
    }

    /// The prompt-command target this session speaks.
    #[must_use]
    pub fn command_target(&self) -> crate::prompt_commands::PromptCommandTarget {
        if self.target.is_remote() {
            crate::prompt_commands::PromptCommandTarget::Remote
        } else {
            crate::prompt_commands::PromptCommandTarget::Local
        }
    }

    /// The title the header shows.
    #[must_use]
    pub fn title(&self) -> Option<String> {
        crate::target::resolve_tui_title(self.display.name.as_deref(), &self.target)
    }
}

/// Runs the `adam dev` terminal UI against the configured target until the user exits.
///
/// The configured client is handed to the runner so its subagent child-session streams inherit
/// the same auth. Turn-dispatch failures are formatted into the inline error region rather than
/// crashing the command.
pub async fn run_tui(options: TuiOptions) -> TuiResult<()> {
    let command_target = options.command_target();
    let turns = options.turns.unwrap_or_else(|| {
        Arc::new(crate::client_turns::ClientTurnSource::for_server(
            options.target.server_url(),
            options.headers.clone(),
            options.ambient.sleeper.clone(),
            !options.target.is_remote(),
        ))
    });
    let mut runner_options = crate::runner::RunnerOptions::new(options.target);
    runner_options.turns = Some(turns);
    runner_options.screen = options.screen;
    runner_options.events = options.events;
    runner_options.display = options.display;
    runner_options.headers = options.headers;
    runner_options.initial_input = options.initial_input;
    runner_options.onboard = options.onboard;
    runner_options.on_onboarding = options.on_onboarding;
    runner_options.theme = options.theme;
    runner_options.ambient = options.ambient;
    runner_options.setup = options.setup;
    runner_options.traces = options.traces;
    runner_options.dev_host = options.dev_host;
    runner_options.on_boot_progress = options.on_boot_progress;
    runner_options.available_prompt_commands =
        crate::prompt_commands::prompt_commands_for(command_target);
    crate::runner::Runner::new(runner_options).run().await
}

/// A shared handle to the options, for the parts of the TUI that outlive one turn.
pub type SharedTuiOptions = Arc<TuiOptions>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompt_commands::PromptCommandTarget;
    use crate::target::DevelopmentTargetBase;

    fn base() -> DevelopmentTargetBase {
        DevelopmentTargetBase {
            server_url: "http://127.0.0.1:3000".into(),
            workspace_root: "/home/me/my-agent".into(),
            agent_root: None,
        }
    }

    #[test]
    fn local_targets_get_the_local_command_set() {
        let options = TuiOptions::new(DevelopmentTuiTarget::Local(base()));
        assert_eq!(options.command_target(), PromptCommandTarget::Local);
        assert_eq!(options.title().as_deref(), Some("My Agent"));
    }

    #[test]
    fn remote_targets_get_the_remote_command_set() {
        let options = TuiOptions::new(DevelopmentTuiTarget::Remote(DevelopmentTargetBase {
            server_url: "https://agent.example.com".into(),
            ..base()
        }));
        assert_eq!(options.command_target(), PromptCommandTarget::Remote);
        assert_eq!(options.title().as_deref(), Some("agent.example.com"));
    }

    #[test]
    fn seams_default_to_unavailable() {
        let options = TuiOptions::new(DevelopmentTuiTarget::Local(base()));
        let issues = futures::executor::block_on(options.setup.setup_issues());
        assert!(issues.is_empty());
        assert!(futures::executor::block_on(options.traces.list()).is_empty());
    }
}
