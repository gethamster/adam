//! Seams for the setup wizard (`adam-setup`, `cli/commands/{deploy,integration-setup,link}.ts`)
//! and the full-screen terminal UI (`adam-tui`, `cli/dev/tui/*`).
//!
//! Every command that eve would hand to one of those subsystems is implemented here against a
//! trait instead of a concrete dependency: [`SetupBridge`] for deploy/link/integration-setup, and
//! [`TuiBridge`] for `adam dev`'s interactive terminal. `main.rs` constructs [`AdamSetupBridge`]
//! and [`AdamTuiBridge`] — the real implementations, backed by `adam-setup`'s flows and
//! `adam_tui::run_tui` — as its defaults. [`PlainTerminalSetupBridge`] and
//! [`PlainTerminalTuiBridge`] remain here as a working, non-interactive, dependency-light
//! fallback (docker/systemd deploy, prompt-free integration scaffolds, a scrolling log view
//! instead of a TUI) that a caller can still construct directly; nothing in this crate defaults
//! to them anymore.

use std::io::IsTerminal;
use std::path::{Path, PathBuf};

use crate::ui::{Theme, Tone, render_tagged_line};

/// One question a setup flow needs answered. The plain bridge always uses `default` (or refuses
/// when there isn't one), matching eve's `--non-interactive`/`--yes` behavior.
#[derive(Clone, Debug)]
pub struct SetupPrompt {
    pub key: String,
    pub label: String,
    pub default: Option<String>,
}

/// Answers supplied up front (`--answer key=value`, repeatable), consulted before any default.
#[derive(Clone, Debug, Default)]
pub struct SetupAnswers(pub Vec<(String, String)>);

impl SetupAnswers {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

/// `adam integration setup <kind>` options (`registerIntegrationCommands`).
#[derive(Clone, Debug, Default)]
pub struct IntegrationSetupOptions {
    pub yes: bool,
    pub force: bool,
    pub non_interactive: bool,
    pub answers: SetupAnswers,
}

/// A deploy target `adam link`/`adam deploy` binds in `adam.toml [deploy]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeployTargetKind {
    Docker,
    Systemd,
}

impl DeployTargetKind {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "docker" => Some(Self::Docker),
            "systemd" => Some(Self::Systemd),
            _ => None,
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Systemd => "systemd",
        }
    }
}

/// `adam link` options (`registerProjectCommands`'s `link`).
#[derive(Clone, Debug, Default)]
pub struct LinkOptions {
    pub target: Option<DeployTargetKind>,
    pub non_interactive: bool,
}

/// `adam deploy` options (`registerProjectCommands`'s `deploy`).
#[derive(Clone, Debug, Default)]
pub struct DeployOptions {
    pub non_interactive: bool,
    pub yes: bool,
}

/// The seam every setup-shaped command (`deploy`, `link`, `integration setup`) is implemented
/// against. See the module docs for why a plain implementation lives here rather than a stub.
pub trait SetupBridge: Send + Sync {
    fn integration_setup(
        &self,
        app_root: &Path,
        kind: &str,
        options: &IntegrationSetupOptions,
    ) -> anyhow::Result<i32>;

    fn link(&self, app_root: &Path, options: &LinkOptions) -> anyhow::Result<i32>;

    fn deploy(&self, app_root: &Path, options: &DeployOptions) -> anyhow::Result<i32>;
}

/// `adam dev`'s interactive attach point (`runInteractiveDevelopmentUi`/`startDevelopmentTuiStartup`).
pub struct TuiAttachOptions {
    pub app_root: PathBuf,
    /// The supervisor's public URL once the local server (or a remote `--url` target) is ready.
    pub server_url: String,
    pub initial_input: Option<String>,
    pub name: Option<String>,
    /// Extra request headers for a remote `--url`/`-H` target (`DevelopmentRequestHeaders`).
    pub headers: Vec<(String, String)>,
    /// Render-mode flags (`--tools`/`--reasoning`/`--subagents`/`--connection-auth`/
    /// `--assistant-response-stats`/`--context-size`/`--logs`), already resolved to
    /// `adam-tui`'s defaults by [`crate::dev::resolve_tui_display_options`]. The plain-terminal
    /// bridge ignores this; the real bridge hands it straight to [`adam_tui::tui::TuiOptions`].
    pub display: adam_tui::TuiDisplayOptions,
    /// Internal fresh-agent handoff from `adam init` (`--onboard`).
    pub onboard: bool,
}

/// The seam `adam dev`'s interactive terminal is implemented against.
///
/// `?Send`: `adam-tui`'s real `Runner` holds an `Arc<dyn Screen + Send>` (not `Sync`), so its
/// `run()` future is not `Send`. Every caller of `attach()` reaches it through `block_on` on the
/// current thread (never `tokio::spawn`, which is the only thing that would need `Send` here),
/// so dropping the bound is sound.
#[async_trait::async_trait(?Send)]
pub trait TuiBridge: Sync {
    /// Runs until the user asks to exit. `Ok(())` on a clean exit.
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()>;
}

// ---------------------------------------------------------------------------------------------
// Plain-terminal defaults
// ---------------------------------------------------------------------------------------------

/// The non-interactive `SetupBridge` this CLI runs until `adam-setup`'s wizard is ready to be
/// wired in. It performs the same end states eve's setup flows reach under `--non-interactive`:
/// deploy targets are real docker/systemd artifacts, not a printed TODO.
pub struct PlainTerminalSetupBridge {
    pub theme: Theme,
}

impl Default for PlainTerminalSetupBridge {
    fn default() -> Self {
        Self {
            theme: Theme::detect(),
        }
    }
}

const DEPLOY_TABLE: &str = "deploy";
const ADAM_TOML: &str = "adam.toml";

fn read_adam_toml(app_root: &Path) -> anyhow::Result<toml_edit::DocumentMut> {
    let path = app_root.join(ADAM_TOML);
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    text.parse::<toml_edit::DocumentMut>()
        .map_err(|error| anyhow::anyhow!("{} does not parse: {error}", path.display()))
}

fn write_adam_toml(app_root: &Path, document: &toml_edit::DocumentMut) -> anyhow::Result<()> {
    std::fs::write(app_root.join(ADAM_TOML), document.to_string())
        .map_err(|error| anyhow::anyhow!("cannot write {}: {error}", ADAM_TOML))
}

impl SetupBridge for PlainTerminalSetupBridge {
    fn integration_setup(
        &self,
        app_root: &Path,
        kind: &str,
        options: &IntegrationSetupOptions,
    ) -> anyhow::Result<i32> {
        let Some(entry) = adam_catalog::get_integration_entry(kind) else {
            eprintln!(
                "No built-in integration named `{kind}`. Run `adam integration list` to see what's available."
            );
            return Ok(1);
        };
        if !entry.surfaces.scaffoldable {
            eprintln!("`{kind}` has no setup flow yet; install it with `adam add` instead.");
            return Ok(1);
        }
        let target_dir = app_root.join("agent").join(match entry.kind {
            adam_catalog::IntegrationKind::Channel => "channels",
            adam_catalog::IntegrationKind::Connection => "connections",
            adam_catalog::IntegrationKind::Instrumentation => "instrumentation",
            adam_catalog::IntegrationKind::Memory => "memory",
            adam_catalog::IntegrationKind::Extension => "extensions",
        });
        let file = target_dir.join(format!("{kind}.rs"));
        if file.exists() && !options.force {
            eprintln!(
                "{} already exists; pass --force to overwrite.",
                file.display()
            );
            return Ok(1);
        }
        std::fs::create_dir_all(&target_dir)?;
        let stub = format!(
            "// Scaffolded by `adam integration setup {kind}`. Fill in the connector details for\n// {name} ({tagline}); see the adam-catalog entry for its declared transport.\n",
            name = entry.name,
            tagline = entry.tagline,
        );
        std::fs::write(&file, stub)?;
        println!(
            "{}",
            render_tagged_line(
                &self.theme,
                "integration",
                Tone::Success,
                &format!("scaffolded {} at {}", entry.name, file.display())
            )
        );
        if options.non_interactive && options.answers.0.is_empty() && !options.yes {
            eprintln!(
                "note: --non-interactive with no --answer entries used every field's default."
            );
        }
        Ok(0)
    }

    fn link(&self, app_root: &Path, options: &LinkOptions) -> anyhow::Result<i32> {
        let Some(target) = options.target else {
            if options.non_interactive {
                eprintln!("--target <docker|systemd> is required with --non-interactive.");
                return Ok(1);
            }
            eprintln!("Pass --target <docker|systemd> to link a deploy target.");
            return Ok(1);
        };
        let mut document = read_adam_toml(app_root)?;
        let root = document.as_table_mut();
        if !root.contains_key(DEPLOY_TABLE) {
            root.insert(
                DEPLOY_TABLE,
                toml_edit::Item::Table(toml_edit::Table::new()),
            );
        }
        let deploy_table = root[DEPLOY_TABLE]
            .as_table_mut()
            .ok_or_else(|| anyhow::anyhow!("adam.toml's [deploy] is not a table"))?;
        deploy_table.insert("target", toml_edit::value(target.as_str()));
        write_adam_toml(app_root, &document)?;
        println!(
            "{}",
            render_tagged_line(
                &self.theme,
                "link",
                Tone::Success,
                &format!("linked deploy target `{}` in adam.toml", target.as_str())
            )
        );
        Ok(0)
    }

    fn deploy(&self, app_root: &Path, options: &DeployOptions) -> anyhow::Result<i32> {
        let document = read_adam_toml(app_root)?;
        let target = document
            .as_table()
            .get(DEPLOY_TABLE)
            .and_then(|t| t.get("target"))
            .and_then(|v| v.as_str())
            .and_then(DeployTargetKind::parse);
        let Some(target) = target else {
            eprintln!(
                "No deploy target linked yet; run `adam link --target <docker|systemd>` first."
            );
            return Ok(1);
        };
        if !options.yes && !options.non_interactive {
            eprintln!(
                "Pass -y/--yes to confirm deploying with the `{}` target.",
                target.as_str()
            );
            return Ok(1);
        }
        match target {
            DeployTargetKind::Docker => crate::deploy::deploy_docker(&self.theme, app_root),
            DeployTargetKind::Systemd => crate::deploy::deploy_systemd(&self.theme, app_root),
        }
    }
}

/// The plain-terminal `TuiBridge`: a scrolling log view instead of `adam-tui`'s full-screen
/// renderer. Prints the same startup line eve's headless mode does and then blocks on Ctrl-C,
/// so `adam dev`'s supervisor keeps running (and keeps rebuilding on file changes) exactly as it
/// would with a real interactive attach.
pub struct PlainTerminalTuiBridge {
    pub theme: Theme,
}

impl Default for PlainTerminalTuiBridge {
    fn default() -> Self {
        Self {
            theme: Theme::detect(),
        }
    }
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for PlainTerminalTuiBridge {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        println!(
            "{}",
            render_tagged_line(
                &self.theme,
                "dev",
                Tone::Success,
                &format!("server listening at {}", options.server_url)
            )
        );
        if let Some(name) = &options.name {
            println!("  {name}");
        }
        if let Some(input) = &options.initial_input {
            println!("  (--input is only honored by the interactive TUI; ignoring {input:?})");
        }
        if !options.headers.is_empty() {
            println!(
                "  {} extra request header(s) configured",
                options.headers.len()
            );
        }
        println!(
            "  watching {} for changes (Ctrl-C to stop)",
            options.app_root.display()
        );
        let _ = tokio::signal::ctrl_c().await;
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Real bridges: `adam-setup` and `adam-tui`
// ---------------------------------------------------------------------------------------------

/// Runs one future to completion on a fresh single-use runtime. Every [`SetupBridge`] method is
/// synchronous (the trait predates `adam-setup` existing at all — see the module docs), while
/// `adam-setup`'s flows are `async`; this is the seam, mirroring `main.rs`'s own top-level
/// `block_on` for the commands (`dev`, `invoke`) that were already async.
fn block_on<F: std::future::Future>(future: F) -> anyhow::Result<F::Output> {
    let runtime = tokio::runtime::Runtime::new()
        .map_err(|error| anyhow::anyhow!("cannot start an async runtime: {error}"))?;
    Ok(runtime.block_on(future))
}

/// The real `SetupBridge`, backed by `adam-setup`'s ported flows
/// (`run_deploy_flow`/`run_link_flow`/`run_integration_setup`) instead of the plain-terminal
/// fallback's direct `adam.toml`/docker/systemd handling. Interactive unless `--non-interactive`
/// was passed or stdin is not a tty, matching eve's own tty gate (`hasInteractiveTerminal`).
pub struct AdamSetupBridge {
    pub theme: Theme,
}

impl Default for AdamSetupBridge {
    fn default() -> Self {
        Self {
            theme: Theme::detect(),
        }
    }
}

impl AdamSetupBridge {
    fn services(non_interactive: bool) -> adam_setup::SetupServices {
        if non_interactive || !std::io::stdin().is_terminal() {
            adam_setup::SetupServices::headless()
        } else {
            adam_setup::SetupServices::interactive()
        }
    }

    fn to_setup_target(target: DeployTargetKind) -> adam_setup::DeployTargetKind {
        match target {
            DeployTargetKind::Docker => adam_setup::DeployTargetKind::Docker,
            DeployTargetKind::Systemd => adam_setup::DeployTargetKind::Systemd,
        }
    }
}

impl SetupBridge for AdamSetupBridge {
    fn integration_setup(
        &self,
        app_root: &Path,
        kind: &str,
        options: &IntegrationSetupOptions,
    ) -> anyhow::Result<i32> {
        let services = Self::services(options.non_interactive);
        let request = adam_setup::api::IntegrationRequest::new(kind, app_root)
            .force(options.force || options.yes);
        let outcome = block_on(adam_setup::api::integration_add(request, &services))?;
        match outcome {
            Ok(adam_setup::integrations::IntegrationSetupResult::Done(completion)) => {
                println!(
                    "{}",
                    render_tagged_line(
                        &self.theme,
                        "integration",
                        Tone::Success,
                        &format!("configured `{kind}`")
                    )
                );
                for fact in &completion.facts {
                    println!("  {} {}", fact.label, fact.value);
                }
                if completion.deployment_required {
                    println!("  This integration only takes effect once the agent is deployed.");
                }
                Ok(0)
            }
            Ok(adam_setup::integrations::IntegrationSetupResult::Cancelled) => {
                eprintln!("Cancelled.");
                Ok(1)
            }
            Err(error) => {
                eprintln!("{error}");
                Ok(1)
            }
        }
    }

    fn link(&self, app_root: &Path, options: &LinkOptions) -> anyhow::Result<i32> {
        let services = Self::services(options.non_interactive);
        let mut request = adam_setup::api::LinkRequest::new(app_root);
        if let Some(target) = options.target {
            request = request.with_target(Self::to_setup_target(target));
        }
        match block_on(adam_setup::api::link(request, &services))? {
            Ok(adam_setup::api::LinkFlowResult::Done { .. }) => {
                println!(
                    "{}",
                    render_tagged_line(&self.theme, "link", Tone::Success, "linked deploy target")
                );
                Ok(0)
            }
            Ok(adam_setup::api::LinkFlowResult::Cancelled) => {
                eprintln!("Cancelled.");
                Ok(1)
            }
            Err(error) => {
                eprintln!("{error}");
                Ok(1)
            }
        }
    }

    fn deploy(&self, app_root: &Path, options: &DeployOptions) -> anyhow::Result<i32> {
        let services = Self::services(options.non_interactive);
        let request = adam_setup::api::DeployRequest::new(app_root)
            .interactive(!options.non_interactive && std::io::stdin().is_terminal());
        match block_on(adam_setup::api::deploy(request, &services))? {
            Ok(adam_setup::api::DeployFlowResult::Deployed { production_url }) => {
                let message = match production_url {
                    Some(url) => format!("deployed — {url}"),
                    None => "deployed".to_string(),
                };
                println!(
                    "{}",
                    render_tagged_line(&self.theme, "deploy", Tone::Success, &message)
                );
                Ok(0)
            }
            Ok(adam_setup::api::DeployFlowResult::Cancelled) => {
                eprintln!("Cancelled.");
                Ok(1)
            }
            Ok(adam_setup::api::DeployFlowResult::LocalModel) => {
                eprintln!("The agent is wired to a local model, which cannot be deployed.");
                Ok(1)
            }
            Ok(adam_setup::api::DeployFlowResult::NeedsLink) => {
                eprintln!(
                    "No deploy target linked yet; run `adam link --target <docker|systemd>` first."
                );
                Ok(1)
            }
            Ok(adam_setup::api::DeployFlowResult::ToolMissing { tool, command }) => {
                eprintln!("`{tool}` is required to deploy this target: install it (`{command}`).");
                Ok(1)
            }
            Err(error) => {
                eprintln!("{error}");
                Ok(1)
            }
        }
    }
}

/// The real `TuiBridge`, backed by [`adam_tui::run_tui`]. The TUI's own setup-adjacent slash
/// commands (`/login`, `/add`, `/deploy`, the first-run wizard) still run against
/// [`adam_tui::setup_bridge::unavailable_bridge`] rather than a full `adam-setup`-backed
/// implementation of `adam_tui::setup_bridge::SetupBridge` — that seam needs an `Asker` adapter
/// driving `adam-setup`'s interactive questions through the TUI's own live panel
/// (`SetupFlowRenderer`), which is real, additional work tracked separately (see this crate's
/// final report); everything else about the terminal UI (the transcript, streaming, tool
/// approvals, `/traces`, subagents) is the real `adam-tui` renderer, not a stand-in.
pub struct AdamTuiBridge {
    pub theme: Theme,
}

impl Default for AdamTuiBridge {
    fn default() -> Self {
        Self {
            theme: Theme::detect(),
        }
    }
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for AdamTuiBridge {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        let base = adam_tui::target::DevelopmentTargetBase {
            server_url: options.server_url.clone(),
            workspace_root: options.app_root.display().to_string(),
            agent_root: None,
        };
        let target = adam_tui::target::DevelopmentTuiTarget::Local(base);
        let mut display = options.display.clone();
        display.name = options.name.clone();
        let tui_options = adam_tui::tui::TuiOptions {
            target,
            display,
            headers: options.headers.clone(),
            initial_input: options.initial_input.clone(),
            onboard: options.onboard,
            theme: adam_tui::Theme::new(),
            ambient: adam_tui::env::Ambient::system(),
            setup: adam_tui::setup_bridge::unavailable_bridge(),
            traces: adam_tui::trace_store::unavailable_trace_store(),
        };
        adam_tui::run_tui(tui_options)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))
    }
}
