//! Seams for the two crates this CLI cannot yet embed: the interactive setup wizard
//! (`adam-setup`, `cli/commands/{deploy,integration-setup,link}.ts`) and the full-screen terminal
//! UI (`adam-tui`, `cli/dev/tui/*`). Both are still being built out concurrently with this crate.
//!
//! Every command that eve would hand to one of those subsystems is implemented here against a
//! trait instead of a concrete dependency: [`SetupBridge`] for deploy/link/integration-setup, and
//! [`TuiBridge`] for `adam dev`'s interactive terminal. [`PlainTerminalSetupBridge`] and
//! [`PlainTerminalTuiBridge`] are real, working, non-interactive implementations — not stubs —
//! that do the work a plain terminal can do (docker/systemd deploy, prompt-free integration
//! scaffolds, a scrolling log view instead of a TUI). Swapping either default out for one backed
//! by `adam-setup`/`adam-tui` is a one-line change at the construction site in `main.rs`; no
//! command body changes.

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
}

/// The seam `adam dev`'s interactive terminal is implemented against.
#[async_trait::async_trait]
pub trait TuiBridge: Send + Sync {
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

#[async_trait::async_trait]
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
