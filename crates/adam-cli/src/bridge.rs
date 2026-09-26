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

/// Answers supplied up front (`--answer key=<JSON value>`, repeatable; eve `parseSetupAnswer`),
/// consulted before any default. A later answer for the same key wins.
#[derive(Clone, Debug, Default)]
pub struct SetupAnswers(pub Vec<(String, serde_json::Value)>);

impl SetupAnswers {
    pub fn get(&self, key: &str) -> Option<&serde_json::Value> {
        self.0.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The answers as the map `adam_setup::with_answers` consumes.
    pub fn to_map(&self) -> adam_setup::setup_answers::SetupAnswerMap {
        adam_setup::setup_answers::collect_setup_answers(self.0.iter().cloned())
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
    Fly,
    Ssh,
}

impl DeployTargetKind {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "docker" => Some(Self::Docker),
            "systemd" => Some(Self::Systemd),
            "fly" => Some(Self::Fly),
            "ssh" => Some(Self::Ssh),
            _ => None,
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Systemd => "systemd",
            Self::Fly => "fly",
            Self::Ssh => "ssh",
        }
    }
}

/// `adam link` options (`registerProjectCommands`'s `link`).
#[derive(Clone, Debug, Default)]
pub struct LinkOptions {
    pub target: Option<DeployTargetKind>,
    /// `--project <name>`: the deployment to bind (eve's Vercel project name or ID).
    pub project: Option<String>,
    pub non_interactive: bool,
    /// `--answer key=<JSON value>` for the target's link questions (adam extension; eve's
    /// Vercel link has no per-target questions).
    pub answers: SetupAnswers,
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
#[derive(Clone)]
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
    /// Whether `server_url` is a remote deployment (`adam dev <url>` naming a non-loopback
    /// host) rather than this project's own local server — eve's `target.kind`, which decides
    /// the prompt-command set (no `/login`, `/add`, `/deploy` remotely) and the local trace
    /// store.
    pub remote: bool,
    /// The local dev supervisor's captured output and diagnostics recorder (empty remotely).
    pub dev_host: adam_tui::dev_host::DevHost,
    /// eve's `RunDevelopmentTuiInput.onBootProgress`: the same reporter [`crate::dev`] handed the
    /// local server (`None` remotely, since there is no local boot to report), so the TUI's own
    /// boot phases (e.g. connecting to the agent) report through the identical callback.
    pub on_boot_progress: Option<adam_tui::runner::BootProgressFn>,
}

impl std::fmt::Debug for TuiAttachOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TuiAttachOptions")
            .field("app_root", &self.app_root)
            .field("server_url", &self.server_url)
            .field("initial_input", &self.initial_input)
            .field("name", &self.name)
            .field("headers", &self.headers)
            .field("display", &self.display)
            .field("onboard", &self.onboard)
            .field("remote", &self.remote)
            .finish_non_exhaustive()
    }
}

/// Whether `url` names a loopback host (`localhost`, `127.0.0.0/8`, `::1`).
///
/// Used only for [`crate::dev::remote_target_line`]'s informational banner text. eve's
/// `target.kind` for an explicit `--url`/bare URL is always `"remote"` regardless of the host
/// (see eve "keeps an unverified loopback URL on the remote credential path"), so
/// [`TuiAttachOptions::remote`] no longer special-cases a loopback host either — this helper
/// stays only to tell a user pointed at their own machine that the target is, in fact, local.
#[must_use]
pub fn is_loopback_url(url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    match parsed.host() {
        Some(url::Host::Domain(domain)) => {
            domain.eq_ignore_ascii_case("localhost") || domain.ends_with(".localhost")
        }
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    }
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
        if options.non_interactive && options.answers.is_empty() && !options.yes {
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
        if let Some(project) = &options.project {
            deploy_table.insert("name", toml_edit::value(project.as_str()));
        }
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
            DeployTargetKind::Fly | DeployTargetKind::Ssh => {
                eprintln!(
                    "The plain-terminal bridge deploys the docker and systemd targets only; `{}` deploys through adam-setup's bridge (the default).",
                    target.as_str()
                );
                Ok(1)
            }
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
            DeployTargetKind::Fly => adam_setup::DeployTargetKind::Fly,
            DeployTargetKind::Ssh => adam_setup::DeployTargetKind::Ssh,
        }
    }
}

/// Reports a failed non-interactive setup the way eve's headless commands do: a `blocked`
/// NDJSON event on stderr and exit 2 for the signals a driver can act on (a missing or invalid
/// answer, a missing prerequisite), otherwise the plain message and exit 1.
pub fn report_setup_failure(error: &adam_setup::SetupError, non_interactive: bool) -> i32 {
    if non_interactive && let Some(event) = adam_setup::setup_answers::blocked_event_for(error) {
        eprintln!("{}", event.to_line());
        return adam_setup::setup_answers::BLOCKED_EXIT_CODE;
    }
    eprintln!("{error}");
    1
}

/// The project root `adam integration setup <kind>` resolves shared answers and deploy-target
/// files against (eve `(await resolveEveProjectContext(appRoot)).environmentRoot`): a workspace
/// member's shared workspace root, or the app's own root standalone. `None` when `app_root` does
/// not resolve to a project at all, in which case the caller falls back to `app_root` itself.
fn integration_project_root(app_root: &Path) -> Option<PathBuf> {
    crate::agent_command::project_context(&app_root.display().to_string())
        .map(|context| PathBuf::from(context.environment_root().to_string()))
}

impl SetupBridge for AdamSetupBridge {
    fn integration_setup(
        &self,
        app_root: &Path,
        kind: &str,
        options: &IntegrationSetupOptions,
    ) -> anyhow::Result<i32> {
        let services = Self::services(options.non_interactive);
        // eve: `--yes` is the "assume" answer policy, `--force` alone overwrites files, and
        // `--answer` values sit on top of both (`withAnswers(answers)(withPolicy(...)(base))`).
        let mut request = adam_setup::api::IntegrationRequest::new(kind, app_root)
            .force(options.force)
            .non_interactive(options.non_interactive)
            .assume(options.yes)
            .with_answers(options.answers.to_map());
        if let Some(project_root) = integration_project_root(app_root) {
            request = request.with_project_root(project_root);
        }
        if options.non_interactive {
            // eve's inline `beginExternalAction` branch: a blocking `external_action`/
            // `external_action_resolved` NDJSON pair on stdout instead of a plain prompter line.
            request = request.with_begin_external_action(
                adam_setup::integrations::shared::ui::headless_begin_external_action(
                    std::sync::Arc::new(|line: String| println!("{line}")),
                ),
            );
        }
        let driven =
            adam_setup::registry_setup::is_driven_by_parent_setup_process(services.env.as_ref());
        let outcome = block_on(adam_setup::api::integration_add(request, &services))?;
        if driven {
            // eve `createRegistrySetupClient`: a parent process owns this run's terminal
            // result, so it travels as the registry-setup wire's `result` message instead of
            // this command's own printed completion/cancellation/blocked event.
            let result_outcome = match &outcome {
                Ok(adam_setup::integrations::IntegrationSetupResult::Done(completion)) => {
                    adam_setup::registry_setup::completed_outcome(completion.clone())
                }
                Ok(adam_setup::integrations::IntegrationSetupResult::Cancelled) => {
                    adam_setup::registry_setup::cancelled_outcome()
                }
                Err(error) => adam_setup::registry_setup::failed_outcome(error),
            };
            println!(
                "{}",
                adam_setup::registry_setup::registry_setup_result_line(&result_outcome)
            );
            return Ok(0);
        }
        match outcome {
            Ok(adam_setup::integrations::IntegrationSetupResult::Done(_))
                if options.non_interactive =>
            {
                println!(
                    "{}",
                    adam_setup::setup_answers::HeadlessIntegrationSetupEvent::completed(kind)
                        .to_line()
                );
                Ok(0)
            }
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
                if options.non_interactive {
                    eprintln!(
                        "{}",
                        adam_setup::setup_answers::HeadlessIntegrationSetupEvent::cancelled(kind)
                            .to_line()
                    );
                } else {
                    eprintln!("Cancelled.");
                }
                Ok(1)
            }
            Err(error) => Ok(report_setup_failure(&error, options.non_interactive)),
        }
    }

    fn link(&self, app_root: &Path, options: &LinkOptions) -> anyhow::Result<i32> {
        if options.non_interactive {
            // eve `runNonInteractiveLink`: bind the named deployment without a prompt.
            let mut request =
                adam_setup::flows::link::NonInteractiveLinkOptions::new(app_root.to_path_buf());
            request.target = options.target.map(Self::to_setup_target);
            request.project = options.project.clone();
            request.answers = options.answers.to_map();
            return match block_on(adam_setup::flows::link::run_non_interactive_link(request))? {
                Ok(link) => {
                    println!(
                        "{}",
                        render_tagged_line(
                            &self.theme,
                            "link",
                            Tone::Success,
                            &format!(
                                "linked {} target \"{}\" in adam.toml",
                                link.target.label(),
                                link.name
                            )
                        )
                    );
                    println!("Project linked.");
                    Ok(0)
                }
                Err(error) => Ok(report_setup_failure(&error, true)),
            };
        }
        let services = Self::services(options.non_interactive);
        // eve `runLinkCommand`: intro, the shared flow in create-or-link mode, then an outro
        // naming the outcome. Cancelling keeps the current link and is a clean exit.
        services
            .prompter
            .intro("Link your adam agent to a deploy target", None);
        let mut request = adam_setup::api::LinkRequest::new(app_root).create_or_link();
        if let Some(target) = options.target {
            request = request.with_target(Self::to_setup_target(target));
        }
        match block_on(adam_setup::api::link(request, &services))? {
            Ok(adam_setup::api::LinkFlowResult::Done { .. }) => {
                services.prompter.outro("Project linked.");
                Ok(0)
            }
            Ok(adam_setup::api::LinkFlowResult::Cancelled) => {
                services.prompter.outro("Cancelled.");
                Ok(0)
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

/// The TUI target's `(workspaceRoot, agentRoot)` for a dev session on `app_root`
/// (eve `runInteractiveDevelopmentUi`): the workspace root is the project's environment root, and
/// a workspace member — the agent `adam dev --agent <name>` (or the "Select an agent" prompt)
/// picked at an `agents/` root — is also the agent root. So the title names the workspace, the
/// workspace-scoped commands run at its root, and `/model` and the setup flows edit the member.
#[must_use]
pub fn tui_target_roots(app_root: &std::path::Path) -> (String, Option<String>) {
    let app_root = app_root.display().to_string();
    match crate::agent_command::project_context(&app_root) {
        Some(adam_discover::project_context::ProjectContext::WorkspaceMember {
            environment_root,
            member,
            ..
        }) => (environment_root, Some(member.app_root)),
        Some(context) => (context.environment_root().to_string(), None),
        None => (app_root, None),
    }
}

/// The real `TuiBridge`, backed by [`adam_tui::run_tui`]. The TUI's own setup-adjacent slash
/// commands (`/login`, `/add`, `/deploy`, the first-run wizard) run against
/// [`crate::setup_tui_bridge::AdamSetupTuiBridge`] — the `adam-setup`-backed implementation of
/// `adam_tui::setup_bridge::SetupBridge` (see that module's doc for the `Asker`/`Prompter` adapter
/// driving `adam-setup`'s interactive questions through the TUI's own live panel,
/// `SetupFlowRenderer`); everything else about the terminal UI (the transcript, streaming, tool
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

impl AdamTuiBridge {
    /// The [`adam_tui::tui::TuiOptions`] `attach` runs with (eve's `runDevelopmentTui` input):
    /// a local or remote target, the live [`adam_tui::client_turns::ClientTurnSource`] against
    /// `server_url` (the dev supervisor's proxy, which stays fixed across rebuild/swap), and —
    /// for a local target — the `adam-setup` bridge and the `.adam/traces` store.
    #[must_use]
    pub fn tui_options(options: &TuiAttachOptions) -> adam_tui::tui::TuiOptions {
        use std::sync::Arc;
        let (workspace_root, agent_root) = tui_target_roots(&options.app_root);
        let base = adam_tui::target::DevelopmentTargetBase {
            server_url: options.server_url.clone(),
            workspace_root,
            agent_root,
        };
        let target = if options.remote {
            adam_tui::target::DevelopmentTuiTarget::Remote(base)
        } else {
            adam_tui::target::DevelopmentTuiTarget::Local(base)
        };
        let mut display = options.display.clone();
        display.name = options.name.clone();
        let ambient = adam_tui::env::Ambient::system();
        let turns = Arc::new(adam_tui::client_turns::ClientTurnSource::for_server(
            &options.server_url,
            options.headers.clone(),
            ambient.sleeper.clone(),
            !options.remote,
        ));
        let mut tui_options = adam_tui::tui::TuiOptions::new(target);
        tui_options.display = display;
        tui_options.headers = options.headers.clone();
        tui_options.initial_input = options.initial_input.clone();
        tui_options.onboard = options.onboard;
        // eve's `onOnboardingStep: telemetry.trackSetupStep` / `onOnboardingTerminal`.
        tui_options.on_onboarding = Some(crate::telemetry::onboarding_reporter());
        tui_options.ambient = ambient;
        tui_options.turns = Some(turns);
        tui_options.dev_host = options.dev_host.clone();
        tui_options.on_boot_progress = options.on_boot_progress.clone();
        if !options.remote {
            tui_options.setup = Arc::new(crate::setup_tui_bridge::AdamSetupTuiBridge::new(
                options.app_root.clone(),
            ));
            tui_options.traces = Arc::new(crate::tui_trace_store::LocalSpoolTraceStore::new(
                options.app_root.clone(),
            ));
        }
        tui_options
    }
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for AdamTuiBridge {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        adam_tui::run_tui(Self::tui_options(options))
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attach_options(server_url: &str, remote: bool) -> TuiAttachOptions {
        TuiAttachOptions {
            app_root: PathBuf::from("/tmp/app"),
            server_url: server_url.to_string(),
            initial_input: None,
            name: None,
            headers: Vec::new(),
            display: adam_tui::TuiDisplayOptions::default(),
            onboard: false,
            remote,
            dev_host: adam_tui::dev_host::DevHost::default(),
            on_boot_progress: None,
        }
    }

    /// eve `runInteractiveDevelopmentUi`: a workspace member's dev TUI targets the workspace
    /// root with the member as its agent root; a workspace root or standalone app has no agent
    /// root.
    #[test]
    fn a_workspace_members_tui_targets_the_workspace_with_the_member_as_agent_root() {
        fn write(path: &std::path::Path, text: &str) {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        const MANIFEST: &str = "[package]\nname = \"repo\"\nversion = \"0.0.0\"\n\n[package.metadata.adam]\n\n[dependencies]\nadam = \"0\"\n";
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("Cargo.toml"), MANIFEST);
        for member in ["research", "support"] {
            write(
                &dir.path()
                    .join(format!("agents/{member}/agent/instructions.md")),
                "Help.\n",
            );
        }
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let member = root.join("agents/support");
        let root_text = root.display().to_string();

        assert_eq!(
            tui_target_roots(&member),
            (root_text.clone(), Some(member.display().to_string()))
        );
        assert_eq!(tui_target_roots(&root), (root_text.clone(), None));

        let mut options = attach_options("http://127.0.0.1:2000", false);
        options.app_root = member.clone();
        let tui = AdamTuiBridge::tui_options(&options);
        assert_eq!(tui.target.workspace_root(), root_text);
        assert_eq!(
            tui.target.agent_root(),
            Some(member.display().to_string().as_str())
        );

        let standalone = tempfile::tempdir().unwrap();
        write(&standalone.path().join("Cargo.toml"), MANIFEST);
        write(&standalone.path().join("agent/instructions.md"), "Help.\n");
        let standalone = std::fs::canonicalize(standalone.path()).unwrap();
        assert_eq!(
            tui_target_roots(&standalone),
            (standalone.display().to_string(), None)
        );
    }

    /// Ports eve `integration-setup.test.ts` "rediscovers the shared project root from a
    /// workspace agent": `adam integration setup` used to leave `project_root` unset, so a
    /// workspace member's shared answers and deploy-target files were read from the member's own
    /// directory instead of the workspace root.
    #[test]
    fn integration_setup_rediscovers_the_shared_project_root_from_a_workspace_agent() {
        fn write(path: &std::path::Path, text: &str) {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        const MANIFEST: &str = "[package]\nname = \"repo\"\nversion = \"0.0.0\"\n\n[package.metadata.adam]\n\n[dependencies]\nadam = \"0\"\n";
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("Cargo.toml"), MANIFEST);
        write(
            &dir.path().join("agents/support/agent/instructions.md"),
            "Help.\n",
        );
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let member = root.join("agents/support");

        assert_eq!(integration_project_root(&member), Some(root.clone()));

        let standalone = tempfile::tempdir().unwrap();
        write(&standalone.path().join("Cargo.toml"), MANIFEST);
        write(&standalone.path().join("agent/instructions.md"), "Help.\n");
        let standalone = std::fs::canonicalize(standalone.path()).unwrap();
        assert_eq!(
            integration_project_root(&standalone),
            Some(standalone.clone())
        );

        assert_eq!(
            integration_project_root(&tempfile::tempdir().unwrap().path().join("nowhere")),
            None
        );
    }

    #[test]
    fn loopback_urls_are_local_and_everything_else_remote() {
        for url in [
            "http://localhost:2000",
            "http://127.0.0.1:3000",
            "http://[::1]:2000",
            "http://app.localhost",
        ] {
            assert!(is_loopback_url(url), "{url}");
        }
        for url in [
            "https://agent.example.com",
            "http://10.0.0.2:2000",
            "nonsense",
        ] {
            assert!(!is_loopback_url(url), "{url}");
        }
    }

    #[test]
    fn remote_targets_get_the_remote_command_set_and_a_live_turn_source() {
        let remote = AdamTuiBridge::tui_options(&attach_options("https://agent.example.com", true));
        assert!(remote.target.is_remote());
        assert_eq!(
            remote.command_target(),
            adam_tui::prompt_commands::PromptCommandTarget::Remote
        );
        assert!(remote.turns.is_some());

        let local = AdamTuiBridge::tui_options(&attach_options("http://127.0.0.1:2000", false));
        assert!(!local.target.is_remote());
        assert_eq!(
            local.command_target(),
            adam_tui::prompt_commands::PromptCommandTarget::Local
        );
        assert!(local.turns.is_some());
    }
}
