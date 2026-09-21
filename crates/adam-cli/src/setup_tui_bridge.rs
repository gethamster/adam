//! The real `adam_tui::setup_bridge::SetupBridge`, backed by `adam-setup`'s wizard.
//!
//! Port of eve's `createTuiPrompter`/`tui-prompter.ts` (the `Prompter` adapter driving the setup
//! wizard's questions through the TUI's own repainting panel) plus the bridge half of
//! `cli/dev/tui/setup-commands.ts`'s `executeSetupCommand` (`/login`, `/add`, `/deploy`'s outcome
//! mapping) — the half that isn't already ported at `adam_tui::setup_commands`. That module's own
//! doc explains the split: the outer envelope (panel title, tone, effect wording) lives in
//! `adam-tui` against the coarse [`adam_tui::setup_bridge::SetupBridge`] seam; this module is the
//! seam's real implementation, owning the flow internals eve spreads across `#setup/flows/*`.
//!
//! ## Why this lives in `adam-cli`, not `adam-tui`
//!
//! `adam_tui::setup_bridge`'s module doc says the seam exists because "the dependency direction
//! would be wrong" for `adam-tui` to depend on `adam-setup` directly. `xtask check-deps` encodes
//! exactly that: `TUI_ALLOWED` (in `xtask/src/main.rs`) does not list `adam-setup`, so a direct
//! dependency would fail the gate. `adam-cli` already depends on both crates and exists precisely
//! to wire presentation (`adam-tui`) to the services that drive it (`adam-setup`), so the adapter
//! and this bridge both live here.
//!
//! ## The borrowed-renderer / owned-`Prompter` mismatch
//!
//! [`adam_tui::setup_flow::SetupFlowRenderer`] is threaded through
//! [`adam_tui::setup_bridge::SetupBridge`]'s methods as `&'a dyn SetupFlowRenderer` — borrowed for
//! exactly the call. `adam_setup::prompter::Prompter` (and the flow entry points built on it —
//! `DeployFlowOptions`, `RunIntegrationSetupOptions`, `SetupServices`) is carried as
//! `Arc<dyn Prompter>`, which defaults to `Arc<dyn Prompter + 'static>`: nothing in `adam-setup`
//! takes a borrowed prompter with an explicit lifetime (`adam-setup` is `#![forbid(unsafe_code)]`
//! and was never written expecting a non-`'static` caller). Rewriting those signatures to carry an
//! explicit lifetime would touch every flow entry point and every other `SetupServices` caller
//! (`AdamSetupBridge` in `bridge.rs`) for a seam only the TUI needs — out of scope here.
//!
//! `TuiPrompter::attach` (this module's private `Prompter` adapter constructor) bridges the two
//! with a narrow, documented `unsafe` lifetime extension
//! (`adam-cli`, unlike `adam-tui`/`adam-setup`, does not `#![forbid(unsafe_code)]`; `dev/worker.rs`
//! already carries one for `SIGTERM`). Every call site in this file builds the `Arc<dyn Prompter>`
//! fresh inside the same `async` block that owns `renderer`'s real borrow, drives exactly one
//! `adam-setup` flow to completion, and drops the `Arc` (with it, every clone the flow made of it)
//! before returning — so the extended `'static` reference never outlives the real one. This is
//! *not* airtight against a future `adam-setup` flow that detaches a task holding the prompter past
//! its own return (see `slack/slackbot.rs`'s `tokio::spawn` for an example that currently *joins*
//! before returning, which stays sound): a flow doing that later would need re-auditing here.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_oauth::vault::{TokenVault, VaultKey};
use adam_setup::flows::login::{LoginFlowInput, LoginFlowResult, run_login_flow};
use adam_setup::prompter::{
    AcknowledgeOptions, EditableSelectOptions, EditableSelectResult, MultiSelectOptions, NoteTone,
    NoticeTone, PasswordOptions, PlannerNavigation as PrompterPlannerNavigation, PromptOption,
    Prompter, PrompterLog, ReplaceContent, SelectCommon, SelectNotice, SingleSelectOptions,
    TextOptions,
};
use adam_setup::{SetupError, SetupResult, Signal, SystemClock};
use adam_tui::setup_bridge::{BridgeFuture, RegistryEntry, SetupBridge, SetupOutcome};
use adam_tui::setup_flow::{
    LineTone, PlannerNavigation as FlowPlannerNavigation, SearchActionOption,
    SelectMetadata as FlowSelectMetadata, SelectNotice as FlowSelectNotice, SetupEditableField,
    SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator, SetupFlowRenderer,
    SetupSelectRequest, SetupSelectRequestBase, SetupSelectResult, SingleSelectLayout,
};
use adam_tui::setup_issues::{
    BootDetectionContext, SetupIssue, default_boot_detections, detect_setup_issues,
};
use adam_tui::setup_panel::SetupPanelOption;

/// Environment variable carrying the OAuth vault's encryption secret; matches `adam`'s own
/// `OAUTH_SECRET_ENV` (`crates/adam/src/connections.rs`) so a deployed agent and its `adam dev`
/// wizard share one vault when they share `ADAM_OAUTH_SECRET`.
const OAUTH_SECRET_ENV: &str = "ADAM_OAUTH_SECRET";

// -------------------------------------------------------------------------------------------
// The `Asker`-adapter's `Prompter` half (eve's `createTuiPrompter`)
// -------------------------------------------------------------------------------------------

/// Renders `adam-setup`'s questions through a live [`SetupFlowRenderer`] instead of stdio. Built
/// fresh per bridge call by [`TuiPrompter::attach`]; see the module doc for the lifetime it
/// extends and why that is sound only when used the way every method below uses it.
struct TuiPrompter {
    renderer: &'static dyn SetupFlowRenderer,
    log: TuiPrompterLog,
}

/// [`TuiPrompter::log`]'s target: the same renderer, wrapped so unrelated log lines never need
/// to know about the parent struct.
struct TuiPrompterLog {
    renderer: &'static dyn SetupFlowRenderer,
}

impl PrompterLog for TuiPrompterLog {
    fn message(&self, text: &str) {
        self.renderer.render_line(text, LineTone::Info);
    }
    fn info(&self, text: &str) {
        self.renderer.render_line(text, LineTone::Info);
    }
    fn success(&self, text: &str) {
        self.renderer.render_line(text, LineTone::Success);
    }
    fn warning(&self, text: &str) {
        self.renderer.render_line(text, LineTone::Warning);
    }
    fn error(&self, text: &str) {
        self.renderer.render_line(text, LineTone::Error);
    }
    fn command_output(&self, text: &str) {
        self.renderer.render_output(text);
    }
}

impl TuiPrompter {
    /// Builds a `Prompter` over `renderer`, valid only for the call that constructs it.
    ///
    /// # Safety
    ///
    /// The caller must drop the returned `Arc` (and every clone it makes of it while driving one
    /// `adam-setup` flow to completion) before the enclosing `async` block — the one that owns
    /// `renderer`'s real, non-extended borrow — returns. See the module doc.
    unsafe fn attach(renderer: &dyn SetupFlowRenderer) -> Arc<dyn Prompter> {
        // SAFETY: see this function's doc and the module doc above `TuiPrompter`.
        let extended: &'static dyn SetupFlowRenderer = unsafe {
            std::mem::transmute::<&dyn SetupFlowRenderer, &'static dyn SetupFlowRenderer>(renderer)
        };
        Arc::new(Self {
            renderer: extended,
            log: TuiPrompterLog { renderer: extended },
        })
    }
}

fn convert_prompt_option(option: &PromptOption) -> SetupPanelOption {
    let mut converted = SetupPanelOption::new(option.value.clone(), option.label.clone());
    if let Some(hint) = &option.hint {
        converted = converted.with_hint(hint.clone());
    }
    converted.disabled = option.disabled;
    converted.checked = option.checked;
    converted.group = false;
    converted
}

fn convert_notice(notice: &SelectNotice) -> FlowSelectNotice {
    FlowSelectNotice {
        tone: match notice.tone {
            NoticeTone::Success => LineTone::Success,
            NoticeTone::Info => LineTone::Info,
            NoticeTone::Warning => LineTone::Warning,
            NoticeTone::Error => LineTone::Error,
        },
        text: notice.text.clone(),
    }
}

/// Folds the prompter's richer per-step rail (labels, counts) into `setup_flow`'s simpler
/// step/total/can-go grammar — the TUI panel this renders into shows only the coarser shape.
fn convert_navigation(navigation: &PrompterPlannerNavigation) -> FlowPlannerNavigation {
    let total = navigation.steps.len().max(navigation.active_step + 1);
    let first_navigable = navigation.first_navigable_step.unwrap_or(0);
    FlowPlannerNavigation {
        step: navigation.active_step + 1,
        total,
        can_go_back: navigation.active_step > first_navigable,
        can_go_forward: navigation.active_step + 1 < total,
    }
}

fn base_from_common(common: &SelectCommon) -> SetupSelectRequestBase {
    SetupSelectRequestBase {
        message: common.message.clone(),
        description: common.description.clone(),
        metadata: common
            .metadata
            .iter()
            .map(|metadata| FlowSelectMetadata {
                label: metadata.label.clone(),
                value: metadata.value.clone(),
            })
            .collect(),
        options: common.options.iter().map(convert_prompt_option).collect(),
        notices: common.notices.iter().map(convert_notice).collect(),
        navigation: common.navigation.as_ref().map(convert_navigation),
    }
}

fn single_select_request(opts: &SingleSelectOptions) -> SetupSelectRequest {
    let base = base_from_common(&opts.common);
    if opts.common.search {
        SetupSelectRequest::Search {
            base,
            task_list_layout: false,
            initial_value: opts.initial_value.clone(),
            placeholder: opts.common.placeholder.clone(),
            search_action: opts
                .search_action
                .as_ref()
                .map(|action| SearchActionOption {
                    // eve's search-action label/value are template strings with a literal `{query}`
                    // the renderer substitutes live; the prompter's version is a closure over the
                    // query instead, so this recovers the template by evaluating it against the
                    // literal placeholder text.
                    value: (action.value)("{query}"),
                    label: (action.label)("{query}"),
                    hint: None,
                }),
        }
    } else {
        SetupSelectRequest::Single {
            base,
            layout: SingleSelectLayout::Single,
            initial_value: opts.initial_value.clone(),
        }
    }
}

fn multi_select_request(opts: &MultiSelectOptions) -> SetupSelectRequest {
    let base = base_from_common(&opts.common);
    if opts.common.search {
        SetupSelectRequest::SearchableMulti {
            base,
            stacked_layout: false,
            initial_values: opts.initial_values.clone(),
            placeholder: opts.common.placeholder.clone(),
            required: opts.common.required,
        }
    } else {
        SetupSelectRequest::Multi {
            base,
            initial_values: opts.initial_values.clone(),
            required: opts.common.required,
        }
    }
}

#[async_trait::async_trait]
impl Prompter for TuiPrompter {
    async fn text(&self, opts: TextOptions) -> SetupResult<String> {
        let notices = opts.notices.iter().map(convert_notice).collect();
        self.renderer
            .read_text(
                opts.message,
                opts.placeholder,
                opts.default_value,
                false,
                notices,
            )
            .await
            .ok_or(SetupError::Cancelled)
    }

    async fn password(&self, opts: PasswordOptions) -> SetupResult<String> {
        self.renderer
            .read_text(opts.message, None, None, true, Vec::new())
            .await
            .ok_or(SetupError::Cancelled)
    }

    async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
        let request = single_select_request(&opts);
        match self.renderer.read_select(request).await {
            SetupSelectResult::Chosen(mut values) if !values.is_empty() => Ok(values.remove(0)),
            _ => Err(SetupError::Cancelled),
        }
    }

    async fn select_many(&self, opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
        let request = multi_select_request(&opts);
        match self.renderer.read_select(request).await {
            SetupSelectResult::Chosen(values) => Ok(values),
            _ => Err(SetupError::Cancelled),
        }
    }

    async fn select_editable(
        &self,
        opts: EditableSelectOptions,
    ) -> SetupResult<Option<EditableSelectResult>> {
        let options = opts
            .single
            .common
            .options
            .iter()
            .map(convert_prompt_option)
            .collect();
        let hint = (opts.format_hint)(&opts.editable_value);
        let editable = SetupEditableField {
            value: opts.editable_value.clone(),
            default_value: opts.editable_default.clone(),
            hint,
        };
        let result = self
            .renderer
            .read_editable_select(
                opts.single.common.message.clone(),
                options,
                opts.single.initial_value.clone(),
                editable,
            )
            .await;
        Ok(result.map(|result| match result {
            SetupEditableSelectResult::Selected { value } => {
                EditableSelectResult::Selected { value }
            }
            SetupEditableSelectResult::Edited { value, text } => {
                EditableSelectResult::Edited { value, text }
            }
        }))
    }

    async fn acknowledge(&self, opts: AcknowledgeOptions) -> SetupResult<()> {
        self.renderer
            .read_acknowledge(opts.message, opts.lines)
            .await;
        Ok(())
    }

    fn note(&self, message: &str, title: Option<&str>, tone: NoteTone) {
        let text = match title {
            Some(title) => format!("{title}: {message}"),
            None => message.to_string(),
        };
        let line_tone = match tone {
            NoteTone::Warning => LineTone::Warning,
            NoteTone::Success => LineTone::Success,
        };
        self.renderer.render_line(&text, line_tone);
    }

    fn intro(&self, title: &str, subtitle: Option<&str>) {
        let facts = subtitle
            .map(|subtitle| {
                vec![FlowSelectMetadata {
                    label: String::new(),
                    value: subtitle.to_string(),
                }]
            })
            .unwrap_or_default();
        self.renderer.replace_content(Some(SetupFlowContent {
            headline: title.to_string(),
            facts,
        }));
    }

    fn outro(&self, message: &str) {
        self.renderer.render_line(message, LineTone::Success);
    }

    fn replace_content(&self, content: Option<ReplaceContent>) {
        self.renderer.replace_content(content.map(|content| {
            SetupFlowContent {
                headline: content.headline,
                facts: content
                    .facts
                    .into_iter()
                    .map(|fact| FlowSelectMetadata {
                        label: fact.label,
                        value: fact.value,
                    })
                    .collect(),
            }
        }));
    }

    fn log(&self) -> &dyn PrompterLog {
        &self.log
    }
}

// -------------------------------------------------------------------------------------------
// The `SetupBridge` implementation
// -------------------------------------------------------------------------------------------

/// The real `adam_tui::setup_bridge::SetupBridge`, backed by `adam-setup`'s ported flows.
pub struct AdamSetupTuiBridge {
    app_root: PathBuf,
}

impl AdamSetupTuiBridge {
    #[must_use]
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
        }
    }

    /// Opens (or creates) the encrypted credential vault at `<app_root>/.adam/oauth.db`, matching
    /// `crates/adam/src/connections.rs`'s `open_oauth_store` (a deployed agent and this wizard
    /// share one vault when they share `ADAM_OAUTH_SECRET`).
    async fn open_vault(&self) -> anyhow::Result<TokenVault> {
        let dir = self.app_root.join(".adam");
        tokio::fs::create_dir_all(&dir).await?;
        let db_path = dir.join("oauth.db");
        let pool = adam_oauth::open_database(&db_path.to_string_lossy())
            .await
            .map_err(|error| anyhow::anyhow!("cannot open the credential vault: {error}"))?;
        let secret = Self::resolve_oauth_secret(&dir)?;
        Ok(TokenVault::new(pool, VaultKey::derive(&secret)))
    }

    fn resolve_oauth_secret(adam_dir: &Path) -> anyhow::Result<String> {
        if let Ok(secret) = std::env::var(OAUTH_SECRET_ENV) {
            let trimmed = secret.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        let path = adam_dir.join("oauth.secret");
        if let Ok(existing) = std::fs::read_to_string(&path) {
            let trimmed = existing.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        let generated = adam_oauth::pkce::random_token(32);
        std::fs::write(&path, &generated)?;
        Ok(generated)
    }

    /// Drives [`run_login_flow`] (eve `runModelLogin`'s adam equivalent — see the module doc on
    /// `crates/adam-setup/src/flows/login.rs`), used by both `/login` and `/model`'s credential
    /// refresh. `force` re-runs the sign-in even when a credential is already resolvable.
    async fn run_login(&self, renderer: &dyn SetupFlowRenderer, force: bool) -> SetupOutcome {
        let vault = match self.open_vault().await {
            Ok(vault) => vault,
            Err(error) => {
                return SetupOutcome::Failed {
                    message: error.to_string(),
                };
            }
        };
        let keyring = adam_setup::credentials::OsKeyring;
        let clock = SystemClock;
        let signal = Signal::none();
        // SAFETY: see `TuiPrompter::attach`'s doc — `prompter` and everything `run_login_flow`
        // derives from it are dropped at the end of this function, before `renderer`'s real
        // borrow (owned by the caller's `async move` block) goes out of scope.
        let prompter = unsafe { TuiPrompter::attach(renderer) };
        let input = LoginFlowInput {
            project_root: &self.app_root,
            keyring: &keyring,
            vault: &vault,
            clock: &clock,
            prompter: prompter.as_ref(),
            signal: &signal,
            force,
            allow_login: true,
        };
        match run_login_flow(input).await {
            Ok(LoginFlowResult::Already) => SetupOutcome::NoChange {
                summary: "A model credential is already connected.".to_string(),
            },
            Ok(LoginFlowResult::LoggedIn) => SetupOutcome::Completed {
                summary: "Connected. Start chatting \u{b7} /add to extend your agent".to_string(),
                requires_restart: true,
            },
            Ok(LoginFlowResult::Cancelled) => SetupOutcome::Cancelled,
            Ok(LoginFlowResult::Failed) => SetupOutcome::Failed {
                message: "The sign-in did not leave a usable credential.".to_string(),
            },
            Ok(LoginFlowResult::Unavailable) => SetupOutcome::Failed {
                message: "Could not reach the identity provider.".to_string(),
            },
            Ok(LoginFlowResult::CliMissing) => SetupOutcome::Failed {
                message: "No credential store is reachable on this host.".to_string(),
            },
            Err(error) => SetupOutcome::Failed {
                message: error.to_string(),
            },
        }
    }

    async fn run_add(&self, renderer: &dyn SetupFlowRenderer, query: &str) -> SetupOutcome {
        let trimmed = query.trim();
        let listed = adam_setup::api::integration_list();
        let kind = if trimmed.is_empty() {
            match Self::pick_integration(renderer, &listed).await {
                Some(kind) => kind,
                None => return SetupOutcome::Cancelled,
            }
        } else if listed.iter().any(|entry| entry.kind == trimmed) {
            trimmed.to_string()
        } else {
            let needle = trimmed.to_lowercase();
            let matches: Vec<_> = listed
                .iter()
                .filter(|entry| {
                    entry.kind.to_lowercase().contains(&needle)
                        || entry.label.to_lowercase().contains(&needle)
                })
                .collect();
            match matches.as_slice() {
                [only] => only.kind.clone(),
                _ => match Self::pick_integration(renderer, &listed).await {
                    Some(kind) => kind,
                    None => return SetupOutcome::Cancelled,
                },
            }
        };

        // SAFETY: see `TuiPrompter::attach`'s doc — the `Arc` (and `services`, its only owner
        // here) is dropped at the end of this function.
        let prompter = unsafe { TuiPrompter::attach(renderer) };
        let services = adam_setup::SetupServices::new(prompter);
        let request = adam_setup::api::IntegrationRequest::new(kind.clone(), &self.app_root);
        match adam_setup::api::integration_add(request, &services).await {
            Ok(adam_setup::integrations::IntegrationSetupResult::Done(completion)) => {
                let mut summary = format!("Configured {kind}.");
                if let Some(fact) = completion.facts.first() {
                    summary = format!("Configured {kind} \u{2014} {} {}", fact.label, fact.value);
                }
                SetupOutcome::Completed {
                    summary,
                    requires_restart: completion.deployment_required,
                }
            }
            Ok(adam_setup::integrations::IntegrationSetupResult::Cancelled) => {
                SetupOutcome::Cancelled
            }
            Err(error) => SetupOutcome::Failed {
                message: error.to_string(),
            },
        }
    }

    async fn pick_integration(
        renderer: &dyn SetupFlowRenderer,
        listed: &[adam_setup::IntegrationSummary],
    ) -> Option<String> {
        let options = listed
            .iter()
            .map(|entry| {
                let mut option = SetupPanelOption::new(entry.kind.clone(), entry.label.clone());
                if let Some(hint) = &entry.hint {
                    option = option.with_hint(hint.clone());
                }
                option
            })
            .collect();
        let request = SetupSelectRequest::Search {
            base: SetupSelectRequestBase {
                message: "Add to your agent".to_string(),
                description: None,
                metadata: Vec::new(),
                options,
                notices: Vec::new(),
                navigation: None,
            },
            task_list_layout: false,
            initial_value: None,
            placeholder: Some("Search integrations".to_string()),
            search_action: None,
        };
        match renderer.read_select(request).await {
            SetupSelectResult::Chosen(mut values) if !values.is_empty() => Some(values.remove(0)),
            _ => None,
        }
    }

    async fn run_deploy(&self, renderer: &dyn SetupFlowRenderer) -> SetupOutcome {
        // SAFETY: see `TuiPrompter::attach`'s doc.
        let prompter = unsafe { TuiPrompter::attach(renderer) };
        let request = adam_setup::api::DeployRequest::new(&self.app_root).interactive(true);
        let services = adam_setup::SetupServices::new(prompter);
        match adam_setup::api::deploy(request, &services).await {
            Ok(adam_setup::api::DeployFlowResult::Deployed { production_url }) => {
                let summary = match production_url {
                    Some(url) => format!("Deployed \u{2014} {url}"),
                    None => "Deployed.".to_string(),
                };
                SetupOutcome::Completed {
                    summary,
                    requires_restart: false,
                }
            }
            Ok(adam_setup::api::DeployFlowResult::Cancelled) => SetupOutcome::Cancelled,
            Ok(adam_setup::api::DeployFlowResult::LocalModel) => SetupOutcome::Failed {
                message: "This agent is wired to a local model, which cannot be deployed.".to_string(),
            },
            Ok(adam_setup::api::DeployFlowResult::NeedsLink) => SetupOutcome::Failed {
                message:
                    "Not linked to a deploy target. Run `adam link` in an interactive terminal to link it."
                        .to_string(),
            },
            Ok(adam_setup::api::DeployFlowResult::ToolMissing { tool, command }) => SetupOutcome::Failed {
                message: format!("`{tool}` is required to deploy this target: install it (`{command}`)."),
            },
            Err(error) => SetupOutcome::Failed { message: error.to_string() },
        }
    }

    fn is_installed(&self, kind: &str) -> bool {
        let Some(catalog_entry) = adam_catalog::get_integration_entry(kind) else {
            return false;
        };
        let dir = match catalog_entry.kind {
            adam_catalog::IntegrationKind::Channel => "channels",
            adam_catalog::IntegrationKind::Connection => "connections",
            adam_catalog::IntegrationKind::Instrumentation => "instrumentation",
            adam_catalog::IntegrationKind::Memory => "memory",
            adam_catalog::IntegrationKind::Extension => "extensions",
        };
        self.app_root
            .join("agent")
            .join(dir)
            .join(format!("{kind}.rs"))
            .exists()
    }
}

impl SetupBridge for AdamSetupTuiBridge {
    fn login<'a>(&'a self, renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Connecting your model", SetupFlowIndicator::Pulse);
            let outcome = self.run_login(renderer, false).await;
            renderer.end(outcome.is_failure());
            outcome
        })
    }

    fn add<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
        query: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Add to your agent", SetupFlowIndicator::Pulse);
            let outcome = self.run_add(renderer, query).await;
            renderer.end(true);
            outcome
        })
    }

    fn deploy<'a>(&'a self, renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Deploy your agent", SetupFlowIndicator::Spinner);
            let outcome = self.run_deploy(renderer).await;
            renderer.end(true);
            outcome
        })
    }

    fn run_wizard<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Get your agent running", SetupFlowIndicator::Spinner);
            // eve's onboarding wizard's first, unconditional step is a model credential — every
            // later step (deploy target, channels) is unreachable without one. adam's wizard here
            // covers that first step; see this crate's report for what the fuller sequence
            // (deploy-target offer, `setup_issues` re-check) still needs.
            let outcome = self.run_login(renderer, false).await;
            renderer.end(outcome.is_failure());
            outcome
        })
    }

    fn refresh_credentials<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
        _provider: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(async move {
            renderer.begin("Connecting your model", SetupFlowIndicator::Pulse);
            // `adam-setup`'s login flow is not yet provider-scoped (it only ever resolves the one
            // model credential ladder), so `_provider` cannot narrow it further today.
            let outcome = self.run_login(renderer, true).await;
            renderer.end(outcome.is_failure());
            outcome
        })
    }

    fn setup_issues(&self) -> BridgeFuture<'_, Vec<SetupIssue>> {
        Box::pin(async move {
            let env = adam_tui::env::SystemEnv;
            let exists = |path: &Path| path.exists();
            let context = BootDetectionContext {
                app_root: self.app_root.clone(),
                env: &env,
                info: None,
                path_exists: &exists,
            };
            detect_setup_issues(&default_boot_detections(), &context)
        })
    }

    fn registry_entries<'a>(&'a self, query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
        Box::pin(async move {
            let needle = query.trim().to_lowercase();
            adam_setup::api::integration_list()
                .into_iter()
                .filter(|entry| {
                    needle.is_empty()
                        || entry.kind.to_lowercase().contains(&needle)
                        || entry.label.to_lowercase().contains(&needle)
                })
                .map(|entry| RegistryEntry {
                    installed: self.is_installed(&entry.kind),
                    name: entry.kind,
                    description: entry.hint.unwrap_or(entry.label),
                    namespace: None,
                })
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oauth_secret_is_generated_then_reused_then_env_overrides() {
        // One test, not two: `resolve_oauth_secret` reads the real process environment, which
        // every `#[test]` in this binary shares — running an env-var-setting case concurrently
        // with one that asserts the var is absent is a data race (and was, until this merge; see
        // the SetupBridge wiring report). Keeping every `ADAM_OAUTH_SECRET` mutation inside one
        // test's own sequential body is the simplest fix short of a workspace-wide `EnvReader`
        // seam for this crate.
        let dir = tempfile::tempdir().expect("tempdir");
        let adam_dir = dir.path().join(".adam");
        std::fs::create_dir_all(&adam_dir).expect("mkdir");

        let first = AdamSetupTuiBridge::resolve_oauth_secret(&adam_dir).expect("generated");
        assert!(!first.is_empty());
        let second = AdamSetupTuiBridge::resolve_oauth_secret(&adam_dir).expect("reused");
        assert_eq!(first, second);

        // SAFETY: test-only; no other test in this binary reads or writes `OAUTH_SECRET_ENV`,
        // and the mutation is reverted before this test returns.
        unsafe {
            std::env::set_var(OAUTH_SECRET_ENV, "from-env");
        }
        let overridden = AdamSetupTuiBridge::resolve_oauth_secret(&adam_dir).expect("secret");
        // SAFETY: see above.
        unsafe {
            std::env::remove_var(OAUTH_SECRET_ENV);
        }
        assert_eq!(overridden, "from-env");
    }

    #[test]
    fn is_installed_checks_the_scaffolded_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bridge = AdamSetupTuiBridge::new(dir.path());
        assert!(!bridge.is_installed("slack"));
        let channels_dir = dir.path().join("agent").join("channels");
        std::fs::create_dir_all(&channels_dir).expect("mkdir");
        std::fs::write(channels_dir.join("slack.rs"), "// stub\n").expect("write");
        assert!(bridge.is_installed("slack"));
    }

    #[tokio::test]
    async fn login_short_circuits_when_a_credential_file_already_exists() {
        // Mirrors `adam-setup`'s own `short_circuits_when_already_logged_in` test
        // (`crates/adam-setup/src/flows/login.rs`), driven through the TUI bridge instead of
        // calling `run_login_flow` directly — proves the adapter's happy path never has to touch
        // the renderer at all (no question is ever asked).
        let dir = tempfile::tempdir().expect("tempdir");
        tokio::fs::write(dir.path().join(".env.local"), "AI_GATEWAY_API_KEY=key\n")
            .await
            .expect("write");
        let bridge = AdamSetupTuiBridge::new(dir.path());
        let renderer = adam_tui::tui_prompter::TuiPrompter::new();

        let outcome = SetupBridge::login(&bridge, &renderer).await;

        assert_eq!(
            outcome,
            SetupOutcome::NoChange {
                summary: "A model credential is already connected.".to_string(),
            }
        );
        // `begin`/`end` still bracket the call even though no question was ever asked; `end`
        // clears the title it set, so by the time the outcome is back there is no open region.
        assert!(renderer.title().is_none());
    }

    #[tokio::test]
    async fn registry_entries_filters_by_query_and_reports_installed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let channels_dir = dir.path().join("agent").join("channels");
        std::fs::create_dir_all(&channels_dir).expect("mkdir");
        std::fs::write(channels_dir.join("slack.rs"), "// stub\n").expect("write");
        let bridge = AdamSetupTuiBridge::new(dir.path());

        let all = SetupBridge::registry_entries(&bridge, "").await;
        assert!(all.iter().any(|entry| entry.name == "slack"));
        let slack = all
            .iter()
            .find(|entry| entry.name == "slack")
            .expect("slack entry");
        assert!(slack.installed);

        let filtered = SetupBridge::registry_entries(&bridge, "slack").await;
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].name, "slack");

        let none = SetupBridge::registry_entries(&bridge, "no-such-integration").await;
        assert!(none.is_empty());
    }

    #[tokio::test]
    async fn setup_issues_flags_a_missing_environment_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bridge = AdamSetupTuiBridge::new(dir.path());
        let issues = SetupBridge::setup_issues(&bridge).await;
        assert!(
            issues
                .iter()
                .any(|issue| issue == &SetupIssue::attention("Environment file", "/login"))
        );
    }
}
