//! `adam add <item>`: install a registry item, then run the setup commands it declares
//! (eve `cli/commands/registry.ts` `runAddCommand`, `registry-declared-setups.ts`
//! `runDeclaredSetups`, `registry-recovery.ts` reminders, `setup-headless.ts` events).
//!
//! eve spawns each declared setup (`{package, bin, args}`) as a child speaking the registry-setup
//! IPC protocol. adam keeps that for third-party packages (`cargo run -p <package> --bin <bin>`
//! through [`adam_setup::flows::registry::run_declared_setup_via_cargo`]), and runs its own CLI's
//! setups (`adam-cli`/`adam` `integration setup <kind>`) in-process through
//! [`adam_setup::api::integration_add`], the same flow `adam integration setup` and the TUI's
//! `/add` use. Either way the effective argument list is eve's: the declared args, then `--yes`,
//! `--force` (for adam's own `integration setup`), `--non-interactive` and every
//! `--answer key=<JSON>`.
//!
//! Without a terminal, `--non-interactive` runs the setups headlessly: `progress` and `completed`
//! NDJSON on stdout, a `blocked` event on stderr with exit 2 when a setup needs an answer, and a
//! `failed` event with exit 1 when one fails. `-y` alone runs them with recommended defaults.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_registry::metadata::{RegistrySetupCommand, adam_metadata_from_registry_item};
use adam_registry::presentation::{SearchSection, format_search_results};
use adam_registry::{AddOutcome, RegistryError, RegistryItem};
use adam_setup::prompter::{PromptOption, Prompter, SelectCommon, SingleSelectOptions};
use adam_setup::registry_setup::{
    RegistrySetupCompletion, RegistrySetupOutcome, merge_registry_setup_completions,
};
use adam_setup::setup_answers::{
    BLOCKED_EXIT_CODE, HeadlessSetupEvent, SetupAnswerMap, parse_setup_answer, registry_blocker_for,
};
use adam_setup::{SetupError, SetupResult};

/// `runAddCommand` options (eve `AddCommandOptions` + `setupAuthorized`).
#[derive(Clone, Debug, Default)]
pub struct AddCommandOptions {
    pub skip_install: bool,
    pub overwrite: bool,
    pub skip_setup: bool,
    pub yes: bool,
    pub non_interactive: bool,
    pub answers: SetupAnswerMap,
    /// The caller already asked whether to run setup (eve: the TUI's `installRegistryItem`).
    pub setup_authorized: bool,
}

/// Where `adam add` writes its lines (eve `RegistryCommandLogger`): `log` is stdout, `error` is
/// stderr.
pub trait AddLogger {
    fn log(&self, message: &str);
    fn error(&self, message: &str);
}

/// The process's stdout/stderr.
pub struct StdioLogger;

impl AddLogger for StdioLogger {
    fn log(&self, message: &str) {
        println!("{message}");
    }
    fn error(&self, message: &str) {
        eprintln!("{message}");
    }
}

/// A failed install, with the rollback detail a headless caller reports in its `failed` event
/// (eve `installRegistryItemTransaction`'s catch). adam has one failure code
/// (`dependency_install`); eve's pnpm-specific `pnpm_build_policy` code has no adam equivalent.
pub struct InstallFailure {
    pub message: String,
    pub rolled_back: bool,
    pub changed: Vec<String>,
}

/// eve `AddCommandDependencies` + `RegistrySetupDependencies`: the registry, the setup runner and
/// the terminal, injectable for tests.
#[async_trait::async_trait(?Send)]
pub trait AddCommandDependencies {
    /// The official registry base URL items are resolved against.
    fn official_registry_base(&self) -> Result<String, String>;
    /// Resolves one item's manifest without installing it (`getRegistryItems`). A
    /// [`RegistryError::NotFound`] makes `adam add` print suggestions instead of failing outright.
    async fn show(&self, item: &str) -> Result<RegistryItem, RegistryError>;
    /// Catalog sections matching a not-found item (`printAddSuggestions`' search).
    async fn suggestions(&self, item: &str) -> Vec<SearchSection>;
    /// The adam version `meta.adam.requires` is checked against (eve
    /// `resolveInstalledPackageInfo().version`).
    fn installed_adam_version(&self) -> String;
    /// Installs one item's files and dependencies (`addRegistryItems`).
    async fn install(&self, item: &str, overwrite: bool) -> Result<AddOutcome, InstallFailure>;
    /// Runs one declared setup with its effective arguments (`runRegistrySetupCommand`).
    async fn run_setup(
        &self,
        setup: &RegistrySetupCommand,
        item: &str,
        prompter: Arc<dyn Prompter>,
    ) -> SetupResult<RegistrySetupOutcome>;
    /// eve `hasInteractiveTerminal`.
    fn has_interactive_terminal(&self) -> bool;
    /// eve `createPrompter` / `createHeadlessPrompter`.
    fn create_prompter(&self, headless: bool) -> Arc<dyn Prompter>;
}

/// eve `setupResumeCommand`.
pub fn setup_resume_command(item: &str) -> String {
    let plain = !item.is_empty()
        && item
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '@' | '.' | '/' | ':' | '-'));
    let argument = if plain {
        item.to_string()
    } else {
        format!("'{}'", item.replace('\'', r"'\''"))
    };
    format!("adam add {argument} --skip-install")
}

/// eve `setupReminder`.
pub fn setup_reminder(item: &str, cancelled: bool) -> String {
    let action = if cancelled {
        "Setup cancelled."
    } else {
        "Setup skipped."
    };
    format!(
        "{action} Run `{}` when you're ready.",
        setup_resume_command(item)
    )
}

fn is_official_item_address(address: &str, official_base: &str) -> bool {
    address.starts_with(&format!("{official_base}/"))
}

/// Whether a declared setup is adam's own `integration setup` (eve: `eve`/`eve` `integration
/// setup`), the one setup `--overwrite` forwards `--force` to.
fn is_adam_integration_setup(setup: &RegistrySetupCommand) -> bool {
    is_adam_cli(setup)
        && setup.args.first().map(String::as_str) == Some("integration")
        && setup.args.get(1).map(String::as_str) == Some("setup")
}

fn is_adam_cli(setup: &RegistrySetupCommand) -> bool {
    adam_setup::flows::registry::is_adam_setup_command(setup)
}

/// A failure [`run_add_command`] prints with `logger.error` and exits 1 on (eve
/// `runRegistryAction`'s catch).
type AddError = String;

/// eve `runAddCommand`: returns the process exit code.
pub async fn run_add_command(
    logger: &dyn AddLogger,
    item: &str,
    options: &AddCommandOptions,
    deps: &dyn AddCommandDependencies,
) -> i32 {
    match add(logger, item, options, deps).await {
        Ok(code) => code,
        Err(message) => {
            logger.error(&message);
            1
        }
    }
}

async fn add(
    logger: &dyn AddLogger,
    item: &str,
    options: &AddCommandOptions,
    deps: &dyn AddCommandDependencies,
) -> Result<i32, AddError> {
    let official_base = deps.official_registry_base()?;
    let address = adam_registry::address::item_address(item, &official_base);
    let official = is_official_item_address(&address, &official_base);
    // Fetch the resolved address when it is a URL (so an `ADAM_DEV_OFFICIAL_REGISTRY_URL`
    // override is the registry the item comes from), otherwise the item as given.
    let fetch = if address.starts_with("http://") || address.starts_with("https://") {
        address.as_str()
    } else {
        item
    };
    if options.skip_install {
        if options.overwrite {
            return Err("--overwrite cannot be used with --skip-install.".to_string());
        }
        if options.skip_setup {
            return Err("--skip-install cannot be used with --skip-setup.".to_string());
        }
        if !official {
            return Err(
                "Setup flows are currently supported only for official adam registry items."
                    .to_string(),
            );
        }
    }

    // eve resolves the item before anything else (`resolveRegistryItemForAdd`): a not-found item
    // prints its error, then "Did you mean?" suggestions, and exits 1.
    let manifest = match deps.show(fetch).await {
        Ok(manifest) => manifest,
        Err(error @ RegistryError::NotFound { .. }) => {
            logger.error(&error.to_string());
            print_add_suggestions(logger, item, deps).await;
            return Ok(1);
        }
        Err(error) => return Err(error.to_string()),
    };
    // Setup metadata is read only from official items: a URL or namespaced item never runs setup
    // commands. `meta.adam.requires` is checked before `--skip-install` setup and before
    // installing alike.
    let metadata = if official {
        adam_metadata_from_registry_item(&manifest)
    } else {
        None
    };
    adam_registry::assert_compatible_adam_version(
        metadata
            .as_ref()
            .and_then(|metadata| metadata.requires.as_deref()),
        &deps.installed_adam_version(),
    )
    .map_err(|error| error.to_string())?;
    let declared_setups = metadata.and_then(|metadata| metadata.setup);

    if options.skip_install {
        let Some(setups) = declared_setups else {
            return Err(format!(
                "Registry item \"{item}\" does not declare a setup flow."
            ));
        };
        let code = match run_declared_setups(logger, item, &setups, options, false, deps).await? {
            DeclaredSetups::Completed(completion) => {
                report_completion(logger, item, &completion, options)
            }
            DeclaredSetups::Stopped(code) => code,
        };
        return Ok(code);
    }

    let declared_setups = declared_setups.unwrap_or_default();
    let outcome = match deps.install(fetch, options.overwrite).await {
        Ok(outcome) => outcome,
        Err(failure) => {
            // eve `installRegistryItemTransaction`'s catch: a headless caller gets the
            // rollback-aware `failed` event on stdout before the plain error propagates
            // (`runRegistryAction`'s own `logger.error`, below).
            if options.non_interactive {
                logger.log(
                    &HeadlessSetupEvent::install_failed(
                        item,
                        failure.message.clone(),
                        failure.rolled_back,
                        failure.changed.clone(),
                    )
                    .to_line(),
                );
            }
            return Err(failure.message);
        }
    };
    if !options.non_interactive {
        logger.log(&format!(
            "Installed {item} ({} file(s)).",
            outcome.installed_files.len()
        ));
    }
    let setups = if !declared_setups.is_empty() {
        declared_setups
    } else {
        return Ok(report_completion(
            logger,
            item,
            &RegistrySetupCompletion::default(),
            options,
        ));
    };
    let interactive = deps.has_interactive_terminal();
    if options.non_interactive {
        logger.log(&HeadlessSetupEvent::progress(format!("Installed {item}")).to_line());
    }
    if options.skip_setup {
        if options.non_interactive {
            return Ok(report_completion(
                logger,
                item,
                &RegistrySetupCompletion::default(),
                options,
            ));
        }
        logger.log(&setup_reminder(item, false));
        return Ok(0);
    }
    if !options.non_interactive && !options.yes && !interactive && !options.setup_authorized {
        logger.log(&setup_reminder(item, false));
        return Ok(0);
    }
    if !options.non_interactive && !options.yes && !options.setup_authorized {
        let prompter = deps.create_prompter(false);
        let answer = prompter
            .select(SingleSelectOptions {
                common: SelectCommon {
                    message: format!("Set up {item} now?"),
                    options: vec![
                        PromptOption::new("yes", "Yes"),
                        PromptOption::new("no", "No"),
                    ],
                    ..SelectCommon::default()
                },
                initial_value: Some("yes".to_string()),
                ..SingleSelectOptions::default()
            })
            .await;
        match answer {
            Ok(choice) if choice == "no" => {
                logger.log(&setup_reminder(item, false));
                return Ok(0);
            }
            Ok(_) => {}
            Err(SetupError::Cancelled) => {
                logger.log(&setup_reminder(item, true));
                return Ok(0);
            }
            Err(error) => return Err(error.to_string()),
        }
    }

    let code =
        match run_declared_setups(logger, item, &setups, options, options.overwrite, deps).await? {
            DeclaredSetups::Completed(completion) => {
                report_completion(logger, item, &completion, options)
            }
            DeclaredSetups::Stopped(code) => code,
        };
    Ok(code)
}

/// eve `printAddSuggestions`: "Did you mean?" and the matching catalog sections, or nothing when
/// no source has a match (or the catalog search failed).
async fn print_add_suggestions(
    logger: &dyn AddLogger,
    item: &str,
    deps: &dyn AddCommandDependencies,
) {
    let sections = deps.suggestions(item).await;
    if sections.iter().all(|section| section.items.is_empty()) {
        return;
    }
    logger.log("Did you mean?");
    logger.log(&format_search_results(
        Some(adam_registry::add_suggestion_query(item)),
        &sections,
    ));
}

/// eve `reportRegistryCompletion`: the `completed` event under `--non-interactive`.
fn report_completion(
    logger: &dyn AddLogger,
    item: &str,
    completion: &RegistrySetupCompletion,
    options: &AddCommandOptions,
) -> i32 {
    if options.non_interactive {
        logger.log(&HeadlessSetupEvent::completed(item, completion.deployment_required).to_line());
    }
    0
}

enum DeclaredSetups {
    Completed(RegistrySetupCompletion),
    /// Cancelled (exit 0), blocked (exit 2) or failed headlessly (exit 1); already reported.
    Stopped(i32),
}

/// The arguments one declared setup runs with (eve `runDeclaredSetups`' `args`).
pub fn effective_setup_command(
    setup: &RegistrySetupCommand,
    yes: bool,
    force: bool,
    non_interactive: bool,
    answers: &SetupAnswerMap,
) -> RegistrySetupCommand {
    let mut args = setup.args.clone();
    if yes {
        args.push("--yes".to_string());
    }
    if force && is_adam_integration_setup(setup) {
        args.push("--force".to_string());
    }
    if non_interactive {
        args.push("--non-interactive".to_string());
    }
    for (key, value) in answers {
        args.push("--answer".to_string());
        args.push(format!("{key}={value}"));
    }
    RegistrySetupCommand {
        package: setup.package.clone(),
        bin: setup.bin.clone(),
        args,
    }
}

/// eve `runDeclaredSetups`.
async fn run_declared_setups(
    logger: &dyn AddLogger,
    item: &str,
    setups: &[RegistrySetupCommand],
    options: &AddCommandOptions,
    force: bool,
    deps: &dyn AddCommandDependencies,
) -> Result<DeclaredSetups, AddError> {
    let prompter = deps.create_prompter(options.non_interactive);
    let mut completions = Vec::new();
    let failure = 'setups: {
        for setup in setups {
            let effective = effective_setup_command(
                setup,
                options.yes,
                force,
                options.non_interactive,
                &options.answers,
            );
            let outcome = match deps
                .run_setup(&effective, item, Arc::clone(&prompter))
                .await
            {
                Ok(outcome) => outcome,
                Err(SetupError::Cancelled) => RegistrySetupOutcome::Cancelled,
                Err(error) => break 'setups error.to_string(),
            };
            match outcome {
                RegistrySetupOutcome::Cancelled => {
                    logger.log(&setup_reminder(item, true));
                    return Ok(DeclaredSetups::Stopped(0));
                }
                RegistrySetupOutcome::Blocked { blocker } => {
                    if !options.non_interactive {
                        break 'setups "Setup requires more input.".to_string();
                    }
                    logger.error(
                        &HeadlessSetupEvent::blocked(item, true, &options.answers, blocker)
                            .to_line(),
                    );
                    return Ok(DeclaredSetups::Stopped(BLOCKED_EXIT_CODE));
                }
                RegistrySetupOutcome::Failed { error } => break 'setups error.message,
                RegistrySetupOutcome::Completed { completion } => {
                    for fact in &completion.facts {
                        logger.log(&format!("{}: {}", fact.label, fact.value));
                    }
                    completions.push(completion);
                }
            }
        }
        return Ok(DeclaredSetups::Completed(merge_registry_setup_completions(
            &completions,
        )));
    };
    if options.non_interactive {
        logger.error(&HeadlessSetupEvent::failed(item, &failure, &options.answers).to_line());
        return Ok(DeclaredSetups::Stopped(1));
    }
    Err(format!(
        "{failure} Try again with `{}`.",
        setup_resume_command(item)
    ))
}

// ---------------------------------------------------------------------------------------------
// Production dependencies
// ---------------------------------------------------------------------------------------------

/// The real registry, the real setup runners and the process terminal.
pub struct DefaultAddDependencies {
    pub app_root: PathBuf,
    pub io: adam_registry::RealIo,
    pub config: adam_registry::RegistryConfig,
    pub cargo_toml: PathBuf,
}

#[async_trait::async_trait(?Send)]
impl AddCommandDependencies for DefaultAddDependencies {
    fn official_registry_base(&self) -> Result<String, String> {
        adam_registry::address::resolve_official_registry_url(
            std::env::var(adam_registry::address::ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV)
                .ok()
                .as_deref(),
        )
        .map_err(|error| error.to_string())
    }

    async fn show(&self, item: &str) -> Result<RegistryItem, RegistryError> {
        adam_registry::show(&self.io, &self.config, item).await
    }

    async fn suggestions(&self, item: &str) -> Vec<SearchSection> {
        let result = adam_registry::add_suggestions(&self.io, &self.config, item).await;
        let official_base = adam_registry::address::official_registry_base().unwrap_or_default();
        crate::registry_cmd::search_sections(&result, &official_base)
    }

    fn installed_adam_version(&self) -> String {
        env!("CARGO_PKG_VERSION").to_string()
    }

    async fn install(&self, item: &str, overwrite: bool) -> Result<AddOutcome, InstallFailure> {
        adam_registry::add_item(
            &self.io,
            &self.config,
            &self.app_root,
            &self.cargo_toml,
            item,
            adam_registry::AddOptions {
                overwrite,
                host_adam_version: self.installed_adam_version(),
            },
        )
        .await
        .map_err(|error| match error {
            RegistryError::InstallFailed {
                message,
                rolled_back,
                changed,
            } => InstallFailure {
                message,
                rolled_back,
                changed,
            },
            other => InstallFailure {
                message: other.to_string(),
                rolled_back: true,
                changed: Vec::new(),
            },
        })
    }

    async fn run_setup(
        &self,
        setup: &RegistrySetupCommand,
        item: &str,
        prompter: Arc<dyn Prompter>,
    ) -> SetupResult<RegistrySetupOutcome> {
        if is_adam_cli(setup) {
            return run_adam_setup_in_process(&self.app_root, &setup.args, prompter).await;
        }
        adam_setup::flows::registry::run_declared_setup_via_cargo(
            setup,
            item,
            &self.app_root,
            prompter.as_ref(),
            adam_setup::Signal::none(),
        )
        .await
    }

    fn has_interactive_terminal(&self) -> bool {
        crate::link::has_interactive_terminal()
    }

    fn create_prompter(&self, headless: bool) -> Arc<dyn Prompter> {
        if headless || !self.has_interactive_terminal() {
            Arc::new(adam_setup::prompter::HeadlessPrompter::stdout())
        } else {
            Arc::new(adam_setup::PlainPrompter::stdio())
        }
    }
}

/// The parsed flags of an in-process `adam integration setup <kind> ...` declared setup.
#[derive(Debug, Default, PartialEq)]
struct AdamSetupArgs {
    kind: String,
    yes: bool,
    force: bool,
    non_interactive: bool,
    answers: SetupAnswerMap,
}

fn parse_adam_setup_args(args: &[String]) -> SetupResult<AdamSetupArgs> {
    let unsupported = || {
        SetupError::message(format!(
            "Unsupported adam setup command `adam {}`; registry items can declare `adam integration setup <kind>`.",
            args.join(" ")
        ))
    };
    let (Some("integration"), Some("setup"), Some(kind)) = (
        args.first().map(String::as_str),
        args.get(1).map(String::as_str),
        args.get(2),
    ) else {
        return Err(unsupported());
    };
    let mut parsed = AdamSetupArgs {
        kind: kind.clone(),
        ..AdamSetupArgs::default()
    };
    let mut rest = args[3..].iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--yes" | "-y" => parsed.yes = true,
            "--force" => parsed.force = true,
            "--non-interactive" => parsed.non_interactive = true,
            "--answer" => {
                let value = rest.next().ok_or_else(unsupported)?;
                let (key, answer) = parse_setup_answer(value).map_err(SetupError::message)?;
                parsed.answers.insert(key, answer);
            }
            _ => return Err(unsupported()),
        }
    }
    Ok(parsed)
}

/// Runs adam's own `integration setup <kind>` declared setup in-process, reporting the outcome the
/// way a registry-setup child would.
async fn run_adam_setup_in_process(
    app_root: &Path,
    args: &[String],
    prompter: Arc<dyn Prompter>,
) -> SetupResult<RegistrySetupOutcome> {
    let parsed = parse_adam_setup_args(args)?;
    let services = adam_setup::SetupServices::new(prompter);
    let request = adam_setup::api::IntegrationRequest::new(parsed.kind, app_root)
        .force(parsed.force)
        .non_interactive(parsed.non_interactive)
        .assume(parsed.yes)
        .with_answers(parsed.answers);
    match adam_setup::api::integration_add(request, &services).await {
        Ok(adam_setup::integrations::IntegrationSetupResult::Done(completion)) => {
            Ok(RegistrySetupOutcome::Completed { completion })
        }
        Ok(adam_setup::integrations::IntegrationSetupResult::Cancelled) => {
            Ok(RegistrySetupOutcome::Cancelled)
        }
        Err(SetupError::Cancelled) => Ok(RegistrySetupOutcome::Cancelled),
        Err(error) => match registry_blocker_for(&error) {
            Some(blocker) => Ok(RegistrySetupOutcome::Blocked { blocker }),
            None => Err(error),
        },
    }
}

#[cfg(test)]
mod tests;
