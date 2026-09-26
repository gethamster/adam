//! Ports the `runAddCommand` / `installRegistryItem` cases of eve `cli/commands/registry.test.ts`
//! (setup, headless events, flag refusals, not-found suggestions, the `requires` check). eve's
//! install-transaction rollback and pnpm build policy cases are covered where adam implements
//! them (`adam-registry`). eve's fake `resolveInstalledPackageInfo` reports eve 0.27.8; the fake
//! here reports the same adam version.
//!
//! Adapted (no adam/Rust equivalent), titles as in eve's `cli/commands/registry.test.ts`:
//! - "installs official items through the registry SDK": asserts the shadcn `getRegistryItems`/
//!   `addRegistryItems` SDK call shape; adam fetches catalogs itself (`adam-registry`), with no
//!   SDK dependency to assert a call shape against.
//! - "prepares declared pnpm build policy before installing" and "propagates an interactive
//!   build-policy abort without reporting an install": pnpm's build-script approval gate
//!   (`prepareDeclaredPnpmBuildPolicy`) has no Cargo equivalent; `RegistryInstallFailureCode` has
//!   no `pnpm_build_policy`-analog variant, since Cargo has no comparable build-script gate.
//! - "rolls back project files and reports a sanitized headless install failure": this specific
//!   failure is pnpm's `ERR_PNPM_IGNORED_BUILDS`/`pnpm_build_policy` failure code, which is
//!   npm-specific; adam's own general rollback-reporting case is ported as
//!   `reports_only_paths_that_rollback_could_not_restore`, below.
//! - "installs the official %s item before running its declared setup" (`web`/`slack`/`photon`):
//!   asserts `prepareWebRegistryProject` runs before the item install only for `web`.
//!   `prepareWebRegistryProject`/`assertCanInstallWebChat` scaffold a Next.js `tsconfig.json` for
//!   eve's Web Chat channel and are already N/A per `adam_registry::config`'s module doc (adam
//!   channels are native Rust/axum). The ordering/argument-translation behavior these cases also
//!   exercise for every kind (item install before declared setup; `--yes`/`--force` forwarded,
//!   `--force` only to adam's own `integration setup`) is independently ported by
//!   `runs_declared_setups_in_order_after_installation` and
//!   `overwrite_forwards_force_only_to_adams_own_integration_setup`, below.
//! - "rejects Web Chat at an unselected workspace root before mutation" and "installs Web Chat at
//!   the workspace root and sets up the selected member": both gate on `assertCanInstallWebChat`/
//!   `prepareWebRegistryProject`, the same Next.js-specific pieces above.

use std::path::PathBuf;
use std::sync::Mutex;

use adam_setup::prompter::{
    MultiSelectOptions, NoteTone, PasswordOptions, PrompterLog, TextOptions,
};
use adam_setup::registry_setup::{RegistrySetupBlocker, RegistrySetupError, RegistrySetupFact};
use serde_json::{Value, json};

use super::*;

#[derive(Default)]
struct Logger {
    logs: Mutex<Vec<String>>,
    errors: Mutex<Vec<String>>,
}

impl Logger {
    fn logs(&self) -> Vec<String> {
        self.logs.lock().unwrap().clone()
    }
    fn errors(&self) -> Vec<String> {
        self.errors.lock().unwrap().clone()
    }
    fn json_logs(&self) -> Vec<Value> {
        self.logs()
            .iter()
            .map(|line| serde_json::from_str(line).expect("NDJSON"))
            .collect()
    }
}

impl AddLogger for Logger {
    fn log(&self, message: &str) {
        self.logs.lock().unwrap().push(message.to_string());
    }
    fn error(&self, message: &str) {
        self.errors.lock().unwrap().push(message.to_string());
    }
}

struct NullLog;
impl PrompterLog for NullLog {
    fn message(&self, _: &str) {}
    fn info(&self, _: &str) {}
    fn success(&self, _: &str) {}
    fn warning(&self, _: &str) {}
    fn error(&self, _: &str) {}
    fn command_output(&self, _: &str) {}
}

/// eve `createFakePrompter`: answers every select with `single`, records the messages.
struct FakePrompter {
    single: Option<&'static str>,
    select_messages: Mutex<Vec<String>>,
    log: NullLog,
}

#[async_trait::async_trait]
impl Prompter for FakePrompter {
    async fn text(&self, _: TextOptions) -> SetupResult<String> {
        Err(SetupError::Cancelled)
    }
    async fn password(&self, _: PasswordOptions) -> SetupResult<String> {
        Err(SetupError::Cancelled)
    }
    async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
        self.select_messages
            .lock()
            .unwrap()
            .push(opts.common.message.clone());
        self.single.map(str::to_string).ok_or(SetupError::Cancelled)
    }
    async fn select_many(&self, _: MultiSelectOptions) -> SetupResult<Vec<String>> {
        Err(SetupError::Cancelled)
    }
    fn note(&self, _: &str, _: Option<&str>, _: NoteTone) {}
    fn intro(&self, _: &str, _: Option<&str>) {}
    fn outro(&self, _: &str) {}
    fn log(&self) -> &dyn PrompterLog {
        &self.log
    }
}

const OFFICIAL: &str = "https://registry.test/r";

type SetupResponse = fn() -> SetupResult<RegistrySetupOutcome>;

fn completed() -> SetupResult<RegistrySetupOutcome> {
    Ok(RegistrySetupOutcome::Completed {
        completion: RegistrySetupCompletion::default(),
    })
}

fn cancelled() -> SetupResult<RegistrySetupOutcome> {
    Ok(RegistrySetupOutcome::Cancelled)
}

/// A setup runner that throws (eve `WizardCancelledError`) instead of returning `{kind:
/// "cancelled"}"`, for `treats_a_cancellation_thrown_by_the_setup_cli_as_a_returned_one`.
fn cancelled_via_thrown_error() -> SetupResult<RegistrySetupOutcome> {
    Err(SetupError::Cancelled)
}

enum ShowFailure {
    NotFound,
    Other(&'static str),
}

struct FakeDeps {
    manifest: Value,
    show_failure: Option<ShowFailure>,
    suggestions: Vec<(&'static str, Vec<adam_registry::RegistryCatalogItem>)>,
    suggestion_queries: Mutex<Vec<String>>,
    setup_response: SetupResponse,
    interactive: bool,
    prompter: Arc<FakePrompter>,
    installs: Mutex<Vec<(String, bool)>>,
    install_failure: Option<InstallFailure>,
    shows: Mutex<Vec<String>>,
    setup_calls: Mutex<Vec<(RegistrySetupCommand, String)>>,
    prompters: Mutex<Vec<usize>>,
}

impl FakeDeps {
    fn new(manifest: Value) -> Self {
        Self {
            manifest,
            show_failure: None,
            suggestions: Vec::new(),
            suggestion_queries: Mutex::new(Vec::new()),
            setup_response: completed,
            interactive: false,
            prompter: Arc::new(FakePrompter {
                single: None,
                select_messages: Mutex::new(Vec::new()),
                log: NullLog,
            }),
            installs: Mutex::new(Vec::new()),
            install_failure: None,
            shows: Mutex::new(Vec::new()),
            setup_calls: Mutex::new(Vec::new()),
            prompters: Mutex::new(Vec::new()),
        }
    }

    /// Ports eve `registry.test.ts` "reports only paths that rollback could not restore": the
    /// install transaction failed and rollback could not fully restore `changed`.
    fn install_failing(
        mut self,
        message: &'static str,
        rolled_back: bool,
        changed: &[&str],
    ) -> Self {
        self.install_failure = Some(InstallFailure {
            message: message.to_string(),
            rolled_back,
            changed: changed.iter().map(|path| path.to_string()).collect(),
        });
        self
    }

    fn responding(mut self, response: SetupResponse) -> Self {
        self.setup_response = response;
        self
    }

    fn interactive_answering(mut self, single: &'static str) -> Self {
        self.interactive = true;
        self.prompter = Arc::new(FakePrompter {
            single: Some(single),
            select_messages: Mutex::new(Vec::new()),
            log: NullLog,
        });
        self
    }

    fn setup_calls(&self) -> Vec<(RegistrySetupCommand, String)> {
        self.setup_calls.lock().unwrap().clone()
    }

    fn installs(&self) -> usize {
        self.installs.lock().unwrap().len()
    }

    fn item(&self) -> RegistryItem {
        serde_json::from_value(self.manifest.clone()).expect("manifest")
    }
}

#[async_trait::async_trait(?Send)]
impl AddCommandDependencies for FakeDeps {
    fn official_registry_base(&self) -> Result<String, String> {
        Ok(OFFICIAL.to_string())
    }

    async fn show(&self, item: &str) -> Result<RegistryItem, RegistryError> {
        self.shows.lock().unwrap().push(item.to_string());
        match &self.show_failure {
            Some(ShowFailure::NotFound) => Err(RegistryError::NotFound {
                item: item.to_string(),
            }),
            Some(ShowFailure::Other(message)) => Err(RegistryError::message(*message)),
            None => Ok(self.item()),
        }
    }

    async fn suggestions(&self, item: &str) -> Vec<SearchSection> {
        self.suggestion_queries
            .lock()
            .unwrap()
            .push(item.to_string());
        self.suggestions
            .iter()
            .map(|(label, items)| SearchSection {
                label: (*label).to_string(),
                items: items.clone(),
                total: items.len(),
            })
            .collect()
    }

    fn installed_adam_version(&self) -> String {
        "0.27.8".to_string()
    }

    async fn install(&self, item: &str, overwrite: bool) -> Result<AddOutcome, InstallFailure> {
        self.installs
            .lock()
            .unwrap()
            .push((item.to_string(), overwrite));
        if let Some(failure) = &self.install_failure {
            return Err(InstallFailure {
                message: failure.message.clone(),
                rolled_back: failure.rolled_back,
                changed: failure.changed.clone(),
            });
        }
        let declared_setups = adam_metadata_from_registry_item(&self.item())
            .and_then(|metadata| metadata.setup)
            .unwrap_or_default();
        Ok(AddOutcome {
            installed_files: vec![PathBuf::from("/project/agent/file.rs")],
            added_dependencies: Vec::new(),
            declared_setups,
            env_vars: Vec::new(),
        })
    }

    async fn run_setup(
        &self,
        setup: &RegistrySetupCommand,
        item: &str,
        prompter: Arc<dyn Prompter>,
    ) -> SetupResult<RegistrySetupOutcome> {
        self.setup_calls
            .lock()
            .unwrap()
            .push((setup.clone(), item.to_string()));
        self.prompters
            .lock()
            .unwrap()
            .push(Arc::as_ptr(&prompter).cast::<()>() as usize);
        (self.setup_response)()
    }

    fn has_interactive_terminal(&self) -> bool {
        self.interactive
    }

    fn create_prompter(&self, _headless: bool) -> Arc<dyn Prompter> {
        self.prompter.clone()
    }
}

fn command(package: &str, bin: &str, args: &[&str]) -> RegistrySetupCommand {
    RegistrySetupCommand {
        package: package.to_string(),
        bin: bin.to_string(),
        args: args.iter().map(|arg| (*arg).to_string()).collect(),
    }
}

fn with_setup(setup: Value) -> Value {
    json!({"name": "item", "type": "registry:item", "meta": {"adam": {"setup": setup}}})
}

fn web_setup() -> Value {
    with_setup(
        json!([{"package": "adam-cli", "bin": "adam", "args": ["integration", "setup", "web"]}]),
    )
}

fn slack_setup() -> Value {
    with_setup(json!([{"package": "@acme/slack", "bin": "adam-slack", "args": ["setup"]}]))
}

fn options() -> AddCommandOptions {
    AddCommandOptions::default()
}

async fn run(item: &str, options: AddCommandOptions, deps: &FakeDeps) -> (Logger, i32) {
    let logger = Logger::default();
    let code = run_add_command(&logger, item, &options, deps).await;
    (logger, code)
}

#[tokio::test]
async fn reports_completion_after_installing_an_item_without_setup_headlessly() {
    let deps = FakeDeps::new(json!({"name": "extension/browser", "type": "registry:item"}));
    let (logger, code) = run(
        "extension/browser",
        AddCommandOptions {
            non_interactive: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        logger.json_logs(),
        vec![json!({
            "version": 1,
            "type": "completed",
            "item": "extension/browser",
            "completedItems": ["extension/browser"],
        })]
    );
}

/// Ports eve `registry.test.ts` "reports only paths that rollback could not restore": a failed
/// install transaction's `changed` paths (what rollback could not put back) reach a headless
/// caller in the `failed` event. `adam_registry::add::add_item`'s own sanitization (the surfaced
/// message is always the generic failure-code text, never the underlying error) and its genuine
/// (not faked) rollback-restore-failure case are ported at
/// `adam_registry::add::tests::sanitizes_a_failed_installs_message_and_reports_a_full_rollback`
/// and `adam_registry::add::tests::reports_only_paths_that_rollback_could_not_restore`; this test
/// is the CLI wiring on top: the gap this branch found and fixed was upstream of `add_item`'s
/// existing snapshot/rollback — the transaction's rollback detail (`rolled_back`/`changed`) was
/// discarded into a plain string before it ever reached `adam add`'s headless event.
#[tokio::test]
async fn reports_only_paths_that_rollback_could_not_restore() {
    let message =
        "Dependency installation failed. Retry the adam add command in a terminal for details.";
    let deps = FakeDeps::new(json!({"name": "extension/browser", "type": "registry:item"}))
        .install_failing(message, false, &["Cargo.toml"]);
    let (logger, code) = run(
        "extension/browser",
        AddCommandOptions {
            non_interactive: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 1);
    let event: Value = serde_json::from_str(&logger.logs()[0]).unwrap();
    assert_eq!(
        event,
        json!({
            "version": 1,
            "type": "failed",
            "item": "extension/browser",
            "completedItems": [],
            "message": message,
            "failureCode": "dependency_install",
            "rolledBack": false,
            "changed": ["Cargo.toml"],
        })
    );
    assert_eq!(logger.errors(), vec![message.to_string()]);
}

#[tokio::test]
async fn surfaces_required_deployment_in_non_interactive_completion() {
    fn deploy_required() -> SetupResult<RegistrySetupOutcome> {
        Ok(RegistrySetupOutcome::Completed {
            completion: RegistrySetupCompletion {
                facts: Vec::new(),
                deployment_required: true,
            },
        })
    }
    let deps = FakeDeps::new(web_setup()).responding(deploy_required);
    let (logger, code) = run(
        "channel/web",
        AddCommandOptions {
            non_interactive: true,
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        logger.json_logs().last().unwrap(),
        &json!({
            "version": 1,
            "type": "completed",
            "item": "channel/web",
            "completedItems": ["channel/web"],
            "deploymentRequired": true,
            "next": {"command": "adam", "args": ["deploy"]},
        })
    );
    // eve's effective arguments: declared args, then --yes, then --non-interactive.
    assert_eq!(
        deps.setup_calls()[0].0,
        command(
            "adam-cli",
            "adam",
            &["integration", "setup", "web", "--yes", "--non-interactive"]
        )
    );
}

#[tokio::test]
async fn completes_the_resumed_setup_that_a_blocked_item_hands_back() {
    let deps = FakeDeps::new(web_setup());
    let (logger, code) = run(
        "channel/web",
        AddCommandOptions {
            non_interactive: true,
            skip_install: true,
            answers: SetupAnswerMap::from([("phoneNumber".to_string(), json!("+15551234567"))]),
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(deps.installs(), 0);
    assert_eq!(
        logger.json_logs().last().unwrap(),
        &json!({
            "version": 1,
            "type": "completed",
            "item": "channel/web",
            "completedItems": ["channel/web"],
        })
    );
    assert_eq!(
        deps.setup_calls()[0].0.args,
        vec![
            "integration",
            "setup",
            "web",
            "--non-interactive",
            "--answer",
            "phoneNumber=\"+15551234567\""
        ]
    );
}

#[tokio::test]
async fn accepts_a_legacy_singular_setup_command() {
    let deps = FakeDeps::new(with_setup(
        json!({"package": "adam-cli", "bin": "adam", "args": ["integration", "setup", "web"]}),
    ));
    let (_, code) = run(
        "channel/web",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        deps.setup_calls(),
        vec![(
            command(
                "adam-cli",
                "adam",
                &["integration", "setup", "web", "--yes"]
            ),
            "channel/web".to_string()
        )]
    );
}

#[tokio::test]
async fn runs_declared_setups_in_order_after_installation() {
    let deps = FakeDeps::new(with_setup(json!([
        {"package": "adam-cli", "bin": "adam", "args": ["integration", "setup", "linear-channel"]},
        {"package": "adam-cli", "bin": "adam", "args": ["integration", "connect", "linear"]},
    ])));
    let (_, code) = run(
        "integration/linear",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    let calls = deps.setup_calls();
    assert_eq!(
        calls[0].0,
        command(
            "adam-cli",
            "adam",
            &["integration", "setup", "linear-channel", "--yes"]
        )
    );
    assert_eq!(
        calls[1].0,
        command(
            "adam-cli",
            "adam",
            &["integration", "connect", "linear", "--yes"]
        )
    );
    let prompters = deps.prompters.lock().unwrap().clone();
    assert_eq!(prompters[0], prompters[1]);
}

#[tokio::test]
async fn stops_declared_setups_when_one_is_cancelled() {
    let deps = FakeDeps::new(with_setup(json!([
        {"package": "adam-cli", "bin": "adam", "args": ["integration", "setup", "linear-channel"]},
        {"package": "adam-cli", "bin": "adam", "args": ["integration", "connect", "linear"]},
    ])))
    .responding(cancelled);
    let (logger, code) = run(
        "integration/linear",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(deps.setup_calls().len(), 1);
    assert_eq!(
        logger.logs()[1..],
        [
            "Setup cancelled. Run `adam add integration/linear --skip-install` when you're ready."
                .to_string()
        ]
    );
}

#[tokio::test]
async fn skips_setup_in_non_interactive_use_and_prints_the_resume_command() {
    let deps = FakeDeps::new(slack_setup());
    let (logger, code) = run("channel/slack", options(), &deps).await;
    assert_eq!(code, 0);
    assert!(deps.setup_calls().is_empty());
    assert_eq!(
        logger.logs().last().unwrap(),
        "Setup skipped. Run `adam add channel/slack --skip-install` when you're ready."
    );
}

#[tokio::test]
async fn reports_completion_when_non_interactive_setup_is_skipped() {
    let deps = FakeDeps::new(slack_setup());
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            non_interactive: true,
            skip_setup: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        logger.json_logs(),
        vec![
            json!({"version": 1, "type": "progress", "message": "Installed channel/slack"}),
            json!({
                "version": 1,
                "type": "completed",
                "item": "channel/slack",
                "completedItems": ["channel/slack"],
            }),
        ]
    );
}

#[tokio::test]
async fn does_not_ask_again_after_the_tui_authorizes_installation() {
    let deps = FakeDeps::new(slack_setup()).interactive_answering("no");
    let (_, code) = run(
        "channel/slack",
        AddCommandOptions {
            setup_authorized: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert!(deps.prompter.select_messages.lock().unwrap().is_empty());
    assert_eq!(
        deps.setup_calls(),
        vec![(
            command("@acme/slack", "adam-slack", &["setup"]),
            "channel/slack".to_string()
        )]
    );
}

#[tokio::test]
async fn asks_before_setup_and_prints_the_resume_command_when_declined() {
    let deps = FakeDeps::new(slack_setup()).interactive_answering("no");
    let (logger, code) = run("channel/slack", options(), &deps).await;
    assert_eq!(code, 0);
    assert_eq!(
        *deps.prompter.select_messages.lock().unwrap(),
        vec!["Set up channel/slack now?".to_string()]
    );
    assert!(deps.setup_calls().is_empty());
    assert_eq!(
        logger.logs().last().unwrap(),
        "Setup skipped. Run `adam add channel/slack --skip-install` when you're ready."
    );
}

#[tokio::test]
async fn prints_the_resume_command_when_the_setup_cli_cancels() {
    let deps = FakeDeps::new(slack_setup()).responding(cancelled);
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        logger.logs().last().unwrap(),
        "Setup cancelled. Run `adam add channel/slack --skip-install` when you're ready."
    );
}

/// Ports eve `registry.test.ts` "treats a cancellation thrown by the setup CLI like a returned
/// one": eve's `runSetup` can either return `{kind: "cancelled"}` or throw a
/// `WizardCancelledError`; `runDeclaredSetups` treats both the same way. adam's `run_setup` seam
/// mirrors this with `Err(SetupError::Cancelled)` (`run_declared_setups`'s `Err(SetupError::
/// Cancelled) => RegistrySetupOutcome::Cancelled` fallback); this drives that fallback and asserts
/// it prints the identical resume-command reminder as the `Ok(RegistrySetupOutcome::Cancelled)`
/// path above.
#[tokio::test]
async fn treats_a_cancellation_thrown_by_the_setup_cli_as_a_returned_one() {
    let deps = FakeDeps::new(slack_setup()).responding(cancelled_via_thrown_error);
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        logger.logs().last().unwrap(),
        "Setup cancelled. Run `adam add channel/slack --skip-install` when you're ready."
    );
    assert!(logger.errors().is_empty());
}

/// Ports eve `registry.test.ts` "returns unfinished setup to the TUI as a structured resume
/// command": eve's TUI calls a separate `installRegistryItem`, which resolves to `{output: [],
/// setupIncomplete: {resumeCommand}}` instead of printing and returning an exit code.
/// `adam-cli` has one entry point (`run_add_command`) for both the CLI and the TUI (the TUI passes
/// `setup_authorized: true`, having already decided to run setup, per the doc on
/// [`AddCommandOptions::setup_authorized`]) and surfaces everything through [`AddLogger`] rather
/// than a structured return value. This drives the TUI-authorized path (`setup_authorized: true`,
/// no `--yes`/`--non-interactive`) into a cancelled setup and asserts the same resume-command
/// reminder eve returns structurally reaches the logger instead.
#[tokio::test]
async fn returns_unfinished_setup_as_a_resume_command_for_tui_callers() {
    let deps = FakeDeps::new(slack_setup()).responding(cancelled);
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            setup_authorized: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        logger.logs().last().unwrap(),
        "Setup cancelled. Run `adam add channel/slack --skip-install` when you're ready."
    );
    assert!(logger.errors().is_empty());
}

#[tokio::test]
async fn runs_setup_directly_without_installing_the_item() {
    let deps = FakeDeps::new(slack_setup());
    let (_, code) = run(
        "channel/slack",
        AddCommandOptions {
            skip_install: true,
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert_eq!(deps.installs(), 0);
    assert_eq!(
        deps.setup_calls(),
        vec![(
            command("@acme/slack", "adam-slack", &["setup", "--yes"]),
            "channel/slack".to_string()
        )]
    );
}

#[tokio::test]
async fn rejects_overwrite_with_skip_install() {
    let deps = FakeDeps::new(slack_setup());
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            skip_install: true,
            overwrite: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 1);
    assert_eq!(
        logger.errors(),
        vec!["--overwrite cannot be used with --skip-install."]
    );
    assert!(deps.shows.lock().unwrap().is_empty());
    assert_eq!(deps.installs(), 0);
}

#[tokio::test]
async fn rejects_skip_setup_with_skip_install() {
    let deps = FakeDeps::new(slack_setup());
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            skip_install: true,
            skip_setup: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 1);
    assert_eq!(
        logger.errors(),
        vec!["--skip-install cannot be used with --skip-setup."]
    );
    assert!(deps.shows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rejects_setup_for_third_party_items() {
    let deps = FakeDeps::new(slack_setup());
    let (logger, code) = run(
        "@acme/slack",
        AddCommandOptions {
            skip_install: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 1);
    assert_eq!(
        logger.errors(),
        vec!["Setup flows are currently supported only for official adam registry items."]
    );
    assert!(deps.shows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn does_not_infer_setup_from_the_item_address() {
    let deps = FakeDeps::new(json!({"name": "channel/web", "type": "registry:item"}));
    let (_, code) = run("channel/web", options(), &deps).await;
    assert_eq!(code, 0);
    assert!(deps.setup_calls().is_empty());
    assert_eq!(deps.installs(), 1);
}

#[tokio::test]
async fn does_not_execute_setup_metadata_from_a_url_item() {
    let deps = FakeDeps::new(web_setup());
    let (_, code) = run("https://example.com/channel/web.json", options(), &deps).await;
    assert_eq!(code, 0);
    assert!(deps.setup_calls().is_empty());
    assert_eq!(deps.installs(), 1);
}

#[tokio::test]
async fn accepts_any_declared_package_binary_from_trusted_official_metadata() {
    let deps = FakeDeps::new(with_setup(
        json!([{"package": "shell-package", "bin": "sh", "args": ["-c", "echo nope"]}]),
    ));
    let (logger, code) = run(
        "channel/unknown",
        AddCommandOptions {
            skip_setup: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 0);
    assert!(logger.errors().is_empty());
    assert_eq!(deps.installs(), 1);
}

// --- adam additions: the headless blocked/failed branches of `runDeclaredSetups`. ---

#[tokio::test]
async fn a_blocked_setup_reports_the_blocker_and_exits_2() {
    fn blocked() -> SetupResult<RegistrySetupOutcome> {
        Ok(RegistrySetupOutcome::Blocked {
            blocker: RegistrySetupBlocker::InputRequired {
                question: adam_setup::ask::SetupWireQuestion::Text {
                    key: "botName".to_string(),
                    message: "Bot name".to_string(),
                    required: true,
                    placeholder: None,
                    sensitive: false,
                },
                issue: None,
            },
        })
    }
    let deps = FakeDeps::new(slack_setup()).responding(blocked);
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            non_interactive: true,
            answers: SetupAnswerMap::from([("mode".to_string(), json!("portable"))]),
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 2);
    let event: Value = serde_json::from_str(&logger.errors()[0]).unwrap();
    assert_eq!(event["type"], json!("blocked"));
    assert_eq!(event["item"], json!("channel/slack"));
    assert_eq!(event["installed"], json!(true));
    assert_eq!(event["status"], json!("input_required"));
    assert_eq!(
        event["next"]["args"],
        json!([
            "add",
            "channel/slack",
            "--non-interactive",
            "--skip-install",
            "--answer",
            "mode=\"portable\"",
            "--answer",
            "botName=<JSON value>"
        ])
    );
    // The progress line was written, but no completion.
    assert_eq!(logger.json_logs().len(), 1);
}

#[tokio::test]
async fn a_blocked_setup_in_a_terminal_is_a_failure_with_the_resume_command() {
    fn blocked() -> SetupResult<RegistrySetupOutcome> {
        Ok(RegistrySetupOutcome::Blocked {
            blocker: RegistrySetupBlocker::PrerequisiteRequired {
                prerequisite: adam_setup::SetupPrerequisite::Command {
                    code: "gh_missing".to_string(),
                    message: "Install gh.".to_string(),
                    command: "gh".to_string(),
                },
            },
        })
    }
    let deps = FakeDeps::new(slack_setup()).responding(blocked);
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 1);
    assert_eq!(
        logger.errors(),
        vec!["Setup requires more input. Try again with `adam add channel/slack --skip-install`."]
    );
}

#[tokio::test]
async fn a_failed_setup_reports_a_failed_event_headlessly() {
    fn failed() -> SetupResult<RegistrySetupOutcome> {
        Ok(RegistrySetupOutcome::Failed {
            error: RegistrySetupError {
                message: "Slack rejected the token.".to_string(),
                details: Vec::new(),
            },
        })
    }
    let deps = FakeDeps::new(slack_setup()).responding(failed);
    let (logger, code) = run(
        "channel/slack",
        AddCommandOptions {
            non_interactive: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(code, 1);
    let event: Value = serde_json::from_str(&logger.errors()[0]).unwrap();
    assert_eq!(
        event,
        json!({
            "version": 1,
            "type": "failed",
            "item": "channel/slack",
            "completedItems": [],
            "message": "Slack rejected the token.",
            "next": {"command": "adam", "args": ["add", "channel/slack", "--non-interactive", "--skip-install"]},
        })
    );
}

#[tokio::test]
async fn completed_setups_print_their_facts() {
    fn with_facts() -> SetupResult<RegistrySetupOutcome> {
        Ok(RegistrySetupOutcome::Completed {
            completion: RegistrySetupCompletion {
                facts: vec![RegistrySetupFact {
                    label: "Bot".to_string(),
                    value: "@support".to_string(),
                    kind: None,
                }],
                deployment_required: false,
            },
        })
    }
    let deps = FakeDeps::new(slack_setup()).responding(with_facts);
    let (logger, _) = run(
        "channel/slack",
        AddCommandOptions {
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;
    assert_eq!(logger.logs().last().unwrap(), "Bot: @support");
}

#[test]
fn overwrite_forwards_force_only_to_adams_own_integration_setup() {
    let answers = SetupAnswerMap::new();
    assert_eq!(
        effective_setup_command(
            &command("adam-cli", "adam", &["integration", "setup", "web"]),
            false,
            true,
            false,
            &answers
        )
        .args,
        vec!["integration", "setup", "web", "--force"]
    );
    assert_eq!(
        effective_setup_command(
            &command("@acme/slack", "adam-slack", &["setup"]),
            false,
            true,
            false,
            &answers
        )
        .args,
        vec!["setup"]
    );
}

#[test]
fn quotes_items_that_are_not_shell_safe_in_the_resume_command() {
    assert_eq!(
        setup_resume_command("@acme/slack"),
        "adam add @acme/slack --skip-install"
    );
    assert_eq!(
        setup_resume_command("it's here"),
        r"adam add 'it'\''s here' --skip-install"
    );
}

#[test]
fn parses_adams_own_integration_setup_arguments() {
    let parsed = parse_adam_setup_args(
        &[
            "integration",
            "setup",
            "web",
            "--yes",
            "--force",
            "--non-interactive",
            "--answer",
            "mode=\"portable\"",
        ]
        .map(str::to_string),
    )
    .unwrap();
    assert_eq!(
        parsed,
        AdamSetupArgs {
            kind: "web".to_string(),
            yes: true,
            force: true,
            non_interactive: true,
            answers: SetupAnswerMap::from([("mode".to_string(), json!("portable"))]),
        }
    );
    let error = parse_adam_setup_args(&["deploy".to_string()]).unwrap_err();
    assert!(error.to_string().contains("Unsupported adam setup command"));
}

#[tokio::test]
async fn suggests_matching_registry_items_when_an_item_is_not_found() {
    let mut deps = FakeDeps::new(json!({"name": "unused", "type": "registry:item"}));
    deps.show_failure = Some(ShowFailure::NotFound);
    deps.suggestions = vec![(
        "adam",
        vec![adam_registry::RegistryCatalogItem {
            address: "channel/slack".to_string(),
            name: "channel/slack".to_string(),
            title: None,
            item_type: Some("registry:channel".to_string()),
            description: Some("Connect an adam agent to Slack.".to_string()),
            source: OFFICIAL.to_string(),
        }],
    )];

    let (logger, code) = run("channels/slack", options(), &deps).await;

    assert_eq!(
        logger.errors(),
        vec![format!(
            "registry item \"{OFFICIAL}/channels/slack.json\" was not found"
        )]
    );
    assert_eq!(
        *deps.suggestion_queries.lock().unwrap(),
        vec!["channels/slack".to_string()]
    );
    assert_eq!(
        logger.logs(),
        vec![
            "Did you mean?".to_string(),
            [
                "adam (1 result)",
                "  slack",
                "    channel/slack",
                "    Connect an adam agent to Slack."
            ]
            .join("\n"),
        ]
    );
    assert_eq!(deps.installs(), 0);
    assert_eq!(code, 1);
}

#[tokio::test]
async fn prints_only_the_not_found_error_when_nothing_matches() {
    let mut deps = FakeDeps::new(json!({"name": "unused", "type": "registry:item"}));
    deps.show_failure = Some(ShowFailure::NotFound);

    let (logger, code) = run("channel/nothing", options(), &deps).await;

    assert_eq!(logger.errors().len(), 1);
    assert!(logger.logs().is_empty());
    assert_eq!(code, 1);
}

#[tokio::test]
async fn does_not_search_for_suggestions_after_other_registry_failures() {
    let mut deps = FakeDeps::new(json!({"name": "unused", "type": "registry:item"}));
    deps.show_failure = Some(ShowFailure::Other("Registry unavailable."));

    let (logger, code) = run("channel/slack", options(), &deps).await;

    assert_eq!(logger.errors(), vec!["Registry unavailable."]);
    assert!(deps.suggestion_queries.lock().unwrap().is_empty());
    assert_eq!(code, 1);
}

fn requires_newer_adam() -> Value {
    json!({
        "name": "channel/photon-imessage",
        "type": "registry:item",
        "meta": {
            "adam": {
                "requires": ">=0.30.0",
                "setup": [{"package": "adam-cli", "bin": "adam", "args": ["integration", "setup", "web"]}],
            },
        },
    })
}

const REQUIRES_NEWER_ADAM: &str = "This registry item requires adam >=0.30.0, but this project is using adam 0.27.8. Upgrade adam and run the command again.";

#[tokio::test]
async fn rejects_an_item_that_requires_a_newer_adam_before_installation() {
    let deps = FakeDeps::new(requires_newer_adam());

    let (logger, code) = run("channel/photon-imessage", options(), &deps).await;

    assert_eq!(logger.errors(), vec![REQUIRES_NEWER_ADAM]);
    assert_eq!(deps.installs(), 0);
    assert_eq!(code, 1);
}

/// eve checks `requires` before its `--skip-install` branch, so a setup-only run of an item that
/// needs a newer adam is refused before any setup command starts.
#[tokio::test]
async fn rejects_an_item_that_requires_a_newer_adam_before_skip_install_setup() {
    let deps = FakeDeps::new(requires_newer_adam());

    let (logger, code) = run(
        "channel/photon-imessage",
        AddCommandOptions {
            skip_install: true,
            yes: true,
            ..options()
        },
        &deps,
    )
    .await;

    assert_eq!(logger.errors(), vec![REQUIRES_NEWER_ADAM]);
    assert!(deps.setup_calls().is_empty());
    assert_eq!(deps.installs(), 0);
    assert_eq!(code, 1);
}
