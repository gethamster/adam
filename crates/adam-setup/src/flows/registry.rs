//! Searches the registry catalog and installs one selected item, running its
//! declared setups (eve `setup/flows/registry.ts`).
//!
//! eve's `installRegistryItem` (`#cli/commands/registry.js`, the CLI layer,
//! not this crate) both installs an item's files *and* drives whatever setup
//! wizard it declares, handing this flow a finished `{output, setup}`. adam
//! splits that in two: `adam_registry::add_item` only ever installs files and
//! *surfaces* `declared_setups` (its own doc comment says so explicitly —
//! running them is left to "a future `adam-cli`"). This flow is that caller:
//! for each declared setup it spawns the item's own setup program and drives
//! it through [`crate::registry_setup::client`], then folds every declared
//! setup's completion into one with
//! [`crate::registry_setup::merge_registry_setup_completions`] before handing
//! the session its facts, matching what eve's single `setup` field already
//! carried.
//!
//! Ported from `setup/flows/registry.test.ts`: "finds providers by capability or title and
//! installs the filtered selection", "installs into a workspace agent while keeping project
//! effects at the workspace root", "searches one catalog and installs the chosen item without a
//! review", "reports an installation failure without another decision prompt", and "cancels
//! before installing anything". "installs an explicit address without another confirmation" is
//! already covered by `installs_the_initial_address_directly_without_browsing`.

use std::path::Path;
use std::sync::Arc;

use futures::future::BoxFuture;

use adam_registry::metadata::RegistrySetupCommand;
use adam_registry::{AddOptions, Io, RegistryCatalogItem, RegistryConfig, RegistryError, add_item};

use crate::SetupError;
use crate::SetupResult;
use crate::prompter::{PromptOption, Prompter, SelectCommon, SelectNotice, SingleSelectOptions};
use crate::registry_setup::{
    RegistrySetupOutcome, merge_registry_setup_completions, run_registry_setup_child,
    spawn_registry_setup_child,
};
use crate::step::Signal;

use super::registry_session::{RegistrySession, RegistrySessionDeps, RegistrySessionResult};

/// Runs one registry item's declared setup to completion (eve's implicit
/// per-item setup step inside `installRegistryItem`). Default production
/// behavior is [`run_declared_setup_via_cargo`]: adam's own setups run through
/// the installed `adam` binary, any other package through `cargo run -p
/// <package> --bin <bin> -- <args>`.
pub type RunDeclaredSetup = Arc<
    dyn for<'a> Fn(
            &'a RegistrySetupCommand,
            &'a Path,
            &'a dyn Prompter,
            Signal,
        ) -> BoxFuture<'a, SetupResult<RegistrySetupOutcome>>
        + Send
        + Sync,
>;

/// The package official registry items declare for adam's own setups (eve:
/// `{ package: "eve", bin: "eve" }`).
pub const ADAM_SETUP_PACKAGE: &str = "adam";

/// Whether a declared setup runs adam's own CLI. `adam-cli` (the crate name)
/// is still accepted for registries written before the package became `adam`.
pub fn is_adam_setup_command(command: &RegistrySetupCommand) -> bool {
    matches!(command.package.as_str(), ADAM_SETUP_PACKAGE | "adam-cli") && command.bin == "adam"
}

/// The program and arguments one declared setup spawns.
///
/// eve resolves a setup's `bin` from the package installed in the project's
/// `node_modules`. adam's CLI is not a dependency of a generated project (its
/// library crates are; the `adam-cli` package is not), so `cargo run -p
/// adam-cli` cannot find it there. adam's own setups therefore run through the
/// installed `adam` binary: this process's executable when it is `adam`, else
/// `adam` on `PATH`. Any other package's setup binary is a workspace package,
/// run with `cargo run -p <package> --bin <bin>`.
pub fn declared_setup_invocation(
    command: &RegistrySetupCommand,
    current_exe: Option<&Path>,
) -> (String, Vec<String>) {
    if is_adam_setup_command(command) {
        let program = current_exe
            .filter(|path| {
                path.file_stem().and_then(|stem| stem.to_str()) == Some(command.bin.as_str())
            })
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| command.bin.clone());
        return (program, command.args.clone());
    }
    let mut args = vec![
        "run".to_string(),
        "--quiet".to_string(),
        "-p".to_string(),
        command.package.clone(),
        "--bin".to_string(),
        command.bin.clone(),
        "--".to_string(),
    ];
    args.extend(command.args.iter().cloned());
    ("cargo".to_string(), args)
}

/// The real declared-setup runner (eve `runRegistrySetupCommand`): spawns
/// [`declared_setup_invocation`] in `app_root` as the setup child for registry
/// `item` and drives it until it exits.
pub fn run_declared_setup_via_cargo<'a>(
    command: &'a RegistrySetupCommand,
    item: &'a str,
    app_root: &'a Path,
    prompter: &'a dyn Prompter,
    signal: Signal,
) -> BoxFuture<'a, SetupResult<RegistrySetupOutcome>> {
    Box::pin(async move {
        let current_exe = std::env::current_exe().ok();
        let (program, args) = declared_setup_invocation(command, current_exe.as_deref());
        let mut transport = spawn_registry_setup_child(&program, &args, app_root, item)?;
        run_registry_setup_child(&mut transport, prompter, &signal).await
    })
}

/// Dependencies for [`run_registry_flow`] (eve `RegistryFlowDeps`).
pub struct RegistryFlowDeps {
    pub io: Arc<dyn Io>,
    pub config: RegistryConfig,
    pub host_adam_version: String,
    pub session: RegistrySessionDeps,
    pub run_declared_setup: RunDeclaredSetup,
}

/// Inputs to [`run_registry_flow`] (eve `runRegistryFlow`'s input object).
pub struct RegistryFlowInput<'a> {
    /// Project root for registry configuration and deployment.
    pub app_root: &'a Path,
    /// Selected agent crate where registry payloads and setup are applied.
    pub install_root: Option<&'a Path>,
    pub prompter: &'a dyn Prompter,
    pub signal: Signal,
    /// Registry item supplied by `adam add <item>`, installed directly.
    pub initial_address: Option<String>,
}

/// Outcome of [`run_registry_flow`] (eve's `{kind: "done" | "cancelled"}` union).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryFlowOutcome {
    Done(RegistrySessionResult),
    Cancelled,
}

/// A failure with settled partial results attached (eve `RegistryFlowFailedError`).
#[derive(Debug)]
pub struct RegistryFlowFailure {
    pub error: SetupError,
    pub completed: RegistrySessionResult,
}

impl std::fmt::Display for RegistryFlowFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for RegistryFlowFailure {}

/// Either an ordinary [`SetupError`] or one with settled results attached
/// (eve: `runRegistryFlow` throws `RegistryFlowFailedError` only once some
/// item outcome has already settled; otherwise the raw error propagates).
#[derive(Debug)]
pub enum RegistryFlowError {
    Setup(SetupError),
    Failed(RegistryFlowFailure),
}

impl From<SetupError> for RegistryFlowError {
    fn from(error: SetupError) -> Self {
        Self::Setup(error)
    }
}

impl From<RegistryError> for SetupError {
    fn from(error: RegistryError) -> Self {
        SetupError::message(error.to_string())
    }
}

impl std::fmt::Display for RegistryFlowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Setup(error) => write!(f, "{error}"),
            Self::Failed(failure) => write!(f, "{failure}"),
        }
    }
}

impl std::error::Error for RegistryFlowError {}

fn wire_question_key(question: &crate::ask::SetupWireQuestion) -> &str {
    use crate::ask::SetupWireQuestion as Q;
    match question {
        Q::Confirm { key, .. }
        | Q::Text { key, .. }
        | Q::Environment { key, .. }
        | Q::Select { key, .. }
        | Q::MultiSelect { key, .. }
        | Q::EditableSelect { key, .. } => key,
    }
}

fn has_settled_outcomes(result: &RegistrySessionResult) -> bool {
    !result.items.is_empty() || !result.failures.is_empty() || result.outcomes.is_some()
}

/// Searches the catalog (or installs `initial_address` directly), installs
/// the selected item, runs its declared setups, and offers to deploy (eve
/// `runRegistryFlow`).
pub async fn run_registry_flow(
    input: RegistryFlowInput<'_>,
    deps: &RegistryFlowDeps,
) -> Result<RegistryFlowOutcome, RegistryFlowError> {
    let mut session = RegistrySession::new(deps.session.clone());
    let result = run_registry_flow_inner(&input, deps, &mut session).await;
    match result {
        Ok(()) => {
            let result = session
                .continue_after_install(input.app_root, input.prompter, input.signal.clone())
                .await?;
            Ok(RegistryFlowOutcome::Done(result))
        }
        Err(SetupError::Cancelled) => {
            let mut settled = session.result(None);
            if has_settled_outcomes(&settled) {
                settled.cancelled = true;
                Ok(RegistryFlowOutcome::Done(settled))
            } else {
                Ok(RegistryFlowOutcome::Cancelled)
            }
        }
        Err(error) => {
            let settled = session.result(None);
            if has_settled_outcomes(&settled) {
                Err(RegistryFlowError::Failed(RegistryFlowFailure {
                    error,
                    completed: settled,
                }))
            } else {
                Err(RegistryFlowError::Setup(error))
            }
        }
    }
}

struct SelectedItem {
    address: String,
    title: String,
}

async fn resolve_items(
    input: &RegistryFlowInput<'_>,
    deps: &RegistryFlowDeps,
) -> SetupResult<Vec<SelectedItem>> {
    if let Some(address) = input.initial_address.as_deref().map(str::trim)
        && !address.is_empty()
    {
        return Ok(vec![SelectedItem {
            address: address.to_string(),
            title: address.to_string(),
        }]);
    }

    let catalog = adam_registry::search(deps.io.as_ref(), &deps.config, None, None, None)
        .await
        .map_err(SetupError::from)?;
    let options: Vec<PromptOption> = catalog
        .items
        .iter()
        .map(|item: &RegistryCatalogItem| {
            let mut option = PromptOption::new(item.address.clone(), item.name.clone())
                .hint(item.address.clone());
            option.keywords = vec![
                item.title.clone().unwrap_or_default(),
                item.description.clone().unwrap_or_default(),
            ];
            option
        })
        .collect();
    let notices: Vec<SelectNotice> = catalog
        .errors
        .iter()
        .map(|error| SelectNotice {
            tone: crate::prompter::NoticeTone::Warning,
            text: format!("{}: {}", error.registry, error.message),
        })
        .collect();
    let address = input
        .prompter
        .select(SingleSelectOptions {
            common: SelectCommon {
                message: "Add to your agent".to_string(),
                options,
                search: true,
                notices,
                ..SelectCommon::default()
            },
            ..SingleSelectOptions::default()
        })
        .await?;
    let item = catalog
        .items
        .into_iter()
        .find(|item| item.address == address)
        .ok_or_else(|| {
            SetupError::message(
                "That registry item is no longer available. Run `adam add` to try again.",
            )
        })?;
    Ok(vec![SelectedItem {
        address: item.address,
        title: item.name,
    }])
}

async fn run_registry_flow_inner(
    input: &RegistryFlowInput<'_>,
    deps: &RegistryFlowDeps,
    session: &mut RegistrySession,
) -> SetupResult<()> {
    let items = resolve_items(input, deps).await?;
    let install_root = input.install_root.unwrap_or(input.app_root);
    let agent_cargo_toml_path = install_root.join("Cargo.toml");
    let total = items.len();

    for (index, item) in items.into_iter().enumerate() {
        input.signal.throw_if_aborted()?;
        let _ = index;
        let _ = total;
        match install_one_item(input, deps, install_root, &agent_cargo_toml_path, &item).await {
            Ok((output, completion)) => session.add(item.title, output, Some(completion)),
            Err(SetupError::Cancelled) => {
                input.signal.throw_if_aborted()?;
                session.add_cancellation(item.title);
            }
            Err(error) => {
                let message = error.to_string();
                let message = if message.trim().is_empty() {
                    "Installation failed.".to_string()
                } else {
                    message
                };
                session.add_failure(item.title, message);
            }
        }
    }
    Ok(())
}

async fn install_one_item(
    input: &RegistryFlowInput<'_>,
    deps: &RegistryFlowDeps,
    install_root: &Path,
    agent_cargo_toml_path: &Path,
    item: &SelectedItem,
) -> SetupResult<(Vec<String>, crate::registry_setup::RegistrySetupCompletion)> {
    let outcome = add_item(
        deps.io.as_ref(),
        &deps.config,
        install_root,
        agent_cargo_toml_path,
        &item.address,
        AddOptions {
            overwrite: false,
            host_adam_version: deps.host_adam_version.clone(),
        },
    )
    .await
    .map_err(SetupError::from)?;

    let mut output: Vec<String> = outcome
        .installed_files
        .iter()
        .map(|path| format!("installed {}", path.display()))
        .collect();
    output.extend(
        outcome
            .added_dependencies
            .iter()
            .map(|dependency| format!("added dependency {dependency}")),
    );

    let mut completions = Vec::new();
    for command in &outcome.declared_setups {
        let setup_outcome =
            (deps.run_declared_setup)(command, install_root, input.prompter, input.signal.clone())
                .await?;
        match setup_outcome {
            RegistrySetupOutcome::Completed { completion } => completions.push(completion),
            RegistrySetupOutcome::Cancelled => return Err(SetupError::Cancelled),
            RegistrySetupOutcome::Failed { error } => {
                return Err(SetupError::message(error.message));
            }
            RegistrySetupOutcome::Blocked { blocker } => {
                return Err(SetupError::message(match blocker {
                    crate::registry_setup::RegistrySetupBlocker::PrerequisiteRequired {
                        prerequisite,
                    } => prerequisite.message().to_string(),
                    crate::registry_setup::RegistrySetupBlocker::InputRequired {
                        question, ..
                    } => {
                        format!(
                            "{} needs an answer for \"{}\".",
                            item.title,
                            wire_question_key(&question)
                        )
                    }
                }));
            }
        }
    }
    Ok((output, merge_registry_setup_completions(&completions)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::select_state::filter_options;
    use crate::prompter::{
        AcknowledgeOptions, EditableSelectOptions, EditableSelectResult, MultiSelectOptions,
        NoteTone, PasswordOptions, PrompterLog, TextOptions,
    };
    use crate::registry_setup::RegistrySetupError;
    use adam_registry::io::FakeIo;
    use async_trait::async_trait;
    use std::sync::Mutex;

    fn setup_command(package: &str, bin: &str) -> RegistrySetupCommand {
        RegistrySetupCommand {
            package: package.to_string(),
            bin: bin.to_string(),
            args: vec![
                "integration".to_string(),
                "setup".to_string(),
                "slack".to_string(),
            ],
        }
    }

    #[test]
    fn adam_setups_run_through_the_installed_adam_binary() {
        let command = setup_command(ADAM_SETUP_PACKAGE, "adam");
        let (program, args) =
            declared_setup_invocation(&command, Some(Path::new("/usr/local/bin/adam")));
        assert_eq!(program, "/usr/local/bin/adam");
        assert_eq!(args, ["integration", "setup", "slack"]);
    }

    #[test]
    fn adam_setups_fall_back_to_adam_on_path_from_another_executable() {
        for package in [ADAM_SETUP_PACKAGE, "adam-cli"] {
            let command = setup_command(package, "adam");
            let (program, args) =
                declared_setup_invocation(&command, Some(Path::new("/tmp/deps/adam_setup-1234")));
            assert_eq!(program, "adam");
            assert_eq!(args, ["integration", "setup", "slack"]);
        }
    }

    #[test]
    fn third_party_setups_run_through_cargo() {
        let command = setup_command("acme-setup", "acme");
        let (program, args) = declared_setup_invocation(&command, None);
        assert_eq!(program, "cargo");
        assert_eq!(
            args,
            [
                "run",
                "--quiet",
                "-p",
                "acme-setup",
                "--bin",
                "acme",
                "--",
                "integration",
                "setup",
                "slack"
            ]
        );
    }

    struct StubLog;
    impl PrompterLog for StubLog {
        fn message(&self, _text: &str) {}
        fn info(&self, _text: &str) {}
        fn success(&self, _text: &str) {}
        fn warning(&self, _text: &str) {}
        fn error(&self, _text: &str) {}
        fn command_output(&self, _text: &str) {}
    }

    struct StubPrompter {
        log: StubLog,
        selections: Mutex<Vec<String>>,
    }

    impl StubPrompter {
        fn new(selections: Vec<&str>) -> Self {
            Self {
                log: StubLog,
                selections: Mutex::new(selections.into_iter().map(str::to_string).collect()),
            }
        }
    }

    #[async_trait]
    impl Prompter for StubPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn select(&self, _opts: SingleSelectOptions) -> SetupResult<String> {
            let mut selections = self.selections.lock().unwrap();
            if selections.is_empty() {
                panic!("no more scripted selections");
            }
            Ok(selections.remove(0))
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            unreachable!()
        }
        async fn select_editable(
            &self,
            _opts: EditableSelectOptions,
        ) -> SetupResult<Option<EditableSelectResult>> {
            Ok(None)
        }
        async fn acknowledge(&self, _opts: AcknowledgeOptions) -> SetupResult<()> {
            Ok(())
        }
        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    fn seed_official_catalog(io: &FakeIo) {
        io.seed_json(
            "adam://registry/registry.json",
            serde_json::json!({
                "items": [
                    {"name": "linear", "title": "Linear", "description": "Connect Linear."}
                ]
            }),
        );
        io.seed_json(
            "adam://registry/linear.json",
            serde_json::json!({
                "name": "linear",
                "type": "registry:item",
                "files": [
                    {"content": "// linear connection", "target": "agent/src/connections/linear.rs"}
                ]
            }),
        );
    }

    fn no_op_declared_setup() -> RunDeclaredSetup {
        Arc::new(|_command, _root, _prompter, _signal| {
            Box::pin(async {
                Ok(RegistrySetupOutcome::Completed {
                    completion: Default::default(),
                })
            })
        })
    }

    fn never_deploy_session_deps() -> RegistrySessionDeps {
        RegistrySessionDeps::new(Arc::new(|_input| {
            Box::pin(async { Ok(crate::flows::registry_session::DeployFlowOutcome::NotDeployed) })
        }))
    }

    #[tokio::test]
    async fn installs_the_initial_address_directly_without_browsing() {
        let io = FakeIo::new();
        seed_official_catalog(&io);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = StubPrompter::new(vec![]);
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: Some("linear".to_string()),
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].title, "linear");
        assert!(result.failures.is_empty());
    }

    #[tokio::test]
    async fn browses_and_installs_the_selected_catalog_item() {
        let io = FakeIo::new();
        seed_official_catalog(&io);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = StubPrompter::new(vec!["linear"]);
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: None,
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert_eq!(result.items.len(), 1);
    }

    #[tokio::test]
    async fn a_missing_registry_item_is_reported_as_an_item_failure_not_a_hard_error() {
        let io = FakeIo::new();
        seed_official_catalog(&io);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = StubPrompter::new(vec![]);
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: Some("does-not-exist".to_string()),
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert!(result.items.is_empty());
        assert_eq!(result.failures.len(), 1);
    }

    #[test]
    fn extracts_the_key_from_every_wire_question_variant() {
        use crate::ask::SetupWireQuestion as Q;
        assert_eq!(
            wire_question_key(&Q::Confirm {
                key: "k".to_string(),
                message: String::new(),
                required: true,
                recommended: None,
            }),
            "k"
        );
    }

    // ---- eve `setup/flows/registry.test.ts` --------------------------------------------------

    fn seed_catalog_with_a_declared_setup(io: &FakeIo) {
        io.seed_json(
            "adam://registry/registry.json",
            serde_json::json!({
                "items": [
                    {"name": "connection/linear", "title": "Linear", "description": "Connect Linear."}
                ]
            }),
        );
        io.seed_json(
            "adam://registry/connection/linear.json",
            serde_json::json!({
                "name": "connection/linear",
                "type": "registry:item",
                "files": [
                    {"content": "// linear connection", "target": "agent/src/connections/linear.rs"}
                ],
                "meta": {"adam": {"setup": [
                    {"package": "adam", "bin": "adam", "args": ["integration", "setup", "linear"]}
                ]}}
            }),
        );
    }

    /// Asserts the picker was rendered once, filters exactly as eve's `filterOptions` case
    /// expects, then answers with the first iMessage match.
    struct FilteringPrompter {
        log: StubLog,
    }

    #[async_trait]
    impl Prompter for FilteringPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
            let imessage: Vec<String> = filter_options(&opts.common.options, " iMESSAGE ", None)
                .iter()
                .map(|option| option.value.clone())
                .collect();
            assert_eq!(imessage, ["channel/blooio", "channel/linq"]);
            let teams: Vec<String> = filter_options(&opts.common.options, "microsoft", None)
                .iter()
                .map(|option| option.label.clone())
                .collect();
            assert_eq!(teams, ["channel/teams"]);
            assert!(filter_options(&opts.common.options, "unrelated", None).is_empty());
            Ok(imessage[0].clone())
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            unreachable!()
        }
        async fn select_editable(
            &self,
            _opts: EditableSelectOptions,
        ) -> SetupResult<Option<EditableSelectResult>> {
            Ok(None)
        }
        async fn acknowledge(&self, _opts: AcknowledgeOptions) -> SetupResult<()> {
            Ok(())
        }
        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    #[tokio::test]
    async fn finds_providers_by_capability_or_title_and_installs_the_filtered_selection() {
        let io = FakeIo::new();
        io.seed_json(
            "adam://registry/registry.json",
            serde_json::json!({
                "items": [
                    {
                        "name": "channel/blooio",
                        "title": "Blooio",
                        "description": "Send and receive iMessage, RCS, and SMS through Blooio."
                    },
                    {
                        "name": "channel/linq",
                        "title": "Linq",
                        "description": "Connect an adam agent to iMessage and SMS through Linq."
                    },
                    {"name": "channel/teams", "title": "Microsoft Teams"}
                ]
            }),
        );
        io.seed_json(
            "adam://registry/channel/blooio.json",
            serde_json::json!({
                "name": "channel/blooio",
                "type": "registry:item",
                "files": [{"content": "// blooio channel", "target": "agent/src/channels/blooio.rs"}]
            }),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = FilteringPrompter { log: StubLog };
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: None,
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].title, "channel/blooio");
    }

    #[tokio::test]
    async fn installs_into_a_workspace_agent_while_keeping_project_effects_at_the_workspace_root() {
        let io = Arc::new(FakeIo::new());
        seed_official_catalog(&io);
        let workspace_root = Path::new("/workspace");
        let member_dir = workspace_root.join("agents/support");

        let detect_called = Arc::new(Mutex::new(false));
        let seen = Arc::clone(&detect_called);
        let session = RegistrySessionDeps {
            detect_deployment: Arc::new(move |_path, _options| {
                *seen.lock().unwrap() = true;
                Box::pin(async { Ok(crate::deploy::DeploymentInfo::default()) })
            }),
            run_deploy_flow: Arc::new(|_input| {
                Box::pin(async {
                    Ok(crate::flows::registry_session::DeployFlowOutcome::NotDeployed)
                })
            }),
        };
        let deps = RegistryFlowDeps {
            io: Arc::clone(&io) as Arc<dyn Io>,
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session,
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = StubPrompter::new(vec![]);
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: workspace_root,
                install_root: Some(&member_dir),
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: Some("linear".to_string()),
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert_eq!(result.items.len(), 1);
        let files = io.files();
        assert!(files.contains_key(&member_dir.join("agent/src/connections/linear.rs")));
        assert!(
            !files.contains_key(&workspace_root.join("agent/src/connections/linear.rs")),
            "installed files must land under install_root, not app_root"
        );
        assert!(!*detect_called.lock().unwrap());
    }

    /// Asserts exactly one searchable select happens (eve: `search: true`, no follow-up review).
    struct SingleSearchPrompter {
        log: StubLog,
        calls: Mutex<u32>,
        answer: String,
    }

    #[async_trait]
    impl Prompter for SingleSearchPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn select(&self, opts: SingleSelectOptions) -> SetupResult<String> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            assert_eq!(
                *calls, 1,
                "expected exactly one select call, no review prompt"
            );
            assert!(opts.common.search, "expected a searchable picker");
            assert_eq!(opts.common.message, "Add to your agent");
            Ok(self.answer.clone())
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            unreachable!()
        }
        async fn select_editable(
            &self,
            _opts: EditableSelectOptions,
        ) -> SetupResult<Option<EditableSelectResult>> {
            Ok(None)
        }
        async fn acknowledge(&self, _opts: AcknowledgeOptions) -> SetupResult<()> {
            Ok(())
        }
        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    #[tokio::test]
    async fn searches_one_catalog_and_installs_the_chosen_item_without_a_review() {
        let io = FakeIo::new();
        seed_official_catalog(&io);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = SingleSearchPrompter {
            log: StubLog,
            calls: Mutex::new(0),
            answer: "linear".to_string(),
        };
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: None,
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert_eq!(result.items.len(), 1);
        assert_eq!(*prompter.calls.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn reports_an_installation_failure_without_another_decision_prompt() {
        let io = FakeIo::new();
        seed_catalog_with_a_declared_setup(&io);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: Arc::new(|_command, _root, _prompter, _signal| {
                Box::pin(async {
                    Ok(RegistrySetupOutcome::Failed {
                        error: RegistrySetupError {
                            message: "Dependency installation failed.".to_string(),
                            details: vec![],
                        },
                    })
                })
            }),
        };
        let prompter = StubPrompter::new(vec![]);
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: Some("connection/linear".to_string()),
            },
            &deps,
        )
        .await
        .expect("flow result");
        let RegistryFlowOutcome::Done(result) = outcome else {
            panic!("expected a done outcome");
        };
        assert!(result.items.is_empty());
        assert_eq!(result.failures.len(), 1);
        assert_eq!(result.failures[0].title, "connection/linear");
        assert_eq!(
            result.failures[0].message,
            "Dependency installation failed."
        );
    }

    struct CancellingPrompter {
        log: StubLog,
    }

    #[async_trait]
    impl Prompter for CancellingPrompter {
        async fn text(&self, _opts: TextOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn password(&self, _opts: PasswordOptions) -> SetupResult<String> {
            unreachable!()
        }
        async fn select(&self, _opts: SingleSelectOptions) -> SetupResult<String> {
            Err(SetupError::Cancelled)
        }
        async fn select_many(&self, _opts: MultiSelectOptions) -> SetupResult<Vec<String>> {
            unreachable!()
        }
        async fn select_editable(
            &self,
            _opts: EditableSelectOptions,
        ) -> SetupResult<Option<EditableSelectResult>> {
            Ok(None)
        }
        async fn acknowledge(&self, _opts: AcknowledgeOptions) -> SetupResult<()> {
            Ok(())
        }
        fn note(&self, _message: &str, _title: Option<&str>, _tone: NoteTone) {}
        fn intro(&self, _title: &str, _subtitle: Option<&str>) {}
        fn outro(&self, _message: &str) {}
        fn log(&self) -> &dyn PrompterLog {
            &self.log
        }
    }

    #[tokio::test]
    async fn cancels_before_installing_anything() {
        let io = FakeIo::new();
        seed_official_catalog(&io);
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("Cargo.toml"), "[package]\nname=\"agent\"\n").expect("seed");
        let deps = RegistryFlowDeps {
            io: Arc::new(io),
            config: RegistryConfig::default(),
            host_adam_version: "0.1.0".to_string(),
            session: never_deploy_session_deps(),
            run_declared_setup: no_op_declared_setup(),
        };
        let prompter = CancellingPrompter { log: StubLog };
        let outcome = run_registry_flow(
            RegistryFlowInput {
                app_root: dir.path(),
                install_root: None,
                prompter: &prompter,
                signal: Signal::none(),
                initial_address: None,
            },
            &deps,
        )
        .await
        .expect("flow result");
        assert_eq!(outcome, RegistryFlowOutcome::Cancelled);
    }
}
