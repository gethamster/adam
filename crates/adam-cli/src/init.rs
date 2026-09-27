//! `adam init` (`cli/commands/init.ts`, `setup/scaffold/create/project.ts`).
//!
//! The full eve onboarding wizard (provider login, channel setup, telemetry consent) lands with
//! the setup tier, but the rest of eve's `runInitCommand` pipeline is ported here:
//!
//! - `confirm_init_in_non_empty_directory` is eve's `confirmInitInNonEmptyDirectory`
//!   (`cli/commands/init-confirm.ts`) — when `adam init` (no explicit target name) would scaffold
//!   into a non-empty current directory, it asks whether to use the directory anyway or create a
//!   named subdirectory instead, exactly like eve's `select`+`text` prompt pair. Non-interactive
//!   runs (`--yes`, or no tty) refuse with eve's own message instead of guessing.
//! - the fresh-scaffold path calls [`adam_setup::scaffold::scaffold_base_project`] (eve's
//!   `scaffoldBaseProject`) instead of writing files by hand, so scaffolded output stays in one
//!   place with `adam-setup`'s own wizard-driven scaffold.
//! - dependency install runs `cargo fetch` through `adam_setup::primitives::run_cargo_install`,
//!   with a bounded diagnostics tail (`init-install.ts`'s `createInstallDiagnostics`, ported at
//!   [`adam_setup::primitives::InstallDiagnostics`]).
//! - a scaffold or install failure is cleaned up with eve's `clear`/`remove`/`preserve` policy
//!   (`init-recovery.ts`, ported at [`adam_setup::InitFailurePolicy`] /
//!   [`adam_setup::cleanup_fresh_init_target`]).
//! - the coding-agent handoff text is eve's `agent-instructions.ts`, ported at
//!   `adam_setup::agent_instructions` (`init_agent_ready_summary`/`init_agent_dev_handoff`).

use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use adam_definitions::agent::{DEFAULT_AGENT_MODEL_ID, Reasoning, parse_model_helper};
use adam_discover::filesystem::{AgentRootEntryKind, classify_agent_root_entry};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DirectoryEntryType;
use anyhow::anyhow;

use crate::telemetry::{
    SetupFailureCode, SetupFlow, SetupStep, SetupTerminalResult, track_setup_step,
    track_setup_terminal,
};
use crate::ui::{Theme, Tone, render_tagged_line};

/// eve's `InitTargetError` (`cli/commands/init-telemetry.ts`): a target-resolution failure with
/// the bounded code telemetry reports for it.
#[derive(Debug)]
pub struct InitTargetError {
    pub failure_code: SetupFailureCode,
    message: String,
}

impl InitTargetError {
    pub fn new(failure_code: SetupFailureCode, message: impl Into<String>) -> Self {
        Self {
            failure_code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for InitTargetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for InitTargetError {}

fn target_error(failure_code: SetupFailureCode, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(InitTargetError::new(failure_code, message))
}

/// The `init` flow's `trackStep` / `trackTerminal` callbacks, remembering the active stage of
/// eve's `runInitSteps` (scaffold, install, git) so a failure there reports that stage.
#[derive(Default)]
struct InitTracker {
    active_step: std::cell::Cell<Option<SetupStep>>,
    install_failure_code: std::cell::Cell<Option<SetupFailureCode>>,
}

impl InitTracker {
    fn step(&self, step: SetupStep) {
        track_setup_step(SetupFlow::Init, step);
    }

    /// A `runInitSteps` stage: tracked, and the one a failure is attributed to.
    fn init_step(&self, step: SetupStep) {
        self.active_step.set(Some(step));
        self.step(step);
    }

    /// Leaves `runInitSteps` and tracks the handoff.
    fn handoff(&self) {
        self.active_step.set(None);
        self.step(SetupStep::Handoff);
    }

    fn terminal(
        &self,
        step: SetupStep,
        result: SetupTerminalResult,
        failure_code: Option<SetupFailureCode>,
    ) {
        track_setup_terminal(SetupFlow::Init, step, result, failure_code);
    }

    /// eve's `runInitSteps` / `runInitCommand` catch blocks.
    fn failed(&self, error: &anyhow::Error) {
        if let Some(step) = self.active_step.get() {
            let code = (step == SetupStep::InstallDependencies)
                .then(|| self.install_failure_code.get())
                .flatten();
            self.terminal(step, SetupTerminalResult::Error, code);
            return;
        }
        if matches!(
            error.downcast_ref::<adam_setup::SetupError>(),
            Some(adam_setup::SetupError::Cancelled)
        ) {
            self.terminal(
                SetupStep::ResolveTarget,
                SetupTerminalResult::Cancelled,
                None,
            );
        } else if let Some(target) = error.downcast_ref::<InitTargetError>() {
            self.terminal(
                SetupStep::ResolveTarget,
                SetupTerminalResult::Error,
                Some(target.failure_code),
            );
        }
    }
}

pub struct InitOptions {
    pub root: String,
    pub target: Option<String>,
    pub model: Option<String>,
    pub reasoning: Option<String>,
    pub name: Option<String>,
    pub adam_path: Option<String>,
    /// `--yes`: skip every interactive prompt (`adam init`'s directory-conflict prompt is the
    /// only one today) and refuse instead, matching eve's non-interactive/`--yes` behavior.
    pub non_interactive: bool,
    /// `--channel-web` (eve `--channel-web-nextjs`): also scaffold the Web Chat client.
    pub with_web_chat: bool,
    /// `--agents <names>`: scaffold an `agents/` workspace with these agents, or add them to the
    /// workspace `root` already is ([`crate::init_agent_workspace`]).
    pub agents: Option<Vec<String>>,
    /// `--answer key=<JSON value>` for init's own questions ([`INIT_ANSWER_KEYS`]); requires
    /// `non_interactive`. An adam extension: eve's `init` has no `--answer`, so its
    /// non-empty-directory prompt can only be answered from a terminal.
    pub answers: Vec<(String, serde_json::Value)>,
}

/// The question keys `adam init` asks, and so the only keys `--answer` accepts.
pub const INIT_ANSWER_KEYS: &[&str] = &["init-target", "init-target-name"];

/// Directory entries eve ignores when deciding whether a directory is "non-empty"
/// (`ENVIRONMENT_ONLY_ENTRIES`, `cli/commands/init-target.ts`).
const ENVIRONMENT_ONLY_ENTRIES: &[&str] = &[
    ".DS_Store",
    ".editorconfig",
    ".gitattributes",
    ".gitignore",
    ".git",
    ".idea",
    ".vscode",
];

/// `path.resolve` without touching the filesystem: drops `.` components and folds `..`.
pub(crate) fn lexically_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other),
        }
    }
    normalized
}

fn directory_entries(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok())
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default()
}

fn is_environment_only(entries: &[String]) -> bool {
    entries
        .iter()
        .all(|entry| ENVIRONMENT_ONLY_ENTRIES.contains(&entry.as_str()))
}

/// Directory entries of `dir` with their discovery entry types (eve's `readdir(..., {
/// withFileTypes: true })` + `getDirectoryEntryType`). Unreadable directories yield no entries,
/// matching eve's `.catch(() => [])`.
fn typed_directory_entries(dir: &Path) -> Vec<(String, DirectoryEntryType)> {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok())
                .map(|entry| {
                    let entry_type = match entry.file_type() {
                        Ok(kind) if kind.is_dir() => DirectoryEntryType::Directory,
                        Ok(kind) if kind.is_file() => DirectoryEntryType::File,
                        _ => DirectoryEntryType::Other,
                    };
                    (entry.file_name().to_string_lossy().into_owned(), entry_type)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// eve's `isAgentRoot` (`cli/commands/init-target.ts`): some entry of `directory` classifies as an
/// authored agent-root entry (anything but unknown, generated/ignored, or `lib/`).
fn is_agent_root(directory: &Path) -> bool {
    let grammar = ModuleGrammar::rust();
    typed_directory_entries(directory)
        .iter()
        .any(|(name, entry_type)| {
            !matches!(
                classify_agent_root_entry(&grammar, name, *entry_type),
                AgentRootEntryKind::Unknown
                    | AgentRootEntryKind::IgnoredDirectory
                    | AgentRootEntryKind::LibDirectory
            )
        })
}

/// eve's `isExistingEveProject` (`cli/commands/init-target.ts`), 1:1 with the Rust grammar's
/// project markers standing in for eve's: `package.json`/`vercel.json` become the grammar's
/// project marker files (`Cargo.toml`/`adam.toml`), and the workspace form's `package.json`
/// requirement becomes the package manifest (`Cargo.toml`). A directory is an existing adam project
/// when it is itself a flat agent root; or has a project marker plus an `agent/` agent root; or has
/// a `Cargo.toml` plus an `agents/<name>/` (non-dot directory) holding an `agent/` directory or
/// being an agent root itself. `entries` are `project_path`'s own entry names.
fn is_existing_adam_project(project_path: &Path, entries: &[String]) -> bool {
    let grammar = ModuleGrammar::rust();
    let has = |name: &str| entries.iter().any(|entry| entry == name);
    if is_agent_root(project_path) {
        return true;
    }
    if entries
        .iter()
        .any(|entry| grammar.is_project_marker_file_name(entry))
        && has("agent")
        && is_agent_root(&project_path.join("agent"))
    {
        return true;
    }
    if !has("agents") {
        return false;
    }
    let agent_directories = typed_directory_entries(&project_path.join("agents"));
    if !has(grammar.package_manifest_file_name) {
        return false;
    }
    agent_directories.iter().any(|(name, entry_type)| {
        if *entry_type != DirectoryEntryType::Directory || name.starts_with('.') {
            return false;
        }
        let agent_root = project_path.join("agents").join(name);
        agent_root.join("agent").is_dir() || is_agent_root(&agent_root)
    })
}

/// eve's `target_conflict` rejection in `resolveInitTarget` for an already-initialized target: a
/// non-empty, non-environment-only directory that [`is_existing_adam_project`].
fn reject_existing_adam_project(project_path: &Path) -> anyhow::Result<()> {
    let entries = directory_entries(project_path);
    if entries.is_empty() || is_environment_only(&entries) {
        return Ok(());
    }
    if is_existing_adam_project(project_path, &entries) {
        return Err(target_error(
            SetupFailureCode::TargetConflict,
            format!(
                "An adam project already exists at \"{}\". Run `adam dev` from that directory, or use an existing-project command.",
                project_path.display()
            ),
        ));
    }
    Ok(())
}

/// eve's `InitTarget` (`cli/commands/init-target.ts`): the pure classification `resolveInitTarget`
/// returns for a target, before any scaffolding or prompting.
#[derive(Debug, Clone, PartialEq, Eq)]
enum InitTargetResolution {
    Existing {
        project_path: PathBuf,
    },
    Fresh {
        project_name: String,
        project_path: PathBuf,
        create_in_place: bool,
        overwrite_existing: bool,
        preserved_entries: Vec<String>,
    },
}

/// eve's `resolveInitTarget`: classifies `target` (relative to `parent_directory`, or `None` for
/// the parent directory itself) without walking ancestor projects or prompting. A non-empty
/// directory that is neither environment-only nor an existing cargo package is a
/// `target_conflict` naming its entries (eve's `listEntries`, one `  - <entry>` per line).
fn resolve_init_target(
    parent_directory: &Path,
    target: Option<&str>,
) -> anyhow::Result<InitTargetResolution> {
    let parent_path = lexically_normalize(parent_directory);
    let project_path = lexically_normalize(&parent_path.join(target.unwrap_or(".")));
    // eve's `assertTargetStaysWithinParent`: a relative target may not climb out of the parent
    // directory (`../name`); only an absolute path may point elsewhere.
    if let Some(raw) = target
        && !Path::new(raw).is_absolute()
        && !project_path.starts_with(&parent_path)
    {
        return Err(target_error(
            SetupFailureCode::TargetInvalid,
            adam_setup::project_name::PROJECT_NAME_ERROR,
        ));
    }
    let create_in_place = project_path == parent_path;

    if project_path.exists() && !project_path.is_dir() {
        return Err(target_error(
            SetupFailureCode::TargetInvalid,
            format!(
                "Cannot initialize an agent because \"{}\" is not a directory.",
                project_path.display()
            ),
        ));
    }

    let project_name_from_leaf = |path: &Path| -> anyhow::Result<String> {
        let leaf = path.file_name().map(|leaf| leaf.to_string_lossy());
        adam_setup::project_name::parse_project_name(leaf.as_deref().unwrap_or_default())
            .map_err(|error| target_error(SetupFailureCode::TargetInvalid, error.to_string()))
    };

    if !project_path.exists() {
        return Ok(InitTargetResolution::Fresh {
            project_name: project_name_from_leaf(&project_path)?,
            project_path,
            create_in_place: false,
            overwrite_existing: false,
            preserved_entries: Vec::new(),
        });
    }

    let mut entries = directory_entries(&project_path);
    entries.sort();
    if entries.is_empty() || is_environment_only(&entries) {
        let has_entries = !entries.is_empty();
        let project_name = if create_in_place {
            ".".to_string()
        } else {
            project_name_from_leaf(&project_path)?
        };
        return Ok(InitTargetResolution::Fresh {
            project_name,
            project_path,
            create_in_place: create_in_place || has_entries,
            overwrite_existing: false,
            preserved_entries: entries,
        });
    }

    if is_existing_adam_project(&project_path, &entries) {
        return Err(target_error(
            SetupFailureCode::TargetConflict,
            format!(
                "An adam project already exists at \"{}\". Run `adam dev` from that directory, or use an existing-project command.",
                project_path.display()
            ),
        ));
    }

    if entries.iter().any(|entry| entry == "Cargo.toml") {
        return Ok(InitTargetResolution::Existing { project_path });
    }

    Err(target_error(
        SetupFailureCode::TargetConflict,
        format!(
            "Cannot initialize an agent in the non-empty directory \"{}\". Move or remove these entries, or choose an empty target:\n{}",
            project_path.display(),
            listed_entries(&entries)
        ),
    ))
}

/// eve's `listEntries`: one `  - <entry>` per line.
fn listed_entries(entries: &[String]) -> String {
    entries
        .iter()
        .map(|entry| format!("  - {entry}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// eve's `hasInteractiveTerminal` (`cli/commands/preconditions.ts`).
fn has_interactive_terminal() -> bool {
    std::io::stdin().is_terminal() && std::io::stdout().is_terminal()
}

/// eve's `formatEntries`.
fn format_entries(entries: &[String]) -> String {
    let visible: Vec<&str> = entries.iter().take(5).map(String::as_str).collect();
    let mut rendered = visible.join(", ");
    if entries.len() > 5 {
        rendered.push_str(&format!(", and {} more", entries.len() - 5));
    }
    rendered
}

/// Runs one future on a fresh single-use runtime, mirroring `crate::bridge`'s own `block_on`:
/// `adam init` is otherwise entirely synchronous, but `adam-setup`'s `Asker` is `async`.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Runtime::new()
        .expect("adam init: cannot start an async runtime for the setup prompt")
        .block_on(future)
}

/// Ports eve's `confirmInitInNonEmptyDirectory`. Returns `Ok(None)` to scaffold in place, or
/// `Ok(Some(name))` for the subdirectory name the user picked.
fn confirm_init_in_non_empty_directory(
    entries: &[String],
    interactive: bool,
    asker: &dyn adam_setup::Asker,
) -> anyhow::Result<Option<String>> {
    let found = format_entries(entries);
    if !interactive {
        anyhow::bail!(
            "Cannot choose where to initialize the non-empty current directory without an \
             interactive terminal. Found: {found}. Pass a new directory name, for example: \
             adam init my-agent."
        );
    }

    let choice_question = adam_setup::Question::select(
        "init-target",
        "Where should adam initialize the project?",
        vec![
            adam_setup::SelectOption::id_valued("subdirectory", "Create a new subdirectory")
                .hint("Keep the current directory unchanged"),
            adam_setup::SelectOption::id_valued("current-directory", "Use the current directory")
                .hint("Overwrite files at generated paths"),
        ],
    )
    .required(true);
    let choice = block_on(asker.ask(&choice_question)).map_err(anyhow::Error::from)?;
    if choice.as_str() == Some("current-directory") {
        return Ok(None);
    }

    let mut name_question = adam_setup::Question::text("init-target-name", "Subdirectory name");
    name_question.recommended = Some(serde_json::Value::String("my-agent".to_string()));
    if let adam_setup::QuestionKind::Text { validate, .. } = &mut name_question.kind {
        *validate = Some(Arc::new(adam_setup::project_name::validate_project_name));
    }
    name_question.required = true;
    let name = block_on(asker.ask(&name_question)).map_err(anyhow::Error::from)?;
    let name = name.as_str().unwrap_or("my-agent");
    let name =
        adam_setup::project_name::parse_project_name(name).map_err(|error| anyhow!("{error}"))?;
    Ok(Some(name))
}

fn model_expression(model: &str) -> String {
    match parse_model_helper(model) {
        Some((helper, id)) => format!("adam::models::{}({id:?})", helper.name()),
        None => format!("{model:?}"),
    }
}

/// Renders `agent/agent.rs` for `model` and `reasoning`.
pub fn render_agent_template(model: &str, reasoning: Option<Reasoning>) -> String {
    let reasoning_line = match reasoning {
        None | Some(Reasoning::ProviderDefault) => String::new(),
        Some(reasoning) => format!("    reasoning: {:?},\n", reasoning.as_str()),
    };
    format!(
        "adam::agent! {{\n    model: {},\n{reasoning_line}}}\n",
        model_expression(model)
    )
}

fn sanitize_package_name(raw: &str) -> String {
    let mut name: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    while name.contains("--") {
        name = name.replace("--", "-");
    }
    let name = name.trim_matches('-').to_string();
    if name.is_empty() {
        "agent".to_string()
    } else if name.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        format!("agent-{name}")
    } else {
        name
    }
}

/// Runs `adam init`. A non-interactive run whose `--answer` values leave a required question
/// unanswered, or fail its validation, reports eve's headless `blocked` NDJSON event on stderr
/// and exits 2, exactly like `adam integration setup --non-interactive`.
pub fn run(options: InitOptions) -> anyhow::Result<i32> {
    let non_interactive = options.non_interactive;
    if !options.answers.is_empty() && !non_interactive {
        eprintln!("--answer requires --non-interactive.");
        return Ok(1);
    }
    let answers = adam_setup::setup_answers::collect_setup_answers(options.answers.iter().cloned());
    if let Err(error) = adam_setup::setup_answers::reject_unknown_answer_keys(
        &answers,
        INIT_ANSWER_KEYS,
        "adam init",
    ) {
        eprintln!("{error}");
        return Ok(1);
    }
    let tracker = InitTracker::default();
    tracker.step(SetupStep::ResolveTarget);
    let result = run_init(options, answers, &tracker);
    match &result {
        Err(error) => tracker.failed(error),
        // A refusal reported through the exit code (an invalid `--model`) ends the flow in
        // error, as eve's thrown refusal does.
        Ok(code) if *code != 0 => tracker.terminal(
            tracker
                .active_step
                .get()
                .unwrap_or(SetupStep::ResolveTarget),
            SetupTerminalResult::Error,
            None,
        ),
        Ok(_) => {}
    }
    match result {
        Err(error) if non_interactive => match error
            .downcast_ref::<adam_setup::SetupError>()
            .and_then(adam_setup::setup_answers::blocked_event_for)
        {
            Some(event) => {
                eprintln!("{}", event.to_line());
                Ok(adam_setup::setup_answers::BLOCKED_EXIT_CODE)
            }
            None => Err(error),
        },
        other => other,
    }
}

fn run_init(
    options: InitOptions,
    answers: adam_setup::setup_answers::SetupAnswerMap,
    tracker: &InitTracker,
) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    // eve `runInitCommand`: the CLI banner, then one progress line per step, then the elapsed
    // outcome line.
    let started = std::time::Instant::now();
    println!("{}", crate::ui::cli_banner(&theme));
    let reasoning = match options.reasoning.as_deref() {
        None => None,
        Some(value) => Some(Reasoning::parse(value).ok_or_else(|| {
            anyhow!(
                "invalid --reasoning {value:?}; expected provider-default|none|minimal|low|medium|high|xhigh"
            )
        })?),
    };
    // `provider-default` is the absence of an authored reasoning setting (eve omits it).
    let reasoning_str = reasoning
        .filter(|value| *value != Reasoning::ProviderDefault)
        .map(|value| value.as_str().to_string());
    // eve `addAgentsToWorkspace`: inside an `agents/` workspace, `adam init <name>` (or
    // `--agents`) adds agents instead of scaffolding a project.
    let workspace_model = options
        .model
        .clone()
        .unwrap_or_else(|| DEFAULT_AGENT_MODEL_ID.to_string());
    let workspace_options = crate::init_agent_workspace::WorkspaceAgentOptions {
        model: &workspace_model,
        reasoning: reasoning_str.as_deref(),
        with_web_chat: options.with_web_chat,
    };
    let ask_name = || -> anyhow::Result<String> {
        use adam_setup::Prompter as _;
        block_on(
            adam_setup::PlainPrompter::stdio().text(adam_setup::prompter::TextOptions {
                message: "Name the new agent".to_string(),
                ..Default::default()
            }),
        )
        .map_err(|error| anyhow!(error.to_string()))
    };
    let can_ask_name = !options.non_interactive && has_interactive_terminal();
    if let crate::init_agent_workspace::WorkspaceAddition::Added(names) =
        crate::init_agent_workspace::add_agents_to_workspace(
            Path::new(&options.root),
            options.target.as_deref(),
            options.agents.as_deref(),
            &workspace_options,
            options.model.as_deref(),
            can_ask_name.then_some(&ask_name as &dyn Fn() -> anyhow::Result<String>),
            &validate_model_slug,
        )
        .map_err(workspace_input_error)?
    {
        let noun = if names.len() == 1 { "agent" } else { "agents" };
        let listed = names
            .iter()
            .map(|name| theme.bold(name))
            .collect::<Vec<_>>()
            .join(", ");
        println!(
            "{}",
            render_tagged_line(
                &theme,
                "init",
                Tone::Success,
                &format!("added {noun} {listed}")
            )
        );
        println!("$ adam dev --agent <name>");
        tracker.step(SetupStep::Handoff);
        tracker.terminal(SetupStep::Handoff, SetupTerminalResult::Completed, None);
        return Ok(0);
    }
    if let Some(agents) = &options.agents {
        // eve `convertScaffoldToAgentWorkspace`'s refusals, checked before anything is written.
        crate::init_agent_workspace::validate_agent_names(agents)
            .map_err(|message| target_error(SetupFailureCode::WorkspaceInput, message))?;
        if options.with_web_chat {
            return Err(target_error(
                SetupFailureCode::WorkspaceInput,
                "--channel-web cannot be combined with --agents.",
            ));
        }
    }
    // eve `resolveInitTarget`: `resolve(parent, target ?? ".")`, so `.`/`./` name the current
    // directory itself (`createInPlace`).
    let explicit_target = options
        .target
        .as_deref()
        .map(|target| lexically_normalize(&Path::new(&options.root).join(target)))
        .filter(|target| *target != lexically_normalize(Path::new(&options.root)));
    // eve `assertTargetStaysWithinParent`: a relative target may not climb out of the current
    // directory (`../name`); only an absolute path may point elsewhere.
    if let (Some(raw), Some(resolved)) = (options.target.as_deref(), explicit_target.as_ref())
        && !Path::new(raw).is_absolute()
        && !resolved.starts_with(lexically_normalize(Path::new(&options.root)))
    {
        return Err(target_error(
            SetupFailureCode::TargetInvalid,
            adam_setup::project_name::PROJECT_NAME_ERROR,
        ));
    }
    let explicit_current = options.target.is_some() && explicit_target.is_none();
    let mut target = explicit_target
        .clone()
        .unwrap_or_else(|| PathBuf::from(&options.root));
    // eve's `InitTarget.createInPlace`: true until a `create-a-subdirectory` answer (or an
    // explicit `target` argument) points the scaffold somewhere other than `options.root`.
    let mut create_in_place = explicit_target.is_none();
    // eve's `resolveInitTarget` classifies the target before any prompt: an existing agent
    // project is a `target_conflict`, never a candidate for the non-empty-directory prompt.
    reject_existing_adam_project(&target)?;
    // A new directory's name must be a valid project name (eve `parseProjectName`).
    if explicit_target.is_some()
        && !target.exists()
        && let Some(leaf) = target.file_name().map(|leaf| leaf.to_string_lossy())
        && let Some(message) = adam_setup::project_name::validate_project_name(&leaf)
    {
        return Err(target_error(SetupFailureCode::TargetInvalid, message));
    }
    // An explicit `.` is not asked about: `resolveInitTarget`'s own classification (an existing
    // cargo package is `existing`, an environment-only/empty directory is a no-op `fresh`, and
    // anything else non-empty is the `target_conflict` naming its entries).
    if explicit_current {
        resolve_init_target(Path::new(&options.root), options.target.as_deref())?;
    }
    if options.target.is_none() && !target.join("Cargo.toml").exists() {
        let entries = directory_entries(&target);
        if !entries.is_empty() && !is_environment_only(&entries) {
            // `--answer` values answer the prompt without a terminal (headless base, so a
            // missing required answer blocks instead of guessing); otherwise eve's own gate.
            let (can_ask, asker) = if answers.is_empty() {
                (
                    !options.non_interactive && has_interactive_terminal(),
                    adam_setup::interactive_asker(Arc::new(adam_setup::PlainPrompter::stdio())),
                )
            } else {
                (
                    true,
                    adam_setup::with_answers(
                        adam_setup::headless_asker(),
                        answers.clone(),
                        adam_setup::env::system_env(),
                    ),
                )
            };
            if let Some(name) =
                confirm_init_in_non_empty_directory(&entries, can_ask, asker.as_ref())?
            {
                target = target.join(name);
                create_in_place = false;
            }
        }
    }
    let model = options
        .model
        .clone()
        .unwrap_or_else(|| DEFAULT_AGENT_MODEL_ID.to_string());
    if let Some(rejection) = validate_model_slug(&model) {
        eprintln!("{rejection}");
        return Ok(1);
    }
    // The non-empty-directory prompt may have moved `target` into a subdirectory; classify
    // whichever directory the scaffold will actually use.
    reject_existing_adam_project(&target)?;
    let existing_project = target.join("Cargo.toml").exists();

    if existing_project && options.with_web_chat {
        // eve `addToExistingProject`: `--channel-web-nextjs` is refused for an existing project.
        return Err(anyhow!(
            "`--channel-web` is not supported when adding an agent to an existing project. Run `adam integration setup web` from the project afterwards instead."
        ));
    }

    if existing_project {
        // eve's `kind: "existing"` path: `addAgentToProject`, `reportExistingProjectChanges`,
        // install with a `preserve` failure policy, no git init, then the same handoff (minus
        // `--onboard`).
        println!("Adding agent...");
        init_logger().debug("adding agent", None);
        tracker.init_step(SetupStep::Scaffold);
        let added = block_on(adam_setup::scaffold::add_agent_to_project(
            adam_setup::scaffold::AddAgentToProjectOptions {
                project_root: &target,
                model: &model,
                reasoning: reasoning_str.as_deref(),
                adam_version: None,
                adam_path: options.adam_path.as_deref(),
                byok_provider: false,
                workspace_root_mutations: None,
            },
        ))
        .map_err(|error| anyhow!(error.to_string()))?;
        report_existing_project_changes(&target, &added);
        println!("Installing dependencies...");
        tracker.init_step(SetupStep::InstallDependencies);
        if let Err(code) = install_dependencies(&target) {
            tracker.install_failure_code.set(Some(code));
            return Err(anyhow!(
                "The adam agent was added, but dependency installation failed.\n\nResolve the cargo error above, then run `cargo fetch` in \"{}\".\n\nDo not rerun adam init; the agent is already configured.",
                target.display()
            ));
        }
        println!(
            "{} Added an adam agent to {} {}",
            theme.success("✓"),
            theme.bold(&target.display().to_string()),
            theme.muted(&format!(
                "in {}",
                crate::traces::format_elapsed(started.elapsed().as_secs_f64() * 1000.0)
            ))
        );
        tracker.handoff();
        return hand_off(&options, &target, false);
    }

    // --- Fresh scaffold: eve's `runInitSteps` `scaffold` -> `install_dependencies` ->
    // `initialize_git` pipeline. ---

    let leaf_name = target
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "agent".to_string());
    let package = sanitize_package_name(options.name.as_deref().unwrap_or(&leaf_name));
    let (project_name, scaffold_target_directory): (String, PathBuf) = if create_in_place {
        (
            adam_setup::scaffold::CURRENT_DIRECTORY_PROJECT_NAME.to_string(),
            target.clone(),
        )
    } else {
        (
            package.clone(),
            target
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from(".")),
        )
    };
    // The directory `scaffold_base_project` will actually write to — differs from `target` when
    // `--name`/sanitization picked a different leaf than the one resolved above.
    let scaffold_destination = if create_in_place {
        scaffold_target_directory.clone()
    } else {
        scaffold_target_directory.join(&project_name)
    };

    // eve's `InitTarget.failurePolicy`/`preservedEntries`: a directory that already existed
    // (even with only environment-only entries) is cleaned with `clear` so those entries
    // survive a failure; a directory `adam init` creates outright is cleaned with `remove`.
    let dir_existed_before_scaffold = scaffold_destination.exists();
    let preserved_entries = if dir_existed_before_scaffold {
        directory_entries(&scaffold_destination)
    } else {
        Vec::new()
    };
    let failure_policy = if dir_existed_before_scaffold {
        adam_setup::InitFailurePolicy::Clear
    } else {
        adam_setup::InitFailurePolicy::Remove
    };
    let workspace_member = adam_setup::primitives::has_ancestor_workspace(&scaffold_destination);

    println!("Creating agent...");
    init_logger().debug("creating agent", None);
    tracker.init_step(SetupStep::Scaffold);
    let scaffold_result = block_on(adam_setup::scaffold::scaffold_base_project(
        adam_setup::scaffold::ScaffoldBaseProjectOptions {
            project_name: &project_name,
            model: &model,
            reasoning: reasoning_str.as_deref(),
            target_directory: Some(&scaffold_target_directory),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: None,
            adam_path: options.adam_path.as_deref(),
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: options.with_web_chat,
        },
    ));
    // eve: `convertScaffoldToAgentWorkspace` runs on the staged scaffold, inside the same
    // failure policy as the scaffold itself.
    let scaffold_result =
        scaffold_result
            .map_err(|error| error.to_string())
            .and_then(|project_path| match &options.agents {
                Some(agents) => crate::init_agent_workspace::convert_scaffold_to_agent_workspace(
                    &project_path,
                    agents,
                    &workspace_options,
                )
                .map(|()| project_path)
                .map_err(|error| error.to_string()),
                None => Ok(project_path),
            });
    let target = match scaffold_result {
        Ok(project_path) => project_path,
        Err(error) => {
            return Err(scaffold_or_install_failure(
                &error,
                &scaffold_destination,
                failure_policy,
                &preserved_entries,
                workspace_member,
                None,
            ));
        }
    };

    println!("Installing dependencies...");
    tracker.init_step(SetupStep::InstallDependencies);
    if let Err(code) = install_dependencies(&target) {
        tracker.install_failure_code.set(Some(code));
        return Err(scaffold_or_install_failure(
            "Failed to install dependencies.",
            &target,
            failure_policy,
            &preserved_entries,
            workspace_member,
            Some(format!("adam init {}", target.display())),
        ));
    }

    println!("Initializing Git...");
    init_logger().debug("initializing git repository", None);
    tracker.init_step(SetupStep::InitializeGit);
    let git_result = adam_setup::scaffold::try_initialize_git(&target);
    println!(
        "{} Created an adam agent in {} {}",
        theme.success("✓"),
        theme.bold(&target.display().to_string()),
        theme.muted(&format!(
            "in {}",
            crate::traces::format_elapsed(started.elapsed().as_secs_f64() * 1000.0)
        ))
    );
    report_git_init_result(&theme, &git_result, &target);

    tracker.handoff();
    hand_off(&options, &target, true)
}

/// eve's `initLog` (`createLogger("init")`).
fn init_logger() -> adam_tracing::logging::Logger {
    adam_tracing::logging::create_logger("init")
}

/// Dependency install: eve's `runPackageManagerInstall` (`npm install`) becomes `cargo fetch`
/// here, run through the same setup-owned subprocess machinery
/// (`adam_setup::primitives::run_cargo_install`) with a bounded diagnostics tail
/// (`init-install.ts`'s `createInstallDiagnostics`). On failure the diagnostics are printed to
/// stderr and `false` is returned; the caller applies its own failure policy.
fn install_dependencies(target: &Path) -> Result<(), SetupFailureCode> {
    let logger = init_logger();
    logger.debug(
        &format!(
            "installing dependencies with {}",
            adam_setup::package_manager::PackageManagerKind::Cargo
        ),
        None,
    );
    let diagnostics = Arc::new(std::sync::Mutex::new(
        adam_setup::primitives::InstallDiagnostics::new(),
    ));
    let diagnostics_sink = Arc::clone(&diagnostics);
    let output_logger = logger.clone();
    let install_result = block_on(adam_setup::primitives::run_cargo_install(
        target,
        &adam_setup::primitives::RunInstallOptions {
            run: adam_setup::primitives::RunPackageManagerOptions {
                on_output: Some(Arc::new(
                    move |line: &adam_setup::primitives::ProcessOutputLine| {
                        if let Ok(mut diagnostics) = diagnostics_sink.lock() {
                            diagnostics.append(&line.text);
                        }
                        output_logger.debug(&line.text, None);
                    },
                )),
                non_interactive: true,
                ..Default::default()
            },
            install: adam_setup::primitives::PackageManagerInstallOptions {
                auto_approve: true,
                bypass_minimum_release_age: true,
                ..Default::default()
            },
        },
    ));
    if adam_setup::primitives::package_manager_install_succeeded(&install_result) {
        logger.debug("dependencies installed", None);
        return Ok(());
    }
    logger.debug("dependency installation failed", None);
    let result = diagnostics.lock().map(|d| d.result()).unwrap_or_else(|_| {
        adam_setup::primitives::InstallDiagnosticsResult {
            lines: Vec::new(),
            truncated: false,
        }
    });
    if result.truncated {
        eprintln!("Earlier install output omitted; showing the final diagnostics.");
    }
    for line in &result.lines {
        eprintln!("{line}");
    }
    if result.lines.is_empty()
        && let Some(message) =
            adam_setup::primitives::package_manager_install_failure_message(&install_result)
    {
        eprintln!("{message}");
    }
    Err(install_failure_code(&install_result))
}

/// eve's `packageManagerInstallFailureCode` (`init-install.ts`).
fn install_failure_code(
    result: &adam_setup::primitives::PackageManagerInstallResult,
) -> SetupFailureCode {
    use adam_setup::primitives::{PackageManagerInstallResult, PackageManagerProcessTermination};
    match result {
        PackageManagerInstallResult::WorkspaceProbeFailed(_) => {
            SetupFailureCode::WorkspaceProbeFailed
        }
        PackageManagerInstallResult::WorkspaceProbeUnrecognized(_) => {
            SetupFailureCode::WorkspaceProbeUnrecognized
        }
        PackageManagerInstallResult::Installed(inner) => match &inner.termination {
            // `ENOENT` is errno 2.
            PackageManagerProcessTermination::SpawnError { code, .. }
                if code.as_deref() == Some("2") =>
            {
                SetupFailureCode::PackageManagerNotFound
            }
            PackageManagerProcessTermination::SpawnError { .. } => {
                SetupFailureCode::PackageManagerStartFailed
            }
            _ => SetupFailureCode::DependencyInstallation,
        },
    }
}

/// Classifies a workspace-addition failure the way eve's `addAgentsToWorkspace` does: an
/// existing agent directory is a `target_conflict`, every other refusal is `workspace_input`.
fn workspace_input_error(error: anyhow::Error) -> anyhow::Error {
    if error.downcast_ref::<InitTargetError>().is_some() {
        return error;
    }
    let message = error.to_string();
    let code = if message.contains("already exists") {
        SetupFailureCode::TargetConflict
    } else {
        SetupFailureCode::WorkspaceInput
    };
    target_error(code, message)
}

/// eve's `reportExistingProjectChanges` (`init-project.ts`): what adding an agent to an existing
/// crate created, added and updated, plus the rust-version override warning (eve's
/// `nodeEngineOverride`) and any wiring the host crate still needs (adam-only: a cargo binary
/// must call `adam_build::agent()` from `build.rs` and start with `adam::main!()`).
fn existing_project_report(
    project_path: &Path,
    added: &adam_setup::scaffold::AddAgentToProjectResult,
) -> Vec<String> {
    let mut lines = vec!["Updated existing project:".to_string()];
    for path in &added.files_written {
        let relative = path.strip_prefix(project_path).unwrap_or(path);
        lines.push(format!(
            "  Created {}",
            relative.display().to_string().replace('\\', "/")
        ));
    }
    if !added.dependencies_added.is_empty() {
        lines.push(format!(
            "  Added dependencies: {}",
            added.dependencies_added.join(", ")
        ));
    }
    for path in &added.configuration_files_changed {
        lines.push(format!("  Updated {}", path.display()));
    }
    if let Some(override_value) = &added.rust_version_override {
        lines.push(format!(
            "  ⚠ {}",
            adam_setup::toolchain::format_rust_version_override_warning(override_value)
        ));
    }
    for step in &added.manual_steps {
        lines.push(format!("  Next: {step}"));
    }
    lines
}

fn report_existing_project_changes(
    project_path: &Path,
    added: &adam_setup::scaffold::AddAgentToProjectResult,
) {
    for line in existing_project_report(project_path, added) {
        println!("{line}");
    }
}

/// The tail of eve's `runInitCommand` shared by fresh and existing targets: a coding agent gets
/// the ready summary plus the dev handoff text, a non-interactive run gets the handoff text, and
/// an interactive run hands off to `adam dev` (with `--onboard` only for a fresh scaffold).
fn hand_off(options: &InitOptions, target: &Path, fresh_scaffold: bool) -> anyhow::Result<i32> {
    let agent_launched =
        adam_setup::primitives::in_coding_agent(adam_setup::env::system_env().as_ref());
    let dev_command = "adam dev";
    if agent_launched {
        println!(
            "{}",
            adam_setup::init_agent_ready_summary(
                options.model.as_deref(),
                target,
                options.agents.is_some()
            )
        );
        println!(
            "{}",
            adam_setup::init_agent_dev_handoff(target, dev_command)
        );
        return Ok(0);
    }

    let interactive = !options.non_interactive && has_interactive_terminal();
    if !interactive {
        println!(
            "{}",
            adam_setup::init_agent_dev_handoff(target, dev_command)
        );
        return Ok(0);
    }

    // Hand off to `adam dev` (`--onboard` for a fresh scaffold), exactly as eve's
    // `runInitCommand` spawns `spawnPackageManager(pm, projectPath, [...devArguments,
    // ...(freshScaffold ? ["--onboard"] : [])])`: the onboarding wizard (provider login, channel
    // setup) runs inside `adam dev`'s TUI, not `adam init` itself. Re-exec the current `adam`
    // binary rather than calling into `crate::dev`/the TUI in-process, matching eve's "hand off
    // to a child process" shape.
    println!();
    match spawn_dev(target, fresh_scaffold) {
        Ok(status) if status.success() => Ok(0),
        Ok(status) => Err(anyhow!(
            "Development server exited unsuccessfully in {}.",
            target.display()
        )
        .context(format!("exit status: {status}"))),
        Err(error) => Err(anyhow!(error).context(format!(
            "could not start `adam dev` in {}",
            target.display()
        ))),
    }
}

/// Cleans up a failed fresh-init target per eve's `cleanupFreshInitTarget` /
/// `workspaceFailureNote` (`init-recovery.ts`), and builds the same shaped error message
/// `runInitSteps` throws: what failed, whether cleanup succeeded, and (for an install failure)
/// the retry command.
fn scaffold_or_install_failure(
    detail: &str,
    target: &Path,
    failure_policy: adam_setup::InitFailurePolicy,
    preserved_entries: &[String],
    workspace_member: bool,
    retry_command: Option<String>,
) -> anyhow::Error {
    let cleaned = block_on(adam_setup::cleanup_fresh_init_target(
        target,
        failure_policy,
        preserved_entries,
    ));
    let note = adam_setup::workspace_failure_note(workspace_member);
    if !cleaned {
        return anyhow!(
            "{detail}\n\nadam could not completely clean \"{}\".{note}",
            target.display()
        );
    }
    let cleanup = match failure_policy {
        adam_setup::InitFailurePolicy::Remove => {
            format!(
                "adam removed the incomplete project at \"{}\".",
                target.display()
            )
        }
        adam_setup::InitFailurePolicy::Clear => {
            format!(
                "adam restored \"{}\" to its original state.",
                target.display()
            )
        }
        adam_setup::InitFailurePolicy::Preserve => String::new(),
    };
    match retry_command {
        Some(retry_command) => anyhow!(
            "{detail}\n\n{cleanup}\n\nResolve the error above, then retry:\n  {retry_command}{note}"
        ),
        None => anyhow!("{detail}\n\n{cleanup}{note}"),
    }
}

/// Re-executes the current `adam` binary as `adam dev [--onboard] <target>` (eve's
/// `spawnPackageManager(pm, projectPath, [...devArguments, ...(freshScaffold ? ["--onboard"] :
/// [])])`, adapted: adam has no package-manager indirection, so this runs the same binary
/// `adam init` is already running as, strictly the adam binary and never a project-local script,
/// matching eve's own comment that it never runs "the project's dev script, which in an existing
/// app may start unrelated processes."
fn spawn_dev(target: &Path, onboard: bool) -> std::io::Result<std::process::ExitStatus> {
    let exe = std::env::current_exe()?;
    // `dev`'s only positional is a server URL; the project is handed over as the working
    // directory (eve's init → dev handoff runs `dev` inside the new project), plus `--cwd` so
    // project resolution never depends on the inherited directory.
    let target = std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
    let mut command = Command::new(exe);
    command
        .current_dir(&target)
        .arg("--cwd")
        .arg(&target)
        .arg("dev");
    if onboard {
        command.arg("--onboard");
    }
    command.status()
}

/// Reports `tryInitializeGit`'s result the way eve's `runInitCommand` does: a skip is silent
/// (eve reports nothing for `kind: "skipped"`), and a failure names the stage and reason, with a
/// distinct message for a failed `commit` stage (repository and staged files survive; the commit
/// is optional and can be created later).
fn report_git_init_result(
    theme: &Theme,
    result: &adam_setup::scaffold::GitInitResult,
    target: &Path,
) {
    use adam_setup::scaffold::GitInitResult;
    let GitInitResult::Failed { reason, stage, .. } = result else {
        return;
    };
    eprintln!(
        "{}",
        render_tagged_line(
            theme,
            "init",
            Tone::Warning,
            &format!(
                "Git initialization failed during {}: {reason}",
                stage.as_str()
            )
        )
    );
    if matches!(stage, adam_setup::scaffold::GitInitStage::Commit) {
        eprintln!(
            "The adam agent was created successfully. Git repository metadata and staged files \
             were preserved at {:?}; the initial commit is optional.\n\nTo create it later, \
             configure Git identity and run:\n  git -C {:?} commit -m \"Initial commit from adam\"",
            target.display(),
            target.display()
        );
    }
}

/// Rejects selections eve would (`validateModelSlug`), minus the gateway catalog round trip.
pub fn validate_model_slug(slug: &str) -> Option<String> {
    if parse_model_helper(slug).is_some() {
        return None;
    }
    if slug.starts_with("chatgpt/") {
        return Some("Choose a bare OpenAI model id after `chatgpt/`.".into());
    }
    if !slug.contains('/') {
        return Some(format!(
            "`{slug}` isn't a provider/model id (e.g. anthropic/claude-sonnet-5)."
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_agent_templates() {
        assert_eq!(
            render_agent_template("anthropic/claude-sonnet-5", Some(Reasoning::High)),
            "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n    reasoning: \"high\",\n}\n"
        );
        assert_eq!(
            render_agent_template("chatgpt/gpt-5.6", None),
            "adam::agent! {\n    model: adam::models::chatgpt(\"gpt-5.6\"),\n}\n"
        );
        assert_eq!(sanitize_package_name("My Agent!"), "my-agent");
        assert_eq!(sanitize_package_name("1st"), "agent-1st");
        assert!(validate_model_slug("gpt").is_some());
        assert!(validate_model_slug("chatgpt/").is_some());
        assert!(validate_model_slug("anthropic-api/claude-sonnet-5").is_none());
    }

    // Ports eve's `init-confirm.test.ts` (`confirmInitInNonEmptyDirectory`): a non-interactive
    // run refuses instead of guessing, "use the current directory" scaffolds in place, and
    // "create a subdirectory" carries the typed name back out — using `adam-setup`'s own
    // `with_answers` test seam instead of a mocked prompter.
    //
    // hand-checked: `init-confirm.test.ts`'s three cases map 1:1 to the three tests below, under
    // adam-specific names the parity heuristic does not match by title:
    // "refuses a non-interactive scaffold instead of opening a prompt" ->
    // `a_non_interactive_run_refuses_to_guess`; "selects the current directory with an overwrite
    // warning" -> `choosing_the_current_directory_scaffolds_in_place`; "asks for and normalizes a
    // new subdirectory name" -> `choosing_a_subdirectory_returns_its_validated_name`.

    fn scripted_asker(answers: &[(&str, serde_json::Value)]) -> adam_setup::SharedAsker {
        let map = answers
            .iter()
            .map(|(key, value)| ((*key).to_string(), value.clone()))
            .collect();
        adam_setup::with_answers(
            adam_setup::headless_asker(),
            map,
            adam_setup::env::system_env(),
        )
    }

    #[test]
    fn a_non_interactive_run_refuses_to_guess() {
        let asker = adam_setup::headless_asker();
        let error =
            confirm_init_in_non_empty_directory(&["README.md".to_string()], false, asker.as_ref())
                .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Cannot choose where to initialize")
        );
        assert!(error.to_string().contains("adam init my-agent"));
    }

    #[test]
    fn choosing_the_current_directory_scaffolds_in_place() {
        let asker = scripted_asker(&[("init-target", serde_json::json!("current-directory"))]);
        let choice = confirm_init_in_non_empty_directory(
            &["README.md".to_string(), "src".to_string()],
            true,
            asker.as_ref(),
        )
        .unwrap();
        assert_eq!(choice, None);
    }

    #[test]
    fn choosing_a_subdirectory_returns_its_validated_name() {
        let asker = scripted_asker(&[
            ("init-target", serde_json::json!("subdirectory")),
            ("init-target-name", serde_json::json!("my-thing")),
        ]);
        let choice =
            confirm_init_in_non_empty_directory(&["README.md".to_string()], true, asker.as_ref())
                .unwrap();
        assert_eq!(choice, Some("my-thing".to_string()));
    }

    #[test]
    fn format_entries_truncates_past_five() {
        let entries: Vec<String> = (0..7).map(|n| format!("file{n}")).collect();
        let rendered = format_entries(&entries);
        assert!(rendered.ends_with(", and 2 more"));
        assert_eq!(rendered.matches(", ").count(), 5);
    }

    #[test]
    fn environment_only_directories_are_not_treated_as_non_empty() {
        let entries = vec![".git".to_string(), ".gitignore".to_string()];
        assert!(is_environment_only(&entries));
        let entries = vec![".git".to_string(), "README.md".to_string()];
        assert!(!is_environment_only(&entries));
    }

    // Ports eve's `init-target.integration.test.ts` cases that exercise `isExistingEveProject`
    // (`stops when the target is already an eve project`, `stops when a path target is an eve
    // agent workspace`), plus the remaining branches of that function. The other 6 cases of that
    // file are ported below, in `eve_ports`, against `resolve_init_target` (`resolveInitTarget`).

    fn write(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent");
        }
        std::fs::write(path, contents).expect("write");
    }

    fn existing(path: &Path) -> bool {
        is_existing_adam_project(path, &directory_entries(path))
    }

    #[test]
    fn stops_when_the_target_is_already_an_adam_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        let project = dir.path();
        write(&project.join("agent/instructions.md"), "You are helpful.\n");
        write(&project.join("Cargo.toml"), "[package]\nname = \"x\"\n");

        let error = reject_existing_adam_project(project).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("An adam project already exists at"),
            "{error}"
        );
    }

    #[test]
    fn stops_when_a_path_target_is_an_adam_agent_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let project = dir.path().join("workspace");
        write(&project.join("agents/support/agent/agent.rs"), "\n");
        write(&project.join("Cargo.toml"), "[workspace]\n");

        assert!(existing(&project));
        assert!(reject_existing_adam_project(&project).is_err());
    }

    #[test]
    fn an_existing_package_without_an_agent_is_not_an_adam_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("Cargo.toml"), "[package]\nname = \"x\"\n");
        write(&dir.path().join("src/main.rs"), "fn main() {}\n");
        assert!(!existing(dir.path()));
        assert!(reject_existing_adam_project(dir.path()).is_ok());
    }

    #[test]
    fn arbitrary_content_is_not_an_adam_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("README.md"), "# Existing\n");
        write(&dir.path().join(".unknown"), "value\n");
        assert!(!existing(dir.path()));
    }

    #[test]
    fn a_flat_agent_root_is_an_adam_project_without_any_manifest() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("agent.rs"), "\n");
        assert!(existing(dir.path()));

        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join("tools")).expect("mkdir");
        assert!(existing(dir.path()));
    }

    #[test]
    fn lib_and_generated_directories_do_not_make_an_agent_root() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join("lib")).expect("mkdir");
        std::fs::create_dir(dir.path().join("target")).expect("mkdir");
        write(&dir.path().join("README.md"), "\n");
        assert!(!existing(dir.path()));
    }

    #[test]
    fn agent_directory_counts_only_with_a_project_marker_and_agent_root_content() {
        // No project marker: `agent/` alone is not enough.
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("agent/instructions.md"), "hi\n");
        assert!(!existing(dir.path()));

        // `adam.toml` is a project marker too (eve's `vercel.json` slot).
        write(&dir.path().join("adam.toml"), "\n");
        assert!(existing(dir.path()));

        // An empty `agent/` under a manifest is not an agent root.
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("Cargo.toml"), "[package]\nname = \"x\"\n");
        std::fs::create_dir(dir.path().join("agent")).expect("mkdir");
        assert!(!existing(dir.path()));
    }

    #[test]
    fn agents_workspace_rules() {
        // Requires the package manifest (`adam.toml` does not count here, as eve requires
        // `package.json` specifically).
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("agents/support/instructions.md"), "hi\n");
        write(&dir.path().join("adam.toml"), "\n");
        assert!(!existing(dir.path()));
        write(&dir.path().join("Cargo.toml"), "[workspace]\n");
        // `agents/support/` is itself an agent root.
        assert!(existing(dir.path()));

        // Dot-directories and plain files under `agents/` are skipped.
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("Cargo.toml"), "[workspace]\n");
        std::fs::create_dir_all(dir.path().join("agents/.hidden/agent")).expect("mkdir");
        write(&dir.path().join("agents/notes.md"), "\n");
        assert!(!existing(dir.path()));

        // A bare `agents/<name>/agent/` directory is enough, even when empty.
        std::fs::create_dir_all(dir.path().join("agents/billing/agent")).expect("mkdir");
        assert!(existing(dir.path()));
    }

    #[test]
    fn environment_only_targets_are_never_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join(".git")).expect("mkdir");
        assert!(reject_existing_adam_project(dir.path()).is_ok());
        assert!(reject_existing_adam_project(&dir.path().join("missing")).is_ok());
    }

    // Ports the shape of eve's `runInitSteps` failure messages (`init.ts`): what failed, whether
    // cleanup succeeded, and (for an install failure only) the retry command.

    #[test]
    fn a_remove_policy_reports_that_the_incomplete_project_was_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target = dir.path().join("fresh-agent");
        std::fs::create_dir_all(&target).unwrap();
        let error = scaffold_or_install_failure(
            "boom",
            &target,
            adam_setup::InitFailurePolicy::Remove,
            &[],
            false,
            None,
        );
        let message = error.to_string();
        assert!(message.starts_with("boom"));
        assert!(message.contains("adam removed the incomplete project"));
        assert!(!target.exists());
    }

    #[test]
    fn a_clear_policy_reports_that_the_target_was_restored_and_names_the_retry_command() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target = dir.path().join("existing-dir");
        std::fs::create_dir_all(target.join("agent")).unwrap();
        std::fs::write(target.join(".gitignore"), "target\n").unwrap();
        let error = scaffold_or_install_failure(
            "install failed",
            &target,
            adam_setup::InitFailurePolicy::Clear,
            &[".gitignore".to_string()],
            false,
            Some(format!("adam init {}", target.display())),
        );
        let message = error.to_string();
        assert!(message.contains("adam restored"));
        assert!(message.contains(&format!("adam init {}", target.display())));
        assert!(target.join(".gitignore").exists());
        assert!(!target.join("agent").exists());
    }

    #[test]
    fn a_workspace_member_gets_the_shared_workspace_note() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target = dir.path().join("fresh-agent");
        std::fs::create_dir_all(&target).unwrap();
        let error = scaffold_or_install_failure(
            "boom",
            &target,
            adam_setup::InitFailurePolicy::Remove,
            &[],
            true,
            None,
        );
        assert!(error.to_string().contains("Shared workspace files"));
    }

    #[test]
    fn existing_project_report_matches_eve_report_existing_project_changes() {
        let root = Path::new("/work/host");
        let added = adam_setup::scaffold::AddAgentToProjectResult {
            files_written: vec![root.join("agent/agent.rs"), root.join("build.rs")],
            configuration_files_changed: vec![root.join("Cargo.toml")],
            dependencies_added: vec!["adam".to_string(), "adam-build".to_string()],
            rust_version_override: None,
            manual_steps: vec!["Start the agent binary with `adam::main!();`.".to_string()],
        };
        assert_eq!(
            existing_project_report(root, &added),
            [
                "Updated existing project:".to_string(),
                "  Created agent/agent.rs".to_string(),
                "  Created build.rs".to_string(),
                "  Added dependencies: adam, adam-build".to_string(),
                format!("  Updated {}", root.join("Cargo.toml").display()),
                "  Next: Start the agent binary with `adam::main!();`.".to_string(),
            ]
        );

        let untouched = adam_setup::scaffold::AddAgentToProjectResult {
            files_written: vec![root.join("agent/agent.rs")],
            configuration_files_changed: Vec::new(),
            dependencies_added: Vec::new(),
            rust_version_override: None,
            manual_steps: Vec::new(),
        };
        assert_eq!(
            existing_project_report(root, &untouched),
            ["Updated existing project:", "  Created agent/agent.rs"]
        );
    }
}

/// Ports of eve `cli/commands/init-target.integration.test.ts` (`resolveInitTarget`). Two of the
/// file's 8 cases ("stops when the target is already an eve project", "stops when a path target
/// is an eve agent workspace") are already ported above, in `tests`, against
/// [`reject_existing_adam_project`]; the other 6 are ported below against
/// [`resolve_init_target`]. None are adapted.
#[cfg(test)]
mod eve_ports {
    use super::*;

    fn write(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent");
        }
        std::fs::write(path, contents).expect("write");
    }

    /// "treats nested and absolute targets as filesystem paths".
    #[test]
    fn treats_nested_and_absolute_targets_as_filesystem_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let parent = dir.path();
        let nested = parent.join("apps").join("weather");
        let expected = InitTargetResolution::Fresh {
            project_name: "weather".to_string(),
            project_path: nested.clone(),
            create_in_place: false,
            overwrite_existing: false,
            preserved_entries: Vec::new(),
        };

        assert_eq!(
            resolve_init_target(parent, Some("apps/weather")).unwrap(),
            expected
        );
        let absolute = nested.to_string_lossy().into_owned();
        assert_eq!(
            resolve_init_target(parent, Some(&absolute)).unwrap(),
            expected
        );
    }

    /// "rejects targets that traverse outside the parent directory".
    #[test]
    fn rejects_targets_that_traverse_outside_the_parent_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let parent = dir.path();

        let error = resolve_init_target(parent, Some("../escaped")).unwrap_err();
        assert!(
            error.to_string().contains("Project name can only contain"),
            "{error}"
        );

        match resolve_init_target(parent, Some("apps/../escaped")).unwrap() {
            InitTargetResolution::Fresh { project_path, .. } => {
                assert_eq!(project_path, parent.join("escaped"));
            }
            other => panic!("expected a fresh target, got {other:?}"),
        }
    }

    /// "preserves the small environment-only allowlist".
    #[test]
    fn preserves_the_small_environment_only_allowlist() {
        let dir = tempfile::tempdir().expect("tempdir");
        let project_path = dir.path().join("weather");
        std::fs::create_dir_all(project_path.join(".git")).expect("mkdir");
        std::fs::create_dir_all(project_path.join(".vscode")).expect("mkdir");
        write(&project_path.join(".gitignore"), "node_modules\n");

        match resolve_init_target(&project_path, Some(".")).unwrap() {
            InitTargetResolution::Fresh {
                overwrite_existing,
                preserved_entries,
                project_path: resolved_path,
                ..
            } => {
                assert!(!overwrite_existing);
                assert_eq!(
                    preserved_entries,
                    vec![
                        ".git".to_string(),
                        ".gitignore".to_string(),
                        ".vscode".to_string(),
                    ]
                );
                assert_eq!(resolved_path, project_path);
            }
            other => panic!("expected a fresh target, got {other:?}"),
        }
    }

    /// "adds to an existing package when target is %j" (`it.each` over
    /// `[undefined, ".", "./", "nested/../."]`).
    #[test]
    fn adds_to_an_existing_package_when_target_is_an_alias_of_the_current_directory() {
        for target in [None, Some("."), Some("./"), Some("nested/../.")] {
            let dir = tempfile::tempdir().expect("tempdir");
            write(&dir.path().join("Cargo.toml"), "[package]\nname = \"x\"\n");

            assert_eq!(
                resolve_init_target(dir.path(), target).unwrap(),
                InitTargetResolution::Existing {
                    project_path: dir.path().to_path_buf()
                },
                "target = {target:?}"
            );
        }
    }

    /// "adds to an existing package addressed by a relative path".
    #[test]
    fn adds_to_an_existing_package_addressed_by_a_relative_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        let project_path = dir.path().join("existing-app");
        write(
            &project_path.join("Cargo.toml"),
            "[package]\nname = \"x\"\n",
        );

        assert_eq!(
            resolve_init_target(dir.path(), Some("existing-app")).unwrap(),
            InitTargetResolution::Existing { project_path }
        );
    }

    /// "lists arbitrary content instead of guessing how to integrate it".
    #[test]
    fn lists_arbitrary_content_instead_of_guessing_how_to_integrate_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("README.md"), "# Existing\n");
        write(&dir.path().join(".unknown"), "value\n");

        let error = resolve_init_target(dir.path(), Some(".")).unwrap_err();
        assert!(
            error.to_string().contains("  - .unknown\n  - README.md"),
            "{error}"
        );
    }
}
