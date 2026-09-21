//! `adam init` (`cli/commands/init.ts`, `setup/scaffold/create/project.ts`).
//!
//! The full eve onboarding wizard (provider login, channel setup, `npm install`, git init,
//! telemetry consent) lands with the setup tier; this scaffold writes the base project eve's
//! wizard would produce for its defaults, but it does port one real interactive decision point:
//! `confirm_init_in_non_empty_directory` is eve's `confirmInitInNonEmptyDirectory`
//! (`cli/commands/init-confirm.ts`) — when `adam init` (no explicit target name) would scaffold
//! into a non-empty current directory, it asks whether to use the directory anyway or create a
//! named subdirectory instead, exactly like eve's `select`+`text` prompt pair. Non-interactive
//! runs (`--yes`, or no tty) refuse with eve's own message instead of guessing.

use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use adam_definitions::agent::{DEFAULT_AGENT_MODEL_ID, Reasoning, parse_model_helper};
use anyhow::{Context, anyhow};

use crate::ui::{Theme, Tone, render_tagged_line};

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
}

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
    );
    let choice = block_on(asker.ask(&choice_question)).map_err(|error| anyhow!("{error}"))?;
    if choice.as_str() == Some("current-directory") {
        return Ok(None);
    }

    let mut name_question = adam_setup::Question::text("init-target-name", "Subdirectory name");
    name_question.recommended = Some(serde_json::Value::String("my-agent".to_string()));
    if let adam_setup::QuestionKind::Text { validate, .. } = &mut name_question.kind {
        *validate = Some(Arc::new(adam_setup::project_name::validate_project_name));
    }
    let name = block_on(asker.ask(&name_question)).map_err(|error| anyhow!("{error}"))?;
    let name = name.as_str().unwrap_or("my-agent");
    let name =
        adam_setup::project_name::parse_project_name(name).map_err(|error| anyhow!("{error}"))?;
    Ok(Some(name))
}

const AGENT_INSTRUCTIONS_TEMPLATE: &str = "You are a general-purpose AI agent powered by adam, a Rust agent framework compatible with eve.\n\n# Customization\n\nYour behavior and capabilities are defined by this project's code. You can be customized into whatever kind of agent the user wants by updating the project's instructions, tools, skills, connections, channels, subagents, and schedules.\n";

const GITIGNORE_TEMPLATE: &str = "target\n.env*\n.adam\n.DS_Store\n";

fn agents_md(app_name: &str) -> String {
    format!(
        "# {app_name}\n\nThis project is an adam agent application (the Rust port of eve). Everything the agent is lives under `agent/`.\n\n## Instructions\n\nFor a content-only change to the root agent's identity, purpose, tone, or response guidelines, edit `agent/instructions.md`. A project may instead use `agent/instructions.rs` or files under `agent/instructions/`. The selected model lives in `agent/agent.rs`; preserve that file unless the user asks to change the model.\n\n## Capabilities\n\nAdd tools under `agent/tools/<name>.rs` with `#[adam::tool]`, skills under `agent/skills/<name>/SKILL.md`, schedules under `agent/schedules/<name>.md`, subagents under `agent/subagents/<id>/`, hooks under `agent/hooks/`, and connections under `agent/connections/`. Run `adam build` to compile the agent and `adam info` to inspect what it serves.\n"
    )
}

fn readme(app_name: &str) -> String {
    format!(
        "# {app_name}\n\nThis is an [adam](https://github.com/andrewsomervell/adam) agent bootstrapped with `adam init`.\n\n## Getting started\n\nBuild the agent and inspect what it serves:\n\n```bash\nadam build\nadam info\n```\n\nStart by editing `agent/instructions.md` to define the agent's identity, purpose, tone, and response guidelines. Configure its model and runtime behavior in `agent/agent.rs`.\n\nAdd capabilities under `agent/`, including tools, connections, channels, skills, subagents, and schedules.\n"
    )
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

fn cargo_toml(name: &str, adam_path: Option<&str>) -> String {
    let (adam_dep, build_dep) = match adam_path {
        Some(path) => {
            let path = Path::new(path);
            (
                format!(
                    "{{ path = {:?} }}",
                    path.join("crates/adam").display().to_string()
                ),
                format!(
                    "{{ path = {:?} }}",
                    path.join("crates/adam-build").display().to_string()
                ),
            )
        }
        None => ("\"0.1\"".to_string(), "\"0.1\"".to_string()),
    };
    format!(
        "[package]\nname = {name:?}\nversion = \"0.1.0\"\nedition = \"2024\"\npublish = false\n\n[package.metadata.adam]\n\n[dependencies]\nadam = {adam_dep}\nanyhow = \"1\"\nschemars = {{ version = \"1\", features = [\"preserve_order\"] }}\nserde = {{ version = \"1\", features = [\"derive\"] }}\nserde_json = \"1\"\n\n[build-dependencies]\nadam-build = {build_dep}\n"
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

fn write(path: &Path, content: &str, written: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, content).with_context(|| format!("cannot write {}", path.display()))?;
    written.push(path.to_path_buf());
    Ok(())
}

pub fn run(options: InitOptions) -> anyhow::Result<i32> {
    let theme = Theme::detect();
    let mut target = match &options.target {
        Some(target) => Path::new(&options.root).join(target),
        None => PathBuf::from(&options.root),
    };
    if options.target.is_none() && !target.join("Cargo.toml").exists() {
        let entries = directory_entries(&target);
        if !entries.is_empty() && !is_environment_only(&entries) {
            let interactive = !options.non_interactive && has_interactive_terminal();
            let asker = adam_setup::interactive_asker(Arc::new(adam_setup::PlainPrompter::stdio()));
            if let Some(name) =
                confirm_init_in_non_empty_directory(&entries, interactive, asker.as_ref())?
            {
                target = target.join(name);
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
    let reasoning = match options.reasoning.as_deref() {
        None => None,
        Some(value) => Some(Reasoning::parse(value).ok_or_else(|| {
            anyhow!(
                "invalid --reasoning {value:?}; expected provider-default|none|minimal|low|medium|high|xhigh"
            )
        })?),
    };
    let app_name = options.name.clone().unwrap_or_else(|| {
        target
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "agent".to_string())
    });
    let package = sanitize_package_name(&app_name);
    let existing_project = target.join("Cargo.toml").exists();
    if target.join("agent").exists() {
        return Err(anyhow!(
            "{} already contains an agent/ directory; run adam init in an empty directory or a project without an agent.",
            target.display()
        ));
    }
    let mut written = Vec::new();
    write(
        &target.join("agent/agent.rs"),
        &render_agent_template(&model, reasoning),
        &mut written,
    )?;
    write(
        &target.join("agent/instructions.md"),
        AGENT_INSTRUCTIONS_TEMPLATE,
        &mut written,
    )?;
    if existing_project {
        if !target.join("build.rs").exists() {
            write(
                &target.join("build.rs"),
                "fn main() {\n    adam_build::agent();\n}\n",
                &mut written,
            )?;
        }
        println!("Updated existing project:");
        for path in &written {
            println!(
                "  Created {}",
                path.strip_prefix(&target).unwrap_or(path).display()
            );
        }
        println!(
            "  Add `adam`, `adam-build` (build-dependencies), `schemars`, `serde` and `serde_json` to Cargo.toml, declare `[package.metadata.adam]`, and start the binary with `adam::main!();`."
        );
        return Ok(0);
    }
    write(
        &target.join("Cargo.toml"),
        &cargo_toml(&package, options.adam_path.as_deref()),
        &mut written,
    )?;
    write(
        &target.join("build.rs"),
        "fn main() {\n    adam_build::agent();\n}\n",
        &mut written,
    )?;
    write(
        &target.join("src/main.rs"),
        "adam::main!();\n",
        &mut written,
    )?;
    write(&target.join("README.md"), &readme(&app_name), &mut written)?;
    write(&target.join(".gitignore"), GITIGNORE_TEMPLATE, &mut written)?;
    write(
        &target.join("AGENTS.md"),
        &agents_md(&app_name),
        &mut written,
    )?;
    write(&target.join("CLAUDE.md"), "@AGENTS.md\n", &mut written)?;
    let git_result = adam_setup::scaffold::try_initialize_git(&target);
    println!(
        "{}",
        render_tagged_line(
            &theme,
            "init",
            Tone::Success,
            &format!(
                "created {} agent in {}",
                theme.bold(&package),
                target.display()
            )
        )
    );
    report_git_init_result(&theme, &git_result, &target);

    let interactive = !options.non_interactive && has_interactive_terminal();
    if !interactive {
        println!(
            "Next steps:\n  cd {}\n  adam build\n  adam info",
            target.display()
        );
        return Ok(0);
    }

    // Hand off to `adam dev --onboard`, exactly as eve's `runInitCommand` spawns
    // `spawnPackageManager(pm, projectPath, [...devArguments, "--onboard"])` once a fresh
    // interactive scaffold is ready: the onboarding wizard (provider login, channel setup) runs
    // inside `adam dev`'s TUI, not `adam init` itself. Re-exec the current `adam` binary rather
    // than calling into `crate::dev`/the TUI in-process, matching eve's "hand off to a child
    // process" shape.
    println!();
    let status = spawn_dev_onboard(&target);
    match status {
        Ok(status) if status.success() => Ok(0),
        Ok(status) => Err(anyhow!(
            "Development server exited unsuccessfully in {}.",
            target.display()
        )
        .context(format!("exit status: {status}"))),
        Err(error) => Err(anyhow!(error).context(format!(
            "could not start `adam dev --onboard` in {}",
            target.display()
        ))),
    }
}

/// Re-executes the current `adam` binary as `adam dev --onboard <target>` (eve's
/// `spawnPackageManager(pm, projectPath, [...devArguments, "--onboard"])`, adapted: adam has no
/// package-manager indirection, so this runs the same binary `adam init` is already running as,
/// strictly the adam binary and never a project-local script, matching eve's own comment that it
/// never runs "the project's dev script, which in an existing app may start unrelated processes."
fn spawn_dev_onboard(target: &Path) -> std::io::Result<std::process::ExitStatus> {
    let exe = std::env::current_exe()?;
    Command::new(exe)
        .arg("dev")
        .arg("--onboard")
        .arg(target)
        .status()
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
}
