//! `adam init` (`cli/commands/init.ts`, `setup/scaffold/create/project.ts`), non-interactive.
//!
//! The interactive onboarding wizard (login, provider, model, channels) lands with the setup
//! tier; this scaffold writes the base project eve's wizard would produce for its defaults.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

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
    let target = match &options.target {
        Some(target) => Path::new(&options.root).join(target),
        None => PathBuf::from(&options.root),
    };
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
    try_initialize_git(&target);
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
    println!(
        "Next steps:\n  cd {}\n  adam build\n  adam info",
        target.display()
    );
    Ok(0)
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

fn try_initialize_git(target: &Path) {
    if target.join(".git").exists() {
        return;
    }
    let inside = Command::new("git")
        .arg("rev-parse")
        .arg("--is-inside-work-tree")
        .current_dir(target)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false);
    if inside {
        return;
    }
    let _ = Command::new("git")
        .arg("init")
        .arg("-q")
        .current_dir(target)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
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
}
