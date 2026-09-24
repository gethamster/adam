//! Scaffolds a fresh adam agent crate (eve `setup/scaffold/create/project.ts`).
//!
//! eve bundles an `EvePackageContract { version, nodeEngine }` because a
//! given eve release requires a matching Node engine and the two must move
//! together. adam has nothing to bundle: the adam crate version
//! ([`crate::scaffold::version_tokens::ADAM_VERSION_TOKEN`]) and the pinned
//! Rust toolchain ([`crate::toolchain::REQUIRED_RUST_VERSION`]) both already
//! come from *this* binary's own build, so they are inherently in lockstep —
//! there is no separate contract type to resolve.
//!
//! eve's "authors a ChatGPT subscription model with the stable API" is
//! **adapted**: eve's scaffold calls a special `chatgpt(id)` JS constructor to
//! signal ChatGPT-subscription auth at codegen time. `agent.rs.jinja` always
//! emits a plain `model: "{{ model }}"` string literal for every provider;
//! ChatGPT-subscription auth is instead resolved by the model-id prefix at
//! runtime by `adam-model`'s broker (HANDOFF's "Codex token broker"), so a
//! scaffold-time special-cased constructor would be an unneeded abstraction.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use minijinja::{Environment, context};

use super::web_template::web_app_template_files;
use crate::path_exists::path_exists;
use crate::primitives::cargo::{CargoStrategy, PackageManagerStrategy};
use crate::scaffold::create_in_place::blocking_create_in_place_entries;
use crate::scaffold::distribution::adam_crate_dependency;
use crate::scaffold::files::{WriteFileOptions, write_text_file};
use crate::scaffold::update::module_files::SUPPORTED_AUTHORED_MODULE_FILE_EXTENSIONS;
use crate::scaffold::version_tokens::{
    ADAM_RUST_VERSION_TOKEN, ADAM_VERSION_TOKEN, resolve_version_token,
};
use crate::scaffold::workspace_root::{
    WorkspaceRootMutation, apply_workspace_configuration, patch_workspace_root_manifest,
};
use crate::{SetupError, SetupResult};

pub use crate::state::CURRENT_DIRECTORY_PROJECT_NAME;

const AGENT_RS_TEMPLATE: &str = include_str!("../../../templates/scaffold/create/agent.rs.jinja");
const INSTRUCTIONS_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/instructions.md.jinja");
const README_TEMPLATE: &str = include_str!("../../../templates/scaffold/create/README.md.jinja");
const AGENTS_MD_TEMPLATE: &str = include_str!("../../../templates/scaffold/create/AGENTS.md.jinja");
const CLAUDE_MD_TEMPLATE: &str = include_str!("../../../templates/scaffold/create/CLAUDE.md.jinja");
const GITIGNORE_TEMPLATE: &str = include_str!("../../../templates/scaffold/create/gitignore.jinja");
const CARGO_TOML_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/Cargo.toml.jinja");

/// Provider slug a gateway model id routes through: the segment before the
/// first `/` (e.g. `anthropic/claude-sonnet-5` -> `anthropic`). Non-slug
/// characters are dropped; an id without a usable prefix falls back to
/// `anthropic`.
pub fn model_provider_slug(model_id: &str) -> String {
    let provider: String = model_id
        .split('/')
        .next()
        .unwrap_or("")
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
        .collect();
    if provider.is_empty() {
        "anthropic".to_string()
    } else {
        provider
    }
}

/// Env var the byok scaffold reads the provider API key from, derived from
/// the model's provider slug (e.g. `anthropic/...` -> `ANTHROPIC_API_KEY`).
pub fn byok_provider_env_var(model_id: &str) -> String {
    let mut name: String = model_provider_slug(model_id)
        .to_uppercase()
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
        .collect();
    if name.chars().next().is_some_and(|ch| ch.is_ascii_digit()) {
        name.insert(0, '_');
    }
    format!("{name}_API_KEY")
}

/// Resolves adam's own scaffold-stamped version, honoring an explicit
/// override.
pub fn resolve_adam_version(overridden: Option<&str>) -> SetupResult<String> {
    resolve_version_token("adamVersion", overridden.unwrap_or(ADAM_VERSION_TOKEN))
}

/// Resolves adam's pinned Rust toolchain version.
pub fn resolve_adam_rust_version() -> SetupResult<String> {
    resolve_version_token("adamRustVersion", ADAM_RUST_VERSION_TOKEN)
}

/// The `[dependencies]`/`[build-dependencies]` TOML values for the `adam` and
/// `adam-build` crates: a git dependency pinned to this release's tag by
/// default, or a `{ path = ... }` table when `--adam-path` points scaffolded
/// crates at a local adam checkout instead (used by xtask's e2e fixtures and
/// local development). See [`crate::scaffold::distribution`].
pub(super) fn adam_dependency_values(
    adam_version: &str,
    adam_path: Option<&str>,
) -> (String, String) {
    (
        adam_crate_dependency("adam", adam_version, adam_path),
        adam_crate_dependency("adam-build", adam_version, adam_path),
    )
}

/// The scaffold's `[dependencies]` besides `adam` itself, as `(name, TOML
/// value)` pairs mirroring `templates/scaffold/create/Cargo.toml.jinja`
/// (eve's `ai`/`zod`/`@vercel/connect` runtime dependencies: crates the
/// `adam::agent!`/tool macros expand against). Adding an agent to an existing
/// crate adds whichever of these it does not already declare.
pub(super) const SCAFFOLD_RUNTIME_DEPENDENCIES: &[(&str, &str)] = &[
    ("anyhow", "\"1\""),
    (
        "schemars",
        "{ version = \"1\", features = [\"preserve_order\"] }",
    ),
    ("serde", "{ version = \"1\", features = [\"derive\"] }"),
    (
        "serde_json",
        "{ version = \"1\", features = [\"preserve_order\", \"raw_value\"] }",
    ),
];

/// The scaffold's `build.rs`: links the authored `agent/` tree into the crate.
pub(super) const BUILD_RS: &str = "fn main() {\n    adam_build::agent();\n}\n";

/// The scaffold's `src/main.rs`: the adam binary entry point.
pub(super) const MAIN_RS: &str = "adam::main!();\n";

/// Template inputs shared by every rendered file.
struct TemplateContext {
    app_name: String,
    model: String,
    reasoning: Option<String>,
    adam_version: String,
    rust_version: String,
    /// Additive local-checkout override (`--adam-path`): when set, generated
    /// manifests depend on `{{ adam_path }}/crates/adam` (and `adam-build`)
    /// by path instead of by version. Not part of eve's contract (eve has no
    /// local-checkout override for its own package), but xtask's e2e
    /// fixtures and local development both need scaffolded crates to build
    /// against this checkout rather than a published `adam` crate.
    adam_path: Option<String>,
}

fn render_agent_rs(
    env: &Environment<'_>,
    ctx: &TemplateContext,
    byok: bool,
) -> SetupResult<String> {
    env.get_template("agent.rs")
        .and_then(|template| {
            template.render(context! {
                model => ctx.model,
                reasoning => ctx.reasoning,
                byok => byok,
                byok_provider => model_provider_slug(&ctx.model),
                byok_env_var => byok_provider_env_var(&ctx.model),
            })
        })
        .map(ensure_trailing_newline)
        .map_err(|error| SetupError::message(format!("render agent.rs: {error}")))
}

/// minijinja drops the template source's own trailing newline (Jinja2's
/// `keep_trailing_newline=False` default); eve's scaffold writes files that
/// end in one, so restore it.
fn ensure_trailing_newline(mut rendered: String) -> String {
    if !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    rendered
}

fn render(env: &Environment<'_>, template: &str, ctx: &minijinja::Value) -> SetupResult<String> {
    env.get_template(template)
        .and_then(|tmpl| tmpl.render(ctx))
        .map(ensure_trailing_newline)
        .map_err(|error| SetupError::message(format!("render {template}: {error}")))
}

/// The files that define the agent itself (`agent/agent.rs`,
/// `agent/instructions.md`). adam's framework already defaults `channels/eve`
/// (`crates/adam/src/channels.rs`), so unlike eve's `agentTemplateFiles` this
/// omits a scaffolded channel file — there is nothing to override for the
/// base scaffold.
pub fn agent_template_files(
    model: &str,
    reasoning: Option<&str>,
    byok_provider: bool,
) -> SetupResult<BTreeMap<String, String>> {
    let mut env = Environment::new();
    env.add_template("agent.rs", AGENT_RS_TEMPLATE)
        .map_err(|error| SetupError::message(error.to_string()))?;
    let ctx = TemplateContext {
        app_name: String::new(),
        model: model.to_string(),
        reasoning: reasoning.map(str::to_string),
        adam_version: String::new(),
        adam_path: None,
        rust_version: String::new(),
    };
    Ok(BTreeMap::from([
        (
            "agent/agent.rs".to_string(),
            render_agent_rs(&env, &ctx, byok_provider)?,
        ),
        (
            "agent/instructions.md".to_string(),
            INSTRUCTIONS_TEMPLATE.to_string(),
        ),
    ]))
}

fn build_environment() -> SetupResult<Environment<'static>> {
    let mut env = Environment::new();
    for (name, source) in [
        ("agent.rs", AGENT_RS_TEMPLATE),
        ("README.md", README_TEMPLATE),
        ("AGENTS.md", AGENTS_MD_TEMPLATE),
        ("CLAUDE.md", CLAUDE_MD_TEMPLATE),
        (".gitignore", GITIGNORE_TEMPLATE),
        ("Cargo.toml", CARGO_TOML_TEMPLATE),
    ] {
        env.add_template(name, source)
            .map_err(|error| SetupError::message(format!("{name}: {error}")))?;
    }
    Ok(env)
}

fn template_files(
    env: &Environment<'_>,
    ctx: &TemplateContext,
    byok_provider: bool,
    root_only: bool,
) -> SetupResult<Vec<(String, String)>> {
    let mut files = vec![
        (
            "agent/agent.rs".to_string(),
            render_agent_rs(env, ctx, byok_provider)?,
        ),
        (
            "agent/instructions.md".to_string(),
            INSTRUCTIONS_TEMPLATE.to_string(),
        ),
        (
            "README.md".to_string(),
            render(env, "README.md", &context! { app_name => ctx.app_name })?,
        ),
        ("AGENTS.md".to_string(), AGENTS_MD_TEMPLATE.to_string()),
        ("CLAUDE.md".to_string(), CLAUDE_MD_TEMPLATE.to_string()),
        (".gitignore".to_string(), GITIGNORE_TEMPLATE.to_string()),
        // The crate's entry points: eve's scaffold ships a runnable package; adam's is a cargo
        // binary whose build script links the authored agent tree.
        ("build.rs".to_string(), BUILD_RS.to_string()),
        ("src/main.rs".to_string(), MAIN_RS.to_string()),
        (
            "Cargo.toml".to_string(),
            render(env, "Cargo.toml", &{
                let (adam_dependency, adam_build_dependency) =
                    adam_dependency_values(&ctx.adam_version, ctx.adam_path.as_deref());
                context! {
                    app_name => ctx.app_name,
                    adam_dependency => adam_dependency,
                    adam_build_dependency => adam_build_dependency,
                    root_only => root_only,
                    rust_version => ctx.rust_version,
                }
            })?,
        ),
    ];
    // The package manager's own project files (e.g. `rust-toolchain.toml`, pinning the
    // toolchain a scaffolded deployment artifact was generated against — see `toolchain.rs`'s
    // module doc). Cargo is adam's only strategy today, but this stays a lookup, not a direct
    // `CargoStrategy` literal, so a project scaffolded under a future strategy still gets its
    // manager-owned files the same way.
    files.extend(CargoStrategy.scaffold_files());
    Ok(files)
}

async fn assert_can_create_in_place(
    target_root: &Path,
    overwrite_existing: bool,
) -> SetupResult<()> {
    if !path_exists(target_root).await {
        return Ok(());
    }
    let mut entries = match tokio::fs::read_dir(target_root).await {
        Ok(reader) => reader,
        Err(error) => {
            return Err(SetupError::io(
                format!("read {}", target_root.display()),
                error,
            ));
        }
    };
    let mut names = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| SetupError::io(format!("read {}", target_root.display()), error))?
    {
        names.push(entry.file_name().to_string_lossy().into_owned());
    }
    let blocking = blocking_create_in_place_entries(&names);
    if !blocking.is_empty() && !overwrite_existing {
        let mut sorted = blocking;
        sorted.sort();
        let visible = sorted
            .iter()
            .take(5)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let suffix = if sorted.len() > 5 {
            format!(", and {} more", sorted.len() - 5)
        } else {
            String::new()
        };
        return Err(SetupError::message(format!(
            "Cannot create project in current directory because it is not empty. Found: {visible}{suffix}. Use an empty directory."
        )));
    }
    Ok(())
}

/// Options for [`scaffold_base_project`].
pub struct ScaffoldBaseProjectOptions<'a> {
    pub project_name: &'a str,
    pub model: &'a str,
    pub reasoning: Option<&'a str>,
    pub target_directory: Option<&'a Path>,
    pub overwrite_existing: bool,
    pub on_overwrite_file: Option<&'a mut dyn FnMut(&Path)>,
    pub adam_version: Option<&'a str>,
    /// Local adam checkout root (`--adam-path`): when set, the generated
    /// `Cargo.toml` depends on `adam`/`adam-build` by path under this root
    /// instead of by version, so a scaffolded fixture builds against this
    /// checkout. Additive: `None` keeps the default version dependency.
    pub adam_path: Option<&'a str>,
    /// Final project path used to discover ancestor workspaces. Differs from
    /// the write target only when the caller stages a scaffold before moving
    /// it into place.
    pub workspace_probe_directory: Option<&'a Path>,
    pub workspace_root_mutations: Option<&'a mut Vec<WorkspaceRootMutation>>,
    /// Scaffold an inline provider `byok` block in `agent.rs` that reads the
    /// provider key from the process environment instead of the model
    /// gateway.
    pub byok_provider: bool,
    /// Also scaffold the minimal Rust/WASM Web Chat client crate under
    /// `web/`.
    pub with_web_chat: bool,
}

/// Scaffolds a fresh adam agent crate at `target_directory/project_name` (or
/// in place, for [`CURRENT_DIRECTORY_PROJECT_NAME`]).
pub async fn scaffold_base_project(
    options: ScaffoldBaseProjectOptions<'_>,
) -> SetupResult<PathBuf> {
    let base = match options.target_directory {
        Some(dir) => dir.to_path_buf(),
        None => std::env::current_dir()
            .map_err(|error| SetupError::io("read current directory", error))?,
    };
    let target_root = std::path::absolute(base.join(options.project_name))
        .map_err(|error| SetupError::io("resolve target directory", error))?;
    let create_in_place = options.project_name == CURRENT_DIRECTORY_PROJECT_NAME;

    let workspace_probe_root = options
        .workspace_probe_directory
        .map(Path::to_path_buf)
        .unwrap_or_else(|| target_root.clone());
    // Not `is_workspace_member` (which only asks whether an ancestor workspace's *existing*
    // `members` glob already claims this path): `apply_workspace_configuration` below
    // unconditionally patches any ancestor workspace it finds to add one that does, so by the
    // time this Cargo.toml is on disk it will always be a member of one whenever it has an
    // ancestor workspace at all. `root_only`'s `rust-version` decision needs that eventual
    // state, not the pre-scaffold one, or a project under an ancestor workspace whose globs
    // simply hadn't caught up yet would wrongly get a root-only `rust-version`.
    let workspace_member = crate::primitives::cargo::has_ancestor_workspace(&workspace_probe_root);

    if create_in_place {
        assert_can_create_in_place(&target_root, options.overwrite_existing).await?;
    } else if path_exists(&target_root).await {
        return Err(SetupError::message(format!(
            "Cannot create project because \"{}\" already exists.",
            target_root.display()
        )));
    }

    let ctx = TemplateContext {
        app_name: target_root
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default(),
        model: options.model.to_string(),
        reasoning: options.reasoning.map(str::to_string),
        adam_version: resolve_adam_version(options.adam_version)?,
        adam_path: options.adam_path.map(str::to_string),
        rust_version: resolve_adam_rust_version()?,
    };

    tokio::fs::create_dir_all(&target_root)
        .await
        .map_err(|error| SetupError::io(format!("create {}", target_root.display()), error))?;

    let env = build_environment()?;
    let mut on_overwrite_file = options.on_overwrite_file;
    for (relative_path, content) in
        template_files(&env, &ctx, options.byok_provider, !workspace_member)?
    {
        let file_path = target_root.join(&relative_path);
        let existed = path_exists(&file_path).await;
        write_text_file(
            &file_path,
            &content,
            WriteFileOptions {
                force: create_in_place && options.overwrite_existing,
            },
        )
        .await?;
        if existed && let Some(callback) = on_overwrite_file.as_deref_mut() {
            callback(&file_path);
        }
    }

    if options.with_web_chat {
        for (relative_path, content) in
            web_app_template_files(&ctx.app_name, &ctx.adam_version, ctx.adam_path.as_deref())?
        {
            let file_path = target_root.join(&relative_path);
            let existed = path_exists(&file_path).await;
            write_text_file(
                &file_path,
                &content,
                WriteFileOptions {
                    force: create_in_place && options.overwrite_existing,
                },
            )
            .await?;
            if existed && let Some(callback) = on_overwrite_file.as_deref_mut() {
                callback(&file_path);
            }
        }
    }

    apply_workspace_configuration(
        &target_root,
        Some(&workspace_probe_root),
        options.workspace_root_mutations,
    )
    .await?;
    let _ = patch_workspace_root_manifest(&workspace_probe_root, Some(&ctx.rust_version)).await?;

    Ok(target_root)
}

/// Whether `project_root` already has an authored `agent/agent.rs`
/// (eve `isEveProject`).
pub async fn is_adam_project(project_root: &Path) -> bool {
    for extension in SUPPORTED_AUTHORED_MODULE_FILE_EXTENSIONS {
        if path_exists(project_root.join("agent").join(format!("agent{extension}"))).await {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_dependencies_mirror_the_cargo_template() {
        for (name, value) in SCAFFOLD_RUNTIME_DEPENDENCIES {
            assert!(
                CARGO_TOML_TEMPLATE.contains(&format!("{name} = {value}\n")),
                "{name} drifted from Cargo.toml.jinja"
            );
        }
    }

    /// eve: "derives the provider slug from the model id prefix"
    #[test]
    fn model_provider_slug_takes_the_prefix() {
        assert_eq!(
            model_provider_slug("anthropic/claude-sonnet-5"),
            "anthropic"
        );
        assert_eq!(model_provider_slug("no-slash-model"), "no-slash-model");
        assert_eq!(model_provider_slug(""), "anthropic");
    }

    /// eve: "falls back to anthropic for an id without a provider prefix"
    #[test]
    fn model_provider_slug_falls_back_without_a_prefix() {
        assert_eq!(model_provider_slug(""), "anthropic");
        assert_eq!(model_provider_slug("/model-only"), "anthropic");
    }

    /// eve: "derives the env var name, uppercased with non-alphanumerics folded"
    #[test]
    fn byok_env_var_uppercases_and_suffixes() {
        assert_eq!(
            byok_provider_env_var("anthropic/claude"),
            "ANTHROPIC_API_KEY"
        );
        assert_eq!(
            byok_provider_env_var("my-provider/x"),
            "MY_PROVIDER_API_KEY"
        );
        assert_eq!(
            byok_provider_env_var("meta.llama/model"),
            "META_LLAMA_API_KEY"
        );
    }

    #[test]
    fn byok_env_var_prefixes_a_leading_digit() {
        assert_eq!(byok_provider_env_var("9x/model"), "_9X_API_KEY");
    }

    /// eve: "keeps generated source valid for hostile provider prefixes"
    #[test]
    fn stays_source_safe_for_hostile_provider_prefixes() {
        assert_eq!(model_provider_slug("we\"ird lab/model"), "weirdlab");
        assert_eq!(byok_provider_env_var("01ai/model"), "_01AI_API_KEY");
    }

    #[tokio::test]
    async fn scaffolds_a_fresh_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target_root = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: "my-agent",
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.2.3"),
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: false,
        })
        .await
        .expect("scaffold");

        assert!(target_root.join("agent/agent.rs").exists());
        assert!(target_root.join("agent/instructions.md").exists());
        assert!(target_root.join("Cargo.toml").exists());
        assert!(target_root.join("README.md").exists());
        assert!(target_root.join("rust-toolchain.toml").exists());
        let cargo_toml = std::fs::read_to_string(target_root.join("Cargo.toml")).expect("read");
        assert!(
            cargo_toml.contains(
                "adam = { git = \"https://github.com/gethamster/adam\", tag = \"v1.2.3\" }"
            )
        );
        assert!(cargo_toml.contains(
            "adam-build = { git = \"https://github.com/gethamster/adam\", tag = \"v1.2.3\" }"
        ));
        assert!(cargo_toml.contains("name = \"my-agent\""));
        assert!(is_adam_project(&target_root).await);
    }

    #[tokio::test]
    async fn depends_on_this_releases_git_tag_by_default() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target_root = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: "tagged-agent",
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: None,
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: true,
        })
        .await
        .expect("scaffold");
        let tag = format!("v{}", env!("CARGO_PKG_VERSION"));
        let manifest: toml::Table = std::fs::read_to_string(target_root.join("Cargo.toml"))
            .expect("read")
            .parse()
            .expect("toml");
        for (table, name) in [
            ("dependencies", "adam"),
            ("build-dependencies", "adam-build"),
        ] {
            let dependency = &manifest[table][name];
            assert_eq!(
                dependency["git"].as_str(),
                Some("https://github.com/gethamster/adam"),
                "{name}"
            );
            assert_eq!(dependency["tag"].as_str(), Some(tag.as_str()), "{name}");
            assert!(dependency.get("path").is_none(), "{name}");
            assert!(dependency.get("version").is_none(), "{name}");
        }
        let web: toml::Table = std::fs::read_to_string(target_root.join("web/Cargo.toml"))
            .expect("read web")
            .parse()
            .expect("web toml");
        assert_eq!(
            web["dependencies"]["adam-client"]["tag"].as_str(),
            Some(tag.as_str())
        );
    }

    #[tokio::test]
    async fn refuses_an_existing_target_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("my-agent")).expect("mkdir");
        let error = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: "my-agent",
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: false,
        })
        .await
        .expect_err("refused");
        assert!(error.to_string().contains("already exists"));
    }

    #[tokio::test]
    async fn scaffolds_a_byok_agent_with_the_provider_env_var() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target_root = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: "my-agent",
            model: "openai/gpt-5",
            reasoning: Some("medium"),
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: true,
            with_web_chat: false,
        })
        .await
        .expect("scaffold");
        let agent_rs = std::fs::read_to_string(target_root.join("agent/agent.rs")).expect("read");
        assert!(agent_rs.contains("OPENAI_API_KEY"));
        assert!(agent_rs.contains("reasoning: \"medium\""));
    }

    #[tokio::test]
    async fn refuses_a_non_empty_current_directory_without_overwrite() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("README.md"), "hi").expect("seed");
        let error = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: CURRENT_DIRECTORY_PROJECT_NAME,
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: false,
        })
        .await
        .expect_err("refused");
        assert!(error.to_string().contains("is not empty"));
    }

    #[tokio::test]
    async fn scaffolds_in_place_over_harmless_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join(".git")).expect("mkdir");
        let target_root = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: CURRENT_DIRECTORY_PROJECT_NAME,
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: false,
        })
        .await
        .expect("scaffold");
        assert!(target_root.join("Cargo.toml").exists());
    }

    #[tokio::test]
    async fn scaffolds_the_web_chat_client_when_requested() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target_root = scaffold_base_project(ScaffoldBaseProjectOptions {
            project_name: "my-agent",
            model: "anthropic/claude-sonnet-5",
            reasoning: None,
            target_directory: Some(dir.path()),
            overwrite_existing: false,
            on_overwrite_file: None,
            adam_version: Some("1.0.0"),
            adam_path: None,
            workspace_probe_directory: None,
            workspace_root_mutations: None,
            byok_provider: false,
            with_web_chat: true,
        })
        .await
        .expect("scaffold");
        assert!(target_root.join("web/Cargo.toml").exists());
        assert!(target_root.join("web/src/lib.rs").exists());
        assert!(target_root.join("web/index.html").exists());
    }
}
