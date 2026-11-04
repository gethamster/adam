//! Build-script support for adam crates.
//!
//! An agent crate's `build.rs` calls [`agent`]; an extension crate's calls [`extension`]. Both run
//! `adam-discover` over the authored tree (pure filesystem scanning, no authored code executes)
//! and generate a Rust source file into `OUT_DIR`:
//!
//! - `adam_modules.rs` (agents): a `#[path]` module tree for every slot file plus
//!   `static ADAM_MANIFEST: adam::LinkedManifest` with markdown, skill packages and the sandbox
//!   workspace embedded via `include_str!`/`include_bytes!`. `adam::main!()` includes it.
//!   In an `agents/` workspace root (`agents/<name>/agent`, one package for every agent) the
//!   file instead holds one `__adam_agent_<name>` module per member, each with its own
//!   `ADAM_MANIFEST`, plus the `ADAM_WORKSPACE_AGENTS` table the binary selects from.
//! - `adam_evals_modules.rs` (eval packages, via [`evals`]): a `#[path]` module per
//!   `evals/**/*.eval.rs` plus the `ADAM_EVAL_FILES` id table and the `evals.config.rs`
//!   accessor.
//! - `adam_extension.rs` (extensions): the same tree plus `pub static PACKAGE: adam::ExtensionPackage`,
//!   included by `adam::extension!()`. The build script also publishes `cargo:root=<crate dir>`
//!   and `cargo:crate=<crate name>` (the crate must declare a `links` key) so consuming agents can
//!   resolve `extensions/<ns>.rs` mounts.
//!
//! Discovery diagnostics surface as `cargo:warning=` lines; errors fail the build with eve's
//! wording.

mod codegen;
mod evals;
mod idents;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use adam_discover::DiscoverContext;
use adam_discover::diagnostics::{DiscoverDiagnostic, DiscoverDiagnosticSeverity};
use adam_discover::discover_agent::{DiscoverAgentInput, DiscoverRole, discover_agent};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::package_manifest::PackageManifest;
use adam_discover::project::resolve_discovery_project;
use adam_discover::project_context::{AgentWorkspace, ProjectContext, find_project_context};
use adam_discover::project_source::DiskProjectSource;

pub use codegen::{
    GeneratedSource, WorkspaceMemberSource, generate_agent_source, generate_extension_source,
    generate_workspace_source,
};
pub use evals::{GeneratedEvals, evals, evals_with, generate_evals_source};

/// Options for [`agent_with`] / [`extension_with`].
#[derive(Clone, Debug, Default)]
pub struct BuildOptions {
    /// The crate directory; defaults to `CARGO_MANIFEST_DIR`.
    pub manifest_dir: Option<PathBuf>,
    /// Where to write the generated source; defaults to `OUT_DIR`.
    pub out_dir: Option<PathBuf>,
    /// Extension packages (crate identifier → package root) in addition to the ones published
    /// by dependency build scripts.
    pub packages: BTreeMap<String, String>,
    /// Suppress `cargo:` directives (for tests outside a build script).
    pub quiet: bool,
}

#[derive(Debug)]
pub struct BuildError(pub String);

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BuildError {}

/// Links the agent crate under `CARGO_MANIFEST_DIR`. Panics with the discovery report on failure
/// so cargo prints it.
pub fn agent() {
    if let Err(error) = agent_with(BuildOptions::default()) {
        panic!("{error}");
    }
}

/// Links the extension crate under `CARGO_MANIFEST_DIR`.
pub fn extension() {
    if let Err(error) = extension_with(BuildOptions::default()) {
        panic!("{error}");
    }
}

fn env_path(name: &str) -> Result<PathBuf, BuildError> {
    std::env::var_os(name).map(PathBuf::from).ok_or_else(|| {
        BuildError(format!(
            "{name} is not set; call adam_build from a build script"
        ))
    })
}

/// Extension packages published by dependency build scripts (`cargo:root=` + `cargo:crate=`).
pub fn dependency_packages() -> BTreeMap<String, String> {
    let mut packages = BTreeMap::new();
    let vars: Vec<(String, String)> = std::env::vars().collect();
    for (name, value) in &vars {
        let Some(links) = name
            .strip_prefix("DEP_")
            .and_then(|rest| rest.strip_suffix("_ROOT"))
        else {
            continue;
        };
        let crate_name = vars
            .iter()
            .find(|(candidate, _)| candidate.as_str() == format!("DEP_{links}_CRATE"))
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| links.to_ascii_lowercase());
        packages.insert(crate_name.replace('-', "_"), value.clone());
        packages.insert(crate_name.clone(), value.clone());
    }
    packages
}

/// `dir` with its symlinks resolved, so the roots linked into the binary are the same canonical
/// paths the in-binary discovery resolves to however the project is reached (macOS temp dirs sit
/// behind `/var` -> `/private/var`). Falls back to `dir` when it cannot be resolved.
fn canonical_dir(dir: PathBuf) -> PathBuf {
    std::fs::canonicalize(&dir).unwrap_or(dir)
}

fn emit(quiet: bool, line: &str) {
    if !quiet {
        println!("{line}");
    }
}

/// The manifest a build script watches. Cargo reruns a script on every build while a watched
/// path is missing, so a definition directory without its own `Cargo.toml` (an agent built with
/// `BuildOptions::manifest_dir`) watches the directory instead, which still notices one appear.
fn watched_manifest(manifest_dir: &Path) -> PathBuf {
    let manifest = manifest_dir.join("Cargo.toml");
    if manifest.is_file() {
        manifest
    } else {
        manifest_dir.to_path_buf()
    }
}

/// Runs discovery and writes `adam_modules.rs`.
pub fn agent_with(options: BuildOptions) -> Result<GeneratedSource, BuildError> {
    let manifest_dir = canonical_dir(match &options.manifest_dir {
        Some(dir) => dir.clone(),
        None => env_path("CARGO_MANIFEST_DIR")?,
    });
    let out_dir = match &options.out_dir {
        Some(dir) => dir.clone(),
        None => env_path("OUT_DIR")?,
    };
    let mut packages = dependency_packages();
    packages.extend(options.packages.clone());
    let grammar = ModuleGrammar::rust_with_packages(packages.clone());
    let source = DiskProjectSource;
    let cx = DiscoverContext::new(&source, &grammar);
    let start = manifest_dir.to_string_lossy().into_owned();
    if let Some(ProjectContext::Workspace { workspace, .. }) =
        find_project_context(cx, &start).map_err(|error| BuildError(error.to_string()))?
    {
        return agent_workspace(
            &workspace,
            &manifest_dir,
            &out_dir,
            &packages,
            options.quiet,
        );
    }
    let project =
        resolve_discovery_project(cx, &start).map_err(|error| BuildError(error.to_string()))?;
    let result = discover_agent(
        DiscoverAgentInput::new(&project.agent_root, &project.app_root)
            .source(&source)
            .grammar(&grammar)
            .role(DiscoverRole::Agent),
    )
    .map_err(|error| BuildError(error.to_string()))?;
    report_diagnostics(&result.diagnostics, options.quiet)?;
    let generated = generate_agent_source(&result.manifest, &packages).map_err(BuildError)?;
    let target = out_dir.join("adam_modules.rs");
    std::fs::write(&target, &generated.source)
        .map_err(|error| BuildError(format!("cannot write {}: {error}", target.display())))?;
    emit(
        options.quiet,
        &format!("cargo:rerun-if-changed={}", project.agent_root),
    );
    emit(
        options.quiet,
        &format!(
            "cargo:rerun-if-changed={}",
            watched_manifest(&manifest_dir).display()
        ),
    );
    for root in packages.values() {
        emit(options.quiet, &format!("cargo:rerun-if-changed={root}"));
    }
    for path in &generated.watched_paths {
        emit(options.quiet, &format!("cargo:rerun-if-changed={path}"));
    }
    Ok(generated)
}

/// Links every member of an `agents/` workspace (eve `internal/project-context.ts`
/// `resolveWorkspace`: `agents/<name>/` directories holding an `agent/` and no package manifest of
/// their own) into one binary. Each member gets its own module (`__adam_agent_<name>`) with its
/// own `ADAM_MANIFEST`; `ADAM_WORKSPACE_AGENTS` lists them and the binary picks one per run by
/// `--agent <name>` or by the app root it is pointed at (`adam::entry::main_workspace`).
fn agent_workspace(
    workspace: &AgentWorkspace,
    manifest_dir: &Path,
    out_dir: &Path,
    packages: &BTreeMap<String, String>,
    quiet: bool,
) -> Result<GeneratedSource, BuildError> {
    if workspace.members.is_empty() {
        return Err(BuildError(format!(
            "The agents/ workspace at {} has no agents. Add one with `adam init <name>`.",
            workspace.root
        )));
    }
    let grammar = ModuleGrammar::rust_with_packages(packages.clone());
    let source = DiskProjectSource;
    let cx = DiscoverContext::new(&source, &grammar);
    let mut members = Vec::new();
    let mut agent_roots = Vec::new();
    for member in &workspace.members {
        let project = resolve_discovery_project(cx, &member.app_root)
            .map_err(|error| BuildError(error.to_string()))?;
        let result = discover_agent(
            DiscoverAgentInput::new(&project.agent_root, &project.app_root)
                .source(&source)
                .grammar(&grammar)
                .role(DiscoverRole::Agent),
        )
        .map_err(|error| BuildError(error.to_string()))?;
        report_diagnostics(&result.diagnostics, quiet)?;
        members.push(WorkspaceMemberSource {
            name: member.name.clone(),
            app_root: member.app_root.clone(),
            manifest: result.manifest,
        });
        agent_roots.push(project.agent_root);
    }
    let generated = generate_workspace_source(&members, packages).map_err(BuildError)?;
    let target = out_dir.join("adam_modules.rs");
    std::fs::write(&target, &generated.source)
        .map_err(|error| BuildError(format!("cannot write {}: {error}", target.display())))?;
    // Adding or removing an `agents/<name>/` directory changes the member list.
    emit(
        quiet,
        &format!(
            "cargo:rerun-if-changed={}",
            manifest_dir.join("agents").display()
        ),
    );
    for root in &agent_roots {
        emit(quiet, &format!("cargo:rerun-if-changed={root}"));
    }
    emit(
        quiet,
        &format!(
            "cargo:rerun-if-changed={}",
            watched_manifest(manifest_dir).display()
        ),
    );
    for root in packages.values() {
        emit(quiet, &format!("cargo:rerun-if-changed={root}"));
    }
    for path in &generated.watched_paths {
        emit(quiet, &format!("cargo:rerun-if-changed={path}"));
    }
    Ok(generated)
}

/// Runs discovery over the extension's source root and writes `adam_extension.rs`.
pub fn extension_with(options: BuildOptions) -> Result<GeneratedSource, BuildError> {
    let manifest_dir = canonical_dir(match &options.manifest_dir {
        Some(dir) => dir.clone(),
        None => env_path("CARGO_MANIFEST_DIR")?,
    });
    let out_dir = match &options.out_dir {
        Some(dir) => dir.clone(),
        None => env_path("OUT_DIR")?,
    };
    let grammar = ModuleGrammar::rust_with_packages(options.packages.clone());
    let cargo_toml = std::fs::read_to_string(manifest_dir.join("Cargo.toml"))
        .map_err(|error| BuildError(format!("cannot read Cargo.toml: {error}")))?;
    let package = PackageManifest::parse(&grammar, &cargo_toml).map_err(BuildError)?;
    let package_name = package
        .name()
        .ok_or_else(|| BuildError("Cargo.toml has no [package] name".into()))?
        .to_string();
    let roots = package.extension_roots().ok_or_else(|| {
        BuildError(
            "extension crates declare their roots under [package.metadata.adam.extension] (source = \"agent\", dist = \"dist\")".into(),
        )
    })?;
    // Consuming agents always resolve a mounted extension's module root through
    // `adam_discover::extensions::locate_extension_mount`'s `dist_root` (matching eve, which
    // consumes a transpiled/bundled `dist`; see the 13 `adam-discover` `agent_integration` tests
    // that pin this). So this crate's own build script must register its `LinkedLoader` modules
    // (the `#[path = ...]` embeds `generate_extension_source` below produces) under that same
    // `dist` root, not the optional `source` authoring root — otherwise the two paths disagree and
    // `adam::link::LinkedLoader::load` fails with "is not linked into this binary" the moment a
    // consuming agent's compiled manifest looks up a module by its (dist-rooted) source id.
    let source_root = manifest_dir.join(&roots.dist);
    let source = DiskProjectSource;
    let source_root_text = source_root.to_string_lossy().into_owned();
    let manifest_dir_text = manifest_dir.to_string_lossy().into_owned();
    let result = discover_agent(
        DiscoverAgentInput::new(&source_root_text, &manifest_dir_text)
            .source(&source)
            .grammar(&grammar)
            .role(DiscoverRole::Extension),
    )
    .map_err(|error| BuildError(error.to_string()))?;
    report_diagnostics(&result.diagnostics, options.quiet)?;
    let config_schema = read_optional(&manifest_dir.join("adam-extension.schema.json"));
    let generated =
        generate_extension_source(&result.manifest, &package_name, config_schema.as_deref())
            .map_err(BuildError)?;
    let target = out_dir.join("adam_extension.rs");
    std::fs::write(&target, &generated.source)
        .map_err(|error| BuildError(format!("cannot write {}: {error}", target.display())))?;
    emit(
        options.quiet,
        &format!("cargo:rerun-if-changed={}", source_root.display()),
    );
    emit(
        options.quiet,
        &format!(
            "cargo:rerun-if-changed={}",
            watched_manifest(&manifest_dir).display()
        ),
    );
    emit(
        options.quiet,
        &format!("cargo:root={}", manifest_dir.display()),
    );
    emit(options.quiet, &format!("cargo:crate={package_name}"));
    Ok(generated)
}

fn read_optional(path: &Path) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

fn report_diagnostics(diagnostics: &[DiscoverDiagnostic], quiet: bool) -> Result<(), BuildError> {
    let errors: Vec<&DiscoverDiagnostic> = diagnostics
        .iter()
        .filter(|d| d.severity == DiscoverDiagnosticSeverity::Error)
        .collect();
    let warnings = diagnostics
        .iter()
        .filter(|d| d.severity == DiscoverDiagnosticSeverity::Warning)
        .count();
    for warning in diagnostics
        .iter()
        .filter(|d| d.severity == DiscoverDiagnosticSeverity::Warning)
    {
        emit(
            quiet,
            &format!("cargo:warning=[{}] {}", warning.code, warning.message),
        );
    }
    if errors.is_empty() {
        return Ok(());
    }
    let mut lines = vec![format!(
        "Discovery failed with {} error(s) and {} warning(s).",
        errors.len(),
        warnings
    )];
    lines.push("Discovery diagnostics:".to_string());
    for diagnostic in diagnostics {
        let severity = match diagnostic.severity {
            DiscoverDiagnosticSeverity::Error => "Error",
            DiscoverDiagnosticSeverity::Warning => "Warning",
        };
        lines.push(format!("- {severity}: {}", diagnostic.message));
        lines.push(format!("  source: {}", diagnostic.source_path));
    }
    Err(BuildError(lines.join("\n")))
}

#[cfg(test)]
mod workspace_tests {
    //! `agents/` workspace linking (eve `internal/project-context.ts` workspace discovery, which
    //! eve's `build-agent-workspace` builds every member of).

    use super::*;

    const MANIFEST: &str = "[package]\nname = \"ops\"\nversion = \"0.0.0\"\n\n[package.metadata.adam]\n\n[dependencies]\nadam = \"0\"\n";

    fn project(name: &str, members: &[&str]) -> PathBuf {
        let root = std::env::temp_dir().join(format!("adam-build-workspace-{name}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("agents")).unwrap();
        std::fs::write(root.join("Cargo.toml"), MANIFEST).unwrap();
        for member in members {
            let agent = root.join("agents").join(member).join("agent");
            std::fs::create_dir_all(&agent).unwrap();
            std::fs::write(agent.join("instructions.md"), "Help.\n").unwrap();
        }
        root
    }

    fn build(root: &Path) -> Result<GeneratedSource, BuildError> {
        agent_with(BuildOptions {
            manifest_dir: Some(root.to_path_buf()),
            out_dir: Some(root.to_path_buf()),
            quiet: true,
            ..Default::default()
        })
    }

    #[test]
    fn a_workspace_root_links_every_member_under_its_own_module() {
        let root = project("members", &["support", "research"]);
        let source = build(&root).unwrap().source;
        // Members are sorted by name, like eve's `resolveWorkspace`.
        let research = source.find("pub mod __adam_agent_0_research {").unwrap();
        let support = source.find("pub mod __adam_agent_1_support {").unwrap();
        assert!(research < support);
        assert_eq!(source.matches("pub static ADAM_MANIFEST").count(), 2);
        assert!(
            source.contains(
                "pub static ADAM_WORKSPACE_AGENTS: &[::adam::entry::LinkedWorkspaceAgent]"
            )
        );
        assert!(source.contains("name: \"research\""));
        assert!(source.contains("manifest: &__adam_agent_1_support::ADAM_MANIFEST"));
        assert!(source.contains("::adam::entry::main_workspace(ADAM_WORKSPACE_AGENTS)"));
        assert_eq!(source.matches("fn __adam_main()").count(), 1);
        assert!(
            std::fs::read_to_string(root.join("adam_modules.rs"))
                .unwrap()
                .contains("__adam_agent_0_research")
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_workspace_without_agents_names_the_command_that_adds_one() {
        let root = project("empty", &[]);
        let error = build(&root).unwrap_err().to_string();
        assert!(
            error.ends_with("has no agents. Add one with `adam init <name>`."),
            "{error}"
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_single_agent_crate_keeps_its_root_manifest() {
        let root = project("single", &[]);
        std::fs::remove_dir_all(root.join("agents")).unwrap();
        std::fs::create_dir_all(root.join("agent")).unwrap();
        std::fs::write(root.join("agent/instructions.md"), "Help.\n").unwrap();
        let source = build(&root).unwrap().source;
        assert!(!source.contains("ADAM_WORKSPACE_AGENTS"));
        assert!(source.contains("::adam::entry::main(&ADAM_MANIFEST)"));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_member_naming_the_single_agent_module_root_gets_a_compile_error_with_its_real_path() {
        let root = project("crate-root-path", &["alpha"]);
        let lib = root.join("agents/alpha/agent/lib");
        std::fs::create_dir_all(&lib).unwrap();
        std::fs::write(lib.join("marker.rs"), "pub const MARKER: &str = \"m\";\n").unwrap();
        std::fs::write(
            lib.join("reader.rs"),
            "//! Reads `crate::__adam_modules::lib::marker` (a comment is fine).\npub fn read() -> &'static str {\n    crate::__adam_modules::lib::marker::MARKER\n}\n",
        )
        .unwrap();
        let source = build(&root).unwrap().source;
        assert_eq!(source.matches("::core::compile_error!(").count(), 1);
        assert!(source.contains("reader.rs:3: `crate::__adam_modules::...` only exists"));
        assert!(source.contains("`crate::__adam_agent_0_alpha::__adam_modules::...`"));
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn member_modules_stay_distinct_for_names_that_sanitize_alike() {
        assert_ne!(
            codegen::workspace_member_module(0, "a-b"),
            codegen::workspace_member_module(1, "a_b")
        );
        assert_eq!(
            codegen::workspace_member_module(2, "type"),
            "__adam_agent_2_type"
        );
    }
}
