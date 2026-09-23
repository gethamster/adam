//! Generates the linked module tree and manifest table.

use std::collections::BTreeMap;

use adam_discover::manifest::{AgentSourceManifest, MarkdownOrModuleSourceRef, SkillSourceRef};

use crate::idents::{file_ident, segment_ident};

/// The generated Rust source plus the files it embeds.
#[derive(Clone, Debug, Default)]
pub struct GeneratedSource {
    pub source: String,
    /// Absolute paths of embedded files, for `rerun-if-changed`.
    pub watched_paths: Vec<String>,
    /// Absolute paths of the authored `.rs` files linked as `#[path]` modules.
    pub module_paths: Vec<String>,
}

#[derive(Default)]
struct ModuleTree {
    children: BTreeMap<String, ModuleTree>,
    /// `#[path]` module files at this level: ident → absolute path.
    files: BTreeMap<String, String>,
}

impl ModuleTree {
    fn insert(&mut self, segments: &[String], file: (String, String)) {
        match segments.split_first() {
            None => {
                self.files.insert(file.0, file.1);
            }
            Some((head, rest)) => self
                .children
                .entry(head.clone())
                .or_default()
                .insert(rest, file),
        }
    }

    fn collect_files(&self, out: &mut Vec<String>) {
        out.extend(self.files.values().cloned());
        for child in self.children.values() {
            child.collect_files(out);
        }
    }

    fn render(&self, out: &mut String, indent: usize) {
        let pad = "    ".repeat(indent);
        for (ident, path) in &self.files {
            out.push_str(&format!(
                "{pad}#[path = {}]\n{pad}pub mod {ident};\n",
                rust_str(path)
            ));
        }
        for (ident, child) in &self.children {
            out.push_str(&format!("{pad}pub mod {ident} {{\n"));
            child.render(out, indent + 1);
            out.push_str(&format!("{pad}}}\n"));
        }
    }
}

fn rust_str(text: &str) -> String {
    format!("{text:?}")
}

fn raw_str(text: &str) -> String {
    let mut hashes = 1;
    while text.contains(&format!("\"{}", "#".repeat(hashes))) {
        hashes += 1;
    }
    let fence = "#".repeat(hashes);
    format!("r{fence}\"{text}\"{fence}")
}

fn join(root: &str, logical: &str) -> String {
    if logical.is_empty() {
        root.to_string()
    } else if root.ends_with('/') {
        format!("{root}{logical}")
    } else {
        format!("{root}/{logical}")
    }
}

/// A module path (`tools/billing/refund.rs` under node prefix) → identifier segments and the
/// fully qualified Rust path.
fn module_segments(node_prefix: &[String], logical_path: &str) -> Vec<String> {
    let mut segments: Vec<String> = node_prefix.to_vec();
    let parts: Vec<&str> = logical_path.split('/').collect();
    let (file, dirs) = parts.split_last().expect("logical path has a file");
    segments.extend(dirs.iter().map(|dir| segment_ident(dir)));
    segments.push(file_ident(file));
    segments
}

struct NodeOutput {
    nodes: Vec<String>,
}

struct Generator<'a> {
    tree: ModuleTree,
    watched: Vec<String>,
    packages: &'a BTreeMap<String, String>,
    module_root: &'static str,
}

impl Generator<'_> {
    fn add_module(&mut self, node_prefix: &[String], root: &str, logical_path: &str) -> String {
        let segments = module_segments(node_prefix, logical_path);
        let (ident, dirs) = segments.split_last().expect("segments");
        let absolute = join(root, logical_path);
        self.tree.insert(dirs, (ident.clone(), absolute));
        let path = std::iter::once(self.module_root.to_string())
            .chain(segments.iter().cloned())
            .collect::<Vec<_>>()
            .join("::");
        format!(
            "::adam::LinkedModule {{ logical_path: {}, export: {path}::__adam_default }}",
            rust_str(logical_path)
        )
    }

    /// Like [`Self::add_module`], but for `lib/**` helper modules: inserts the `#[path]` `mod`
    /// declaration only, with no `LinkedModule`/`__adam_default` requirement (see the call site's
    /// comment for why).
    fn add_lib_module(&mut self, node_prefix: &[String], root: &str, logical_path: &str) {
        let segments = module_segments(node_prefix, logical_path);
        let (ident, dirs) = segments.split_last().expect("segments");
        let absolute = join(root, logical_path);
        self.tree.insert(dirs, (ident.clone(), absolute));
    }

    fn embed_dir(&mut self, root: &str) -> Result<String, String> {
        let mut files = Vec::new();
        let mut stack = vec![std::path::PathBuf::from(root)];
        while let Some(dir) = stack.pop() {
            let mut entries: Vec<_> = std::fs::read_dir(&dir)
                .map_err(|error| format!("cannot read {}: {error}", dir.display()))?
                .filter_map(Result::ok)
                .collect();
            entries.sort_by_key(|entry| entry.file_name());
            for entry in entries {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else {
                    let rel = path
                        .strip_prefix(root)
                        .map_err(|error| error.to_string())?
                        .to_string_lossy()
                        .replace('\\', "/");
                    let absolute = path.to_string_lossy().into_owned();
                    self.watched.push(absolute.clone());
                    files.push(format!(
                        "::adam::EmbeddedFile {{ rel: {}, bytes: include_bytes!({}) }}",
                        rust_str(&rel),
                        rust_str(&absolute)
                    ));
                }
            }
        }
        files.sort();
        Ok(format!("&[{}]", files.join(", ")))
    }

    fn render_node(
        &mut self,
        manifest: &AgentSourceManifest,
        node_logical_path: &str,
        node_prefix: &[String],
        output: &mut NodeOutput,
    ) -> Result<(), String> {
        let root = manifest.agent_root.clone();
        let mut modules: Vec<String> = Vec::new();
        let mut resources: Vec<String> = Vec::new();
        let mut extensions: Vec<String> = Vec::new();
        if let Some(config) = &manifest.config_module {
            modules.push(self.add_module(node_prefix, &root, &config.logical_path));
        }
        for module in manifest
            .tools
            .iter()
            .chain(&manifest.channels)
            .chain(&manifest.hooks)
            .chain(&manifest.instrumentation)
        {
            modules.push(self.add_module(node_prefix, &root, &module.logical_path));
        }
        // `lib/**` modules are plain, non-default-exporting helper code (eve: a `lib/*.ts` file
        // with no `export default`, imported directly by other slot modules via a normal ESM
        // import) — unlike every other slot, nothing in the compiler ever reads an entry from
        // `manifest.lib` (confirmed: the only other reference,
        // `normalize_subagent::assert_remote_agent_definition_has_no_local_package_entries`, only
        // checks presence). Routing them through `add_module` would wrongly force every lib
        // helper to define a `pub fn __adam_default() -> adam::Export` it has no reason to have,
        // so they get a `#[path]` `mod` declaration only (`add_lib_module`), with no
        // `LinkedModule`/`Export` entry.
        for module in &manifest.lib {
            self.add_lib_module(node_prefix, &root, &module.logical_path);
        }
        for connection in &manifest.connections {
            modules.push(self.add_module(node_prefix, &root, &connection.module.logical_path));
        }
        for memory in &manifest.memories {
            modules.push(self.add_module(node_prefix, &root, &memory.module.logical_path));
        }
        if let Some(sandbox) = &manifest.sandbox {
            modules.push(self.add_module(node_prefix, &root, &sandbox.logical_path));
        }
        for schedule in &manifest.schedules {
            match schedule {
                MarkdownOrModuleSourceRef::Module(module) => {
                    modules.push(self.add_module(node_prefix, &root, &module.logical_path));
                }
                MarkdownOrModuleSourceRef::Markdown(markdown) => {
                    let absolute = join(&root, &markdown.logical_path);
                    self.watched.push(absolute.clone());
                    resources.push(format!(
                        "::adam::LinkedResource::Markdown {{ logical_path: {}, content: include_str!({}) }}",
                        rust_str(&markdown.logical_path),
                        rust_str(&absolute)
                    ));
                }
            }
        }
        for instructions in &manifest.instructions {
            match instructions {
                MarkdownOrModuleSourceRef::Module(module) => {
                    modules.push(self.add_module(node_prefix, &root, &module.logical_path));
                }
                MarkdownOrModuleSourceRef::Markdown(markdown) => {
                    let absolute = join(&root, &markdown.logical_path);
                    self.watched.push(absolute.clone());
                    resources.push(format!(
                        "::adam::LinkedResource::Markdown {{ logical_path: {}, content: include_str!({}) }}",
                        rust_str(&markdown.logical_path),
                        rust_str(&absolute)
                    ));
                }
            }
        }
        for skill in &manifest.skills {
            match skill {
                SkillSourceRef::Module(module) => {
                    modules.push(self.add_module(node_prefix, &root, &module.logical_path));
                }
                SkillSourceRef::Markdown(markdown) => {
                    let absolute = join(&root, &markdown.logical_path);
                    self.watched.push(absolute.clone());
                    resources.push(format!(
                        "::adam::LinkedResource::Markdown {{ logical_path: {}, content: include_str!({}) }}",
                        rust_str(&markdown.logical_path),
                        rust_str(&absolute)
                    ));
                }
                SkillSourceRef::Package(package) => {
                    let files = self.embed_dir(&package.root_path)?;
                    resources.push(format!(
                        "::adam::LinkedResource::SkillPackage {{ logical_path: {}, skill_id: {}, files: {files} }}",
                        rust_str(&package.logical_path),
                        rust_str(&package.skill_id)
                    ));
                }
            }
        }
        for workspace in &manifest.sandbox_workspaces {
            let files = self.embed_dir(&workspace.source_path)?;
            resources.push(format!(
                "::adam::LinkedResource::Workspace {{ logical_path: {}, files: {files} }}",
                rust_str(&workspace.logical_path)
            ));
        }
        for (mount_ref, resolved) in manifest
            .extensions
            .iter()
            .zip(&manifest.resolved_extensions)
        {
            let module = self.add_module(node_prefix, &root, &mount_ref.logical_path);
            let export_path = module
                .split("export: ")
                .nth(1)
                .and_then(|rest| rest.strip_suffix(" }"))
                .unwrap_or_default()
                .to_string();
            // The mount file itself is also a normal linked module (the compiled manifest lists
            // `extensions/<namespace>.rs` as its own `sourceId`, e.g. for `LinkedLoader::load`
            // callers that resolve it generically rather than through `LinkedExtension.export`
            // below), so it needs a `LinkedModule` entry here too, not just the `#[path]` embed
            // `add_module` already recorded.
            modules.push(module.clone());
            let crate_path = resolved.specifier.replace('-', "_");
            if !self.packages.contains_key(&crate_path)
                && !self.packages.contains_key(&resolved.specifier)
            {
                return Err(format!(
                    "The extension mount \"{}\" imports \"{}\", but no dependency crate published that extension. Add it to [dependencies] and make sure its build script calls adam_build::extension().",
                    mount_ref.logical_path, resolved.specifier
                ));
            }
            extensions.push(format!(
                "::adam::LinkedExtension {{ namespace: {}, package: &{crate_path}::PACKAGE, export: {export_path} }}",
                rust_str(&resolved.namespace)
            ));
            // A directory-form mount (`extensions/<namespace>/`) may sit alongside authored
            // slot files of its own (`crates/adam-discover/src/discover_agent.rs`'s
            // `overrides_root`/`collect_extension_mounts`) that shadow the mounted extension's
            // same-named contributions. Those override files are authored directly in the
            // agent's own tree, not inside the dependency crate `add_module` above already
            // linked, so they need their own `#[path]` embeds here or the compiled manifest
            // (which lists them under the extension's composed slots, per
            // `adam-compiler`'s `AgentSourceComposition`) ends up pointing at a module this
            // binary never linked.
            if let Some(overrides) = &resolved.overrides {
                // The override directory's modules are embedded (and their `LinkedModule`
                // registered) as part of *this* enclosing `LinkedNode`, whose `root` stays
                // `agent_root` — so each override's `logical_path` must be relative to
                // `agent_root` too (not to the override directory itself), or the runtime
                // `join(node.root, module.logical_path)` lookup in `adam::link::LinkedLoader`
                // won't match the compiled manifest's `agentRoot`-relative source id for it.
                let overrides_prefix = overrides
                    .agent_root
                    .strip_prefix(&root)
                    .map(|rest| rest.trim_start_matches('/'))
                    .unwrap_or_default();
                let prefixed = |logical_path: &str| -> String {
                    if overrides_prefix.is_empty() {
                        logical_path.to_string()
                    } else {
                        format!("{overrides_prefix}/{logical_path}")
                    }
                };
                for module in overrides
                    .tools
                    .iter()
                    .chain(&overrides.channels)
                    .chain(&overrides.hooks)
                    .chain(&overrides.instrumentation)
                {
                    modules.push(self.add_module(
                        node_prefix,
                        &root,
                        &prefixed(&module.logical_path),
                    ));
                }
                for module in &overrides.lib {
                    self.add_lib_module(node_prefix, &root, &prefixed(&module.logical_path));
                }
            }
        }
        // Single-file subagents belong to this node; directory subagents become nodes of their own.
        let mut child_nodes: Vec<(
            &adam_discover::manifest::LocalSubagentSourceRef,
            Vec<String>,
        )> = Vec::new();
        for subagent in &manifest.subagents {
            if subagent.root_path == manifest.agent_root {
                if let Some(config) = &subagent.manifest.config_module {
                    modules.push(self.add_module(node_prefix, &root, &config.logical_path));
                }
            } else {
                let mut prefix = node_prefix.to_vec();
                prefix.push("subagents".to_string());
                prefix.push(segment_ident(&subagent.subagent_id));
                child_nodes.push((subagent, prefix));
            }
        }
        output.nodes.push(format!(
            "::adam::LinkedNode {{ root: {}, logical_path: {}, modules: &[{}], resources: &[{}], extensions: &[{}] }}",
            rust_str(&root),
            rust_str(node_logical_path),
            modules.join(", "),
            resources.join(", "),
            extensions.join(", ")
        ));
        for (subagent, prefix) in child_nodes {
            self.render_node(&subagent.manifest, &subagent.logical_path, &prefix, output)?;
        }
        Ok(())
    }
}

fn render_source(
    manifest: &AgentSourceManifest,
    packages: &BTreeMap<String, String>,
    module_root: &'static str,
    header: &str,
) -> Result<(GeneratedSource, Vec<String>), String> {
    let mut generator = Generator {
        tree: ModuleTree::default(),
        watched: Vec::new(),
        packages,
        module_root,
    };
    let mut output = NodeOutput { nodes: Vec::new() };
    generator.render_node(manifest, "", &[], &mut output)?;
    let mut source = String::new();
    source.push_str(header);
    source.push_str(&format!(
        "#[allow(non_snake_case, dead_code, unused_imports, clippy::all)]\npub mod {module_root} {{\n"
    ));
    generator.tree.render(&mut source, 1);
    source.push_str("}\n\n");
    let mut module_paths = Vec::new();
    generator.tree.collect_files(&mut module_paths);
    Ok((
        GeneratedSource {
            source,
            watched_paths: generator.watched,
            module_paths,
        },
        output.nodes,
    ))
}

/// Generates `adam_modules.rs` for an agent crate.
pub fn generate_agent_source(
    manifest: &AgentSourceManifest,
    packages: &BTreeMap<String, String>,
) -> Result<GeneratedSource, String> {
    let discovery_json = serde_json::to_string_pretty(manifest).map_err(|e| e.to_string())?;
    let (mut generated, nodes) = render_source(
        manifest,
        packages,
        "__adam_modules",
        "// Generated by adam-build. Do not edit.\n",
    )?;
    let packages_literal: Vec<String> = packages
        .iter()
        .map(|(name, root)| format!("({}, {})", rust_str(name), rust_str(root)))
        .collect();
    generated.source.push_str(&format!(
        "pub static ADAM_MANIFEST: ::adam::LinkedManifest = ::adam::LinkedManifest {{\n    generator: ({}, {}),\n    discovery_json: {},\n    module_map_source: \"\",\n    packages: &[{}],\n    nodes: &[\n        {}\n    ],\n}};\n",
        rust_str("adam-build"),
        rust_str(env!("CARGO_PKG_VERSION")),
        raw_str(&discovery_json),
        packages_literal.join(", "),
        nodes.join(",\n        ")
    ));
    generated
        .source
        .push_str("\nfn __adam_main() {\n    ::adam::entry::main(&ADAM_MANIFEST);\n}\n");
    Ok(generated)
}

/// One discovered `agents/<name>/` member for [`generate_workspace_source`].
#[derive(Clone, Debug)]
pub struct WorkspaceMemberSource {
    pub name: String,
    /// The member's app root (`<workspace>/agents/<name>`).
    pub app_root: String,
    pub manifest: AgentSourceManifest,
}

/// The module one workspace member is linked under. The index keeps `a-b` and `a_b` apart.
pub fn workspace_member_module(index: usize, name: &str) -> String {
    let ident = segment_ident(name);
    format!("__adam_agent_{index}_{}", ident.trim_start_matches("r#"))
}

/// Generates `adam_modules.rs` for an `agents/` workspace: every member's module tree and
/// `ADAM_MANIFEST` inside its own module, plus the `ADAM_WORKSPACE_AGENTS` table and the
/// `__adam_main` that selects one per run.
///
/// A member's authored code that names the single-agent root `crate::__adam_modules` cannot
/// resolve (its modules sit under `crate::__adam_agent_<i>_<name>::__adam_modules`), so each such
/// line gets a `compile_error!` naming the file, the line and the member's real path.
pub fn generate_workspace_source(
    members: &[WorkspaceMemberSource],
    packages: &BTreeMap<String, String>,
) -> Result<GeneratedSource, String> {
    let mut source = String::from("// Generated by adam-build. Do not edit.\n");
    let mut watched_paths = Vec::new();
    let mut module_paths = Vec::new();
    let mut table = Vec::new();
    for (index, member) in members.iter().enumerate() {
        let module = workspace_member_module(index, &member.name);
        let generated = generate_agent_source(&member.manifest, packages)?;
        for path in &generated.module_paths {
            let Ok(text) = std::fs::read_to_string(path) else {
                continue;
            };
            for line in crate_root_module_path_lines(&text) {
                source.push_str(&format!(
                    "::core::compile_error!({});\n",
                    rust_str(&crate_root_module_path_message(path, line, &module))
                ));
            }
        }
        module_paths.extend(generated.module_paths.iter().cloned());
        let body = generated
            .source
            .split_once("\nfn __adam_main()")
            .map(|(body, _)| body)
            .unwrap_or(&generated.source);
        source.push_str(&format!(
            "#[allow(non_snake_case, dead_code, unused_imports, clippy::all)]\npub mod {module} {{\n{body}}}\n\n"
        ));
        watched_paths.extend(generated.watched_paths);
        table.push(format!(
            "::adam::entry::LinkedWorkspaceAgent {{ name: {}, app_root: {}, manifest: &{module}::ADAM_MANIFEST }}",
            rust_str(&member.name),
            rust_str(&member.app_root)
        ));
    }
    source.push_str(&format!(
        "pub static ADAM_WORKSPACE_AGENTS: &[::adam::entry::LinkedWorkspaceAgent] = &[\n    {}\n];\n\nfn __adam_main() {{\n    ::adam::entry::main_workspace(ADAM_WORKSPACE_AGENTS);\n}}\n",
        table.join(",\n    ")
    ));
    Ok(GeneratedSource {
        source,
        watched_paths,
        module_paths,
    })
}

/// The single-agent generated module root, which a workspace member's code cannot name.
const SINGLE_AGENT_MODULE_PATH: &str = "crate::__adam_modules";

/// 1-based line numbers of `text` that name [`SINGLE_AGENT_MODULE_PATH`] in code (line
/// comments and doc comments are skipped).
fn crate_root_module_path_lines(text: &str) -> Vec<usize> {
    text.lines()
        .enumerate()
        .filter(|(_, line)| {
            let code = line.trim_start();
            if code.starts_with("//") {
                return false;
            }
            let code = code.split_once("//").map_or(code, |(code, _)| code);
            code.split(SINGLE_AGENT_MODULE_PATH)
                .skip(1)
                .any(|rest| !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_'))
        })
        .map(|(index, _)| index + 1)
        .collect()
}

/// The `compile_error!` a workspace member gets for a `crate::__adam_modules` path: rustc's own
/// "could not find" error does not say where the member's modules live.
fn crate_root_module_path_message(path: &str, line: usize, member_module: &str) -> String {
    format!(
        "{path}:{line}: `{SINGLE_AGENT_MODULE_PATH}::...` only exists in a single-agent crate. In an \
         agents/ workspace this member's modules live under \
         `crate::{member_module}::__adam_modules::...`; a relative `super::...` path works in \
         both layouts."
    )
}

#[cfg(test)]
mod module_path_tests {
    use super::*;

    #[test]
    fn crate_root_module_paths_are_found_in_code_only() {
        let text = "//! See `crate::__adam_modules::lib::shared`.\n\
                    use crate::__adam_modules::channels::sink;\n\
                    let x = 1; // crate::__adam_modules::a\n\
                    let y = crate::__adam_modules_other::a;\n\
                    let z = crate::__adam_modules::lib::shared::MARKER;\n";
        assert_eq!(crate_root_module_path_lines(text), vec![2, 5]);
    }

    #[test]
    fn the_message_names_the_file_line_and_the_members_module() {
        let message =
            crate_root_module_path_message("/ws/agents/a/agent/tools/x.rs", 7, "__adam_agent_0_a");
        assert!(message.starts_with("/ws/agents/a/agent/tools/x.rs:7:"));
        assert!(message.contains("`crate::__adam_agent_0_a::__adam_modules::...`"));
        assert!(message.contains("`super::...`"));
    }
}

/// Generates `adam_extension.rs` for an extension crate.
pub fn generate_extension_source(
    manifest: &AgentSourceManifest,
    package_name: &str,
    config_schema: Option<&str>,
) -> Result<GeneratedSource, String> {
    let discovery_json = serde_json::to_string_pretty(manifest).map_err(|e| e.to_string())?;
    let packages = BTreeMap::new();
    let (mut generated, nodes) = render_source(
        manifest,
        &packages,
        "__adam_extension_modules",
        "// Generated by adam-build. Do not edit.\n",
    )?;
    let config_schema = match config_schema {
        Some(schema) => format!("::std::option::Option::Some({})", raw_str(schema)),
        None => "::std::option::Option::None".to_string(),
    };
    generated.source.push_str(&format!(
        "pub static PACKAGE: ::adam::ExtensionPackage = ::adam::ExtensionPackage {{\n    package_name: {},\n    discovery_json: {},\n    format_version: ::adam::EXTENSION_FORMAT_VERSION,\n    requires: ::adam::ExtensionCapabilityRequirements {{ extension: 1, tool: 1 }},\n    nodes: &[\n        {}\n    ],\n    config_schema: {config_schema},\n}};\n",
        rust_str(package_name),
        raw_str(&discovery_json),
        nodes.join(",\n        ")
    ));
    Ok(generated)
}
