//! Eve #3849/#4037 through disk discovery, the public compiler and real artifact writes.
//! The namespace table implements the linked Rust loader contract; no JavaScript is executed.

use std::{collections::BTreeSet, fs, path::Path, sync::Arc};

use adam_compiler::{
    CompileAgentFailure, CompileAgentResult, artifacts::CompilerArtifactLocations,
    compile_agent_in_workspace, loader::MapAuthoredModuleLoader,
    manifest::ROOT_COMPILED_AGENT_NODE_ID, model_catalog::BuiltInModelCatalog,
    namespace::ModuleNamespace, normalize_helpers::CompileEnvironment,
    testing::test_framework_registry, workspace_resources::materialize_workspace_resources,
};
use adam_definitions::{Export, agent::AgentDefinition};
use adam_discover::{
    extension_compatibility::EXTENSION_DISTRIBUTION_CONTRACT_MAJOR, module_grammar::ModuleGrammar,
    project_source::DiskProjectSource,
};
use serde_json::{Value, json};

struct Fixture {
    temp: tempfile::TempDir,
    grammar: ModuleGrammar,
    loader: MapAuthoredModuleLoader,
    package_name: &'static str,
}

impl Fixture {
    fn new(rust: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let package = root.join("node_modules/@acme/crm");
        let (grammar, package_name, suffix, mount) = if rust {
            (
                ModuleGrammar::rust_with_packages(std::collections::BTreeMap::from([(
                    "acme_crm".into(),
                    package.to_str().unwrap().into(),
                )])),
                "acme-crm",
                "rs",
                "pub use acme_crm::extension as __adam_default;",
            )
        } else {
            (
                ModuleGrammar::eve(),
                "@acme/crm",
                "mjs",
                "export { default } from '@acme/crm';",
            )
        };
        let mut fixture = Self {
            temp,
            grammar,
            loader: MapAuthoredModuleLoader::new(),
            package_name,
        };
        if rust {
            fixture.write(
                "Cargo.toml",
                "[package]\nname='consumer'\nversion='0.0.0'\n",
            );
            fixture.write("node_modules/@acme/crm/Cargo.toml", "[package]\nname='acme-crm'\nversion='0.0.0'\n[package.metadata.adam.extension]\nsource='source'\ndist='extension'\n");
        } else {
            fixture.write("package.json", r#"{"name":"consumer"}"#);
            fixture.write("node_modules/@acme/crm/package.json", r#"{"name":"@acme/crm","type":"module","eve":{"extension":{"source":"source","dist":"extension"}},"exports":{".":"./extension/extension.mjs"}}"#);
        }
        fixture.write("agent/instructions.md", "Use the available tools.");
        fixture.write(&format!("agent/extensions/crm.{suffix}"), mount);
        fixture.write(
            &format!("node_modules/@acme/crm/extension/extension.{suffix}"),
            "",
        );
        fixture.compatibility(EXTENSION_DISTRIBUTION_CONTRACT_MAJOR);
        fixture.export(&format!("agent/agent.{suffix}"), None);
        fixture.export(
            &format!("node_modules/@acme/crm/extension/subagents/reviewer/agent.{suffix}"),
            Some("Review CRM notes."),
        );
        fixture.write(
            "node_modules/@acme/crm/extension/subagents/reviewer/instructions.md",
            "Review precisely.",
        );
        fixture.write(
            "node_modules/@acme/crm/extension/subagents/reviewer/skills/review/SKILL.md",
            "---\nname: review\ndescription: Review CRM notes.\n---\nRead the CRM notes precisely.\n",
        );
        fixture
    }

    fn root(&self) -> std::path::PathBuf {
        self.temp.path().canonicalize().unwrap()
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.root().join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn export(&mut self, relative: &str, description: Option<&str>) {
        self.write(relative, "");
        let mut definition = AgentDefinition::new("openai/gpt-5.4");
        definition.description = description.map(str::to_owned);
        self.loader.insert(
            self.root().join(relative).to_str().unwrap(),
            ModuleNamespace::default_export(Export::Agent(Arc::new(definition))),
        );
    }

    fn compatibility(&self, contract_major: u64) {
        self.write(
            "node_modules/@acme/crm/extension/_manifest.json",
            &json!({"kind":"eve-extension","formatVersion":3,"builtWithEve":"0.1.0","contractMajor":contract_major}).to_string(),
        );
    }

    fn compile(&self) -> Result<CompileAgentResult, Box<CompileAgentFailure>> {
        let framework = test_framework_registry(&self.grammar);
        let catalog = BuiltInModelCatalog::new();
        let root = self.root();
        let artifacts = root.join(".adam").to_str().unwrap().to_owned();
        compile_agent_in_workspace(
            &CompileEnvironment {
                framework_registry: &framework,
                source_registries: vec![],
                model_catalog: &catalog,
                authored_loader: &self.loader,
                project_source: &DiskProjectSource,
                grammar: &self.grammar,
            },
            root.to_str().unwrap(),
            CompilerArtifactLocations {
                published_root: artifacts.clone(),
                write_root: artifacts,
            },
        )
        .map_err(Box::new)
    }
}

fn diagnostic_failure(fixture: &Fixture, expected: &str) {
    let error = match fixture.compile() {
        Err(error) => match *error {
            CompileAgentFailure::Diagnostics(error) => error,
            error => panic!("discovery diagnosis was masked: {error}"),
        },
        Ok(_) => panic!("invalid mount compiled successfully"),
    };
    assert!(error.message.contains(expected), "{}", error.message);
    assert!(!error.message.contains("has no compile or runtime usage"));
    let artifact: Value =
        serde_json::from_slice(&fs::read(error.paths.diagnostics_path).unwrap()).unwrap();
    assert!(
        artifact["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| {
                entry["message"].as_str().unwrap().contains(expected)
                    && entry["severity"] == "error"
            })
    );
}

fn unresolved_mount_preserves_distribution_diagnostic_through_actual_compiler(rust: bool) {
    let fixture = Fixture::new(rust);
    let unsupported = EXTENSION_DISTRIBUTION_CONTRACT_MAJOR + 1;
    fixture.compatibility(unsupported);
    diagnostic_failure(
        &fixture,
        &format!(
            "Extension \"{}\" requires distribution contract {unsupported}",
            fixture.package_name
        ),
    );
}

#[test]
fn eve_unresolved_mount_preserves_distribution_diagnostic_through_actual_compiler() {
    unresolved_mount_preserves_distribution_diagnostic_through_actual_compiler(false);
}

#[test]
fn rust_unresolved_mount_preserves_distribution_diagnostic_through_actual_compiler() {
    unresolved_mount_preserves_distribution_diagnostic_through_actual_compiler(true);
}

fn unresolved_mount_preserves_missing_package_diagnostic(rust: bool) {
    let fixture = Fixture::new(rust);
    fs::remove_dir_all(fixture.root().join("node_modules/@acme/crm")).unwrap();
    diagnostic_failure(&fixture, "Could not resolve extension package");
}

#[test]
fn eve_unresolved_mount_preserves_missing_package_diagnostic() {
    unresolved_mount_preserves_missing_package_diagnostic(false);
}

#[test]
fn rust_unresolved_mount_preserves_missing_package_diagnostic() {
    unresolved_mount_preserves_missing_package_diagnostic(true);
}

fn extension_child_resources_use_one_portable_segment_without_rekeying_nodes(rust: bool) {
    let fixture = Fixture::new(rust);
    let result = fixture.compile().unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(result.manifest.node.resources.extension_mounts.len(), 1);
    let child = &result.manifest.subagents[0];
    assert_eq!(child.parent_node_id, ROOT_COMPILED_AGENT_NODE_ID);
    assert_eq!(child.node_id, child.source_id);
    assert!(child.node_id.contains(':') && child.node_id.contains('/'));
    let logical = &child.resources().workspace_resource_root.logical_path;
    let parts: Vec<_> = logical.split('/').collect();
    assert_eq!(
        parts.len(),
        2,
        "resource path is not a single node directory: {logical}"
    );
    assert_eq!(parts[0], "workspace-resources");
    assert!(!parts[1].contains(['<', '>', ':', '"', '/', '\\', '|', '?', '*']));
    assert_eq!(decode_segment(parts[1]), child.node_id);
    assert!(
        Path::new(&result.paths.compile_directory_path)
            .join(logical)
            .is_dir()
    );
    let resource = Path::new(&result.paths.compile_directory_path)
        .join(logical)
        .join("skills/review/SKILL.md");
    assert_eq!(
        fs::read_to_string(resource).unwrap(),
        fs::read_to_string(
            fixture
                .root()
                .join("node_modules/@acme/crm/extension/subagents/reviewer/skills/review/SKILL.md")
        )
        .unwrap()
    );
    let written: Value =
        serde_json::from_slice(&fs::read(result.paths.compiled_manifest_path).unwrap()).unwrap();
    assert_eq!(written["subagents"][0]["nodeId"], child.node_id);
    assert_eq!(written["subagents"][0]["sourceId"], child.source_id);
    let map: Value =
        serde_json::from_slice(&fs::read(result.paths.module_map_path).unwrap()).unwrap();
    assert!(map["nodes"].get(&child.node_id).is_some());
}

#[test]
fn eve_extension_child_resources_use_one_portable_segment_without_rekeying_nodes() {
    extension_child_resources_use_one_portable_segment_without_rekeying_nodes(false);
}

#[test]
fn rust_extension_child_resources_use_one_portable_segment_without_rekeying_nodes() {
    extension_child_resources_use_one_portable_segment_without_rekeying_nodes(true);
}

fn decode_segment(value: &str) -> String {
    let mut bytes = value.bytes();
    let mut decoded = Vec::new();
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let hex = [bytes.next().unwrap(), bytes.next().unwrap()];
            u8::from_str_radix(std::str::from_utf8(&hex).unwrap(), 16).unwrap()
        } else {
            byte
        });
    }
    String::from_utf8(decoded).unwrap()
}

#[test]
fn materialized_resource_names_do_not_alias_reserved_or_escape_looking_ids() {
    let fixture = Fixture::new(true);
    let compiled = fixture.compile().unwrap_or_else(|error| panic!("{error}"));
    let ids = [
        "ext:crm:subagents/reviewer",
        "ext:crm:subagents/reviewer.",
        "ext:crm:subagents/reviewer..",
        "ext%3Acrm%3Asubagents%2Freviewer",
        "ext:crm:subagents/a/b",
        "ext:crm:subagents/a%2Fb",
        "ext:crm:subagents/a%2fb",
        "ext:crm:subagents/a+b",
        "ext:crm:subagents/a?b",
        "ext:crm:subagents/é雪",
        "ext:crm:subagents/Case",
        "ext:crm:subagents/case",
        "ext:crm:subagents/con",
        "ext:crm:subagents/CON",
        "ext:crm:subagents/aux",
        "ext:crm:subagents/AUX",
        "ext:crm:subagents/nul",
        "ext:crm:subagents/NUL",
        "ext:crm:subagents/prn",
        "ext:crm:subagents/PRN",
        "ext:crm:subagents/com1",
        "ext:crm:subagents/COM1",
        "ext:crm:subagents/lpt1",
        "ext:crm:subagents/LPT1",
        "ext:crm:subagents/é",
        "ext:crm:subagents/e\u{301}",
        "ext:crm:subagents/%C3%A9",
    ];
    let mut manifest = compiled.manifest;
    manifest.subagents = ids
        .iter()
        .map(|id| {
            let mut child = manifest.subagents[0].clone();
            child.node_id = (*id).into();
            child.source_id = (*id).into();
            child
        })
        .collect();
    let directory = fixture.root().join("collision-resources");
    let materialized =
        materialize_workspace_resources(directory.to_str().unwrap(), &manifest).unwrap();
    let names: BTreeSet<_> = materialized
        .subagents
        .iter()
        .map(|child| {
            let logical = &child.resources().workspace_resource_root.logical_path;
            let parts: Vec<_> = logical.split('/').collect();
            assert_eq!(parts.len(), 2, "{logical}");
            assert!(directory.join(logical).is_dir());
            assert_eq!(decode_segment(parts[1]), child.node_id);
            assert_eq!(child.node_id, child.source_id);
            assert!(!parts[1].contains(['<', '>', ':', '"', '/', '\\', '|', '?', '*']));
            parts[1].to_owned()
        })
        .collect();
    assert_eq!(names.len(), ids.len());
    for name in &names {
        let stem = name.split('.').next().unwrap().to_ascii_lowercase();
        assert!(!["con", "prn", "aux", "nul", "com1", "lpt1"].contains(&stem.as_str()));
        assert!(!name.ends_with(['.', ' ']));
    }
    assert_eq!(
        names
            .iter()
            .map(|name| name.to_ascii_lowercase())
            .collect::<BTreeSet<_>>()
            .len(),
        ids.len(),
        "resource names must also remain distinct on case-insensitive filesystems"
    );
    assert_eq!(
        fs::read_dir(directory.join("workspace-resources"))
            .unwrap()
            .count(),
        ids.len() + 1,
        "every child and the root must have their own real directory"
    );
    assert_eq!(
        materialized
            .node
            .resources
            .workspace_resource_root
            .logical_path,
        "workspace-resources/__root__"
    );
}

#[test]
fn oversized_resource_segment_fails_without_replacing_the_last_good_tree() {
    let fixture = Fixture::new(true);
    let compiled = fixture.compile().unwrap_or_else(|error| panic!("{error}"));
    let compile_root = Path::new(&compiled.paths.compile_directory_path);
    let previous_child = compile_root.join(
        &compiled.manifest.subagents[0]
            .resources()
            .workspace_resource_root
            .logical_path,
    );
    let mut manifest = compiled.manifest;
    let long_id = format!("ext:crm:{}", "subagents/reviewer/".repeat(20));
    manifest.subagents[0].node_id = long_id.clone();
    manifest.subagents[0].source_id = long_id.clone();
    let error =
        materialize_workspace_resources(compile_root.to_str().unwrap(), &manifest).unwrap_err();
    assert!(
        error.message().contains("creating node resources"),
        "{error}"
    );
    assert_eq!(manifest.subagents[0].node_id, long_id);
    assert!(
        previous_child.is_dir(),
        "failed compilation replaced last-good resources"
    );
    assert!(fs::read_dir(compile_root).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("workspace-resources.staging-")
    }));
}

#[test]
fn incompatible_distributions_never_load_authored_extension_code() {
    for rust in [false, true] {
        for (format, producer, generation, diagnostic) in [
            (1, "0.1.0", 0, "Rebuild"),
            (2, "0.1.0", 0, "Rebuild"),
            (3, "999.0.0", 0, "Upgrade Adam to 999.0.0"),
            (3, "0.1.0", 99, "distribution contract 99"),
        ] {
            let fixture = Fixture::new(rust);
            fixture.write("node_modules/@acme/crm/extension/_manifest.json", &json!({"kind":"eve-extension","formatVersion":format,"builtWithEve":producer,"contractMajor":generation}).to_string());
            diagnostic_failure(&fixture, diagnostic);
            assert!(
                !fixture
                    .loader
                    .calls()
                    .iter()
                    .any(|(path, _)| path.contains("/node_modules/")),
                "rejected distribution reached authored loader"
            );
        }
    }
}
