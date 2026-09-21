//! The web-template generator and its drift check (eve `setup/build.ts`).
//!
//! eve's `build.ts` is a repo tool, not shipped code: it reads the source web
//! app out of the docs registry, applies a table of *declared* transforms
//! (replacing the sample agent name and title with scaffold tokens), and writes
//! `scaffold/create/web-template.ts`. The package scripts run it as
//! `--write` (regenerate) and `--check` (fail on drift).
//!
//! adam embeds its scaffold templates as files under
//! `crates/adam-setup/templates/scaffold/`, so there is no generated Rust
//! module to keep in sync — but the *generator* still has real logic worth
//! keeping: which source paths are copied, which are source-only, the
//! one-occurrence guarantee on every declared transform, and the drift report.
//! That logic lives here as a library so `cargo xtask` can call it with the
//! same `--write` / `--check` semantics.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::{SetupError, SetupResult};

/// Root entries that belong to the source app only and are never copied into
/// the template (eve `SOURCE_ONLY_ROOT_ENTRIES`, re-homed onto cargo).
pub const SOURCE_ONLY_ROOT_ENTRIES: &[&str] = &[
    "README.md",
    "coverage",
    "dist",
    "node_modules",
    "out",
    "target",
    "Cargo.lock",
    "vercel.json",
];

/// The one agent-facing source the web template carries along with the app.
pub const WEB_CHANNEL_SOURCE_PATH: &str = "agent/channels/adam.rs";

/// One declared source-to-template substitution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredTransform {
    pub before: &'static str,
    pub after: &'static str,
}

/// The declared transforms, keyed by the source path they apply to
/// (eve `FILE_TRANSFORMS`).
pub fn file_transforms() -> BTreeMap<&'static str, Vec<DeclaredTransform>> {
    BTreeMap::from([
        (
            "src/app.rs",
            vec![DeclaredTransform {
                before: "const AGENT_NAME: &str = \"adam-agent\";",
                after: "const AGENT_NAME: &str = \"__ADAM_INIT_APP_NAME__\";",
            }],
        ),
        (
            "index.html",
            vec![DeclaredTransform {
                before: "<title>adam starter</title>",
                after: "<title>__ADAM_INIT_APP_NAME__</title>",
            }],
        ),
        (
            "Cargo.toml",
            vec![DeclaredTransform {
                before: "name = \"adam-web-starter\"",
                after: "name = \"__ADAM_INIT_APP_NAME__\"",
            }],
        ),
    ])
}

/// Applies the declared transforms for `relative_path`.
///
/// eve refuses when a declared `before` is missing or appears more than once,
/// because either means the source moved out from under the generator. That
/// refusal is the whole point of *declaring* the transforms, so it survives.
pub fn apply_declared_transforms(relative_path: &str, source: &str) -> SetupResult<String> {
    let transforms = file_transforms();
    let Some(declared) = transforms.get(relative_path) else {
        return Ok(source.to_string());
    };
    let mut content = source.to_string();
    for transform in declared {
        let occurrences = content.matches(transform.before).count();
        if occurrences != 1 {
            return Err(SetupError::message(format!(
                "Expected one occurrence of {:?} in {relative_path}, found {occurrences}; update the declared scaffold transform.",
                transform.before
            )));
        }
        content = content.replacen(transform.before, transform.after, 1);
    }
    Ok(content)
}

/// Whether a source path is copied into the template
/// (eve `shouldCopySourcePath`).
pub fn should_copy_source_path(relative_path: &str) -> bool {
    let root_entry = relative_path.split('/').next().unwrap_or_default();
    if root_entry.starts_with('.')
        || SOURCE_ONLY_ROOT_ENTRIES.contains(&root_entry)
        || relative_path.ends_with(".rmeta")
    {
        return false;
    }
    // Everything outside `agent/` is app code; inside `agent/`, only the web
    // channel module travels with the template.
    !relative_path.starts_with("agent/")
        || relative_path == WEB_CHANNEL_SOURCE_PATH
        || WEB_CHANNEL_SOURCE_PATH.starts_with(&format!("{relative_path}/"))
}

/// Walks `source_root` and returns every copied path, sorted
/// (eve `discoverSourceFiles`).
pub fn discover_source_files(source_root: &Path) -> SetupResult<Vec<String>> {
    let mut discovered = Vec::new();
    walk(source_root, "", &mut discovered)?;
    discovered.sort();
    Ok(discovered)
}

fn walk(source_root: &Path, relative_directory: &str, out: &mut Vec<String>) -> SetupResult<()> {
    let directory = if relative_directory.is_empty() {
        source_root.to_path_buf()
    } else {
        source_root.join(relative_directory)
    };
    let entries = std::fs::read_dir(&directory)
        .map_err(|error| SetupError::io(format!("read {}", directory.display()), error))?;
    let mut names: Vec<(String, bool)> = Vec::new();
    for entry in entries {
        let entry = entry
            .map_err(|error| SetupError::io(format!("read {}", directory.display()), error))?;
        let name = entry.file_name().to_string_lossy().to_string();
        let is_directory = entry
            .file_type()
            .map(|file_type| file_type.is_dir())
            .unwrap_or(false);
        names.push((name, is_directory));
    }
    names.sort();
    for (name, is_directory) in names {
        let relative_path = if relative_directory.is_empty() {
            name.clone()
        } else {
            format!("{relative_directory}/{name}")
        };
        if !should_copy_source_path(&relative_path) {
            continue;
        }
        if is_directory {
            walk(source_root, &relative_path, out)?;
        } else {
            out.push(relative_path);
        }
    }
    Ok(())
}

/// One dependency specifier split into its name and version
/// (eve `dependencyRecord`).
pub fn dependency_record(specifiers: &[String]) -> SetupResult<BTreeMap<String, String>> {
    let mut record = BTreeMap::new();
    for specifier in specifiers {
        let Some((name, version)) = specifier.rsplit_once('@') else {
            return Err(SetupError::message(format!(
                "The web template has an invalid dependency {specifier}."
            )));
        };
        if name.is_empty() || version.is_empty() {
            return Err(SetupError::message(format!(
                "The web template has an invalid dependency {specifier}."
            )));
        }
        record.insert(name.to_string(), version.to_string());
    }
    Ok(record)
}

/// The rendered template: every copied path mapped to its transformed text.
pub type TemplateFiles = BTreeMap<String, String>;

/// Renders the template from the source app
/// (eve `renderGeneratedModule`).
pub fn render_web_template(source_root: &Path) -> SetupResult<TemplateFiles> {
    let mut files = TemplateFiles::new();
    for relative_path in discover_source_files(source_root)? {
        let path = source_root.join(&relative_path);
        let source = std::fs::read_to_string(&path)
            .map_err(|error| SetupError::io(format!("read {}", path.display()), error))?;
        files.insert(
            relative_path.clone(),
            apply_declared_transforms(&relative_path, &source)?,
        );
    }
    Ok(files)
}

/// What a drift check found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TemplateDrift {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub changed: Vec<String>,
}

impl TemplateDrift {
    pub fn is_clean(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.changed.is_empty()
    }

    /// The message the `--check` mode prints before failing.
    pub fn message(&self, template_root: &Path) -> String {
        let mut lines = vec![format!(
            "{} is stale. Run `cargo xtask generate-web-template`.",
            template_root.display()
        )];
        for path in &self.added {
            lines.push(format!("  + {path}"));
        }
        for path in &self.removed {
            lines.push(format!("  - {path}"));
        }
        for path in &self.changed {
            lines.push(format!("  ~ {path}"));
        }
        lines.join("\n")
    }
}

/// Reads the embedded template directory back off disk.
pub fn read_template_files(template_root: &Path) -> SetupResult<TemplateFiles> {
    if !template_root.exists() {
        return Ok(TemplateFiles::new());
    }
    let mut files = TemplateFiles::new();
    let mut discovered = Vec::new();
    walk_all(template_root, "", &mut discovered)?;
    for relative_path in discovered {
        let path = template_root.join(&relative_path);
        let contents = std::fs::read_to_string(&path)
            .map_err(|error| SetupError::io(format!("read {}", path.display()), error))?;
        files.insert(relative_path, contents);
    }
    Ok(files)
}

fn walk_all(root: &Path, relative_directory: &str, out: &mut Vec<String>) -> SetupResult<()> {
    let directory = if relative_directory.is_empty() {
        root.to_path_buf()
    } else {
        root.join(relative_directory)
    };
    let entries = std::fs::read_dir(&directory)
        .map_err(|error| SetupError::io(format!("read {}", directory.display()), error))?;
    let mut names: Vec<(String, bool)> = Vec::new();
    for entry in entries {
        let entry = entry
            .map_err(|error| SetupError::io(format!("read {}", directory.display()), error))?;
        names.push((
            entry.file_name().to_string_lossy().to_string(),
            entry
                .file_type()
                .map(|file_type| file_type.is_dir())
                .unwrap_or(false),
        ));
    }
    names.sort();
    for (name, is_directory) in names {
        let relative_path = if relative_directory.is_empty() {
            name.clone()
        } else {
            format!("{relative_directory}/{name}")
        };
        if is_directory {
            walk_all(root, &relative_path, out)?;
        } else {
            out.push(relative_path);
        }
    }
    Ok(())
}

/// Compares the rendered template with what is on disk.
pub fn check_web_template(source_root: &Path, template_root: &Path) -> SetupResult<TemplateDrift> {
    let rendered = render_web_template(source_root)?;
    let current = read_template_files(template_root)?;
    let rendered_paths: BTreeSet<&String> = rendered.keys().collect();
    let current_paths: BTreeSet<&String> = current.keys().collect();
    Ok(TemplateDrift {
        added: rendered_paths
            .difference(&current_paths)
            .map(|path| (*path).clone())
            .collect(),
        removed: current_paths
            .difference(&rendered_paths)
            .map(|path| (*path).clone())
            .collect(),
        changed: rendered_paths
            .intersection(&current_paths)
            .filter(|path| rendered.get(**path) != current.get(**path))
            .map(|path| (*path).clone())
            .collect(),
    })
}

/// Writes the rendered template, replacing whatever is there.
pub fn write_web_template(source_root: &Path, template_root: &Path) -> SetupResult<Vec<String>> {
    let rendered = render_web_template(source_root)?;
    if template_root.exists() {
        std::fs::remove_dir_all(template_root).map_err(|error| {
            SetupError::io(format!("remove {}", template_root.display()), error)
        })?;
    }
    let mut written = Vec::new();
    for (relative_path, contents) in &rendered {
        let path = template_root.join(relative_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| SetupError::io(format!("create {}", parent.display()), error))?;
        }
        std::fs::write(&path, contents)
            .map_err(|error| SetupError::io(format!("write {}", path.display()), error))?;
        written.push(relative_path.clone());
    }
    Ok(written)
}

/// The two modes eve's package scripts drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerateMode {
    Write,
    Check,
}

impl GenerateMode {
    /// Parses the argv flag (eve `--write` / `--check`).
    pub fn parse(flag: Option<&str>) -> SetupResult<Self> {
        match flag.unwrap_or("--write") {
            "--write" => Ok(Self::Write),
            "--check" => Ok(Self::Check),
            other => Err(SetupError::message(format!(
                "Usage: generate-web-template [--write|--check] (got {other})."
            ))),
        }
    }
}

/// What one generator run produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenerateOutcome {
    Written { files: Vec<String> },
    Clean,
    Stale { drift: TemplateDrift },
}

/// Runs the generator in either mode.
pub fn generate_web_template(
    mode: GenerateMode,
    source_root: &Path,
    template_root: &Path,
) -> SetupResult<GenerateOutcome> {
    match mode {
        GenerateMode::Write => Ok(GenerateOutcome::Written {
            files: write_web_template(source_root, template_root)?,
        }),
        GenerateMode::Check => {
            let drift = check_web_template(source_root, template_root)?;
            Ok(if drift.is_clean() {
                GenerateOutcome::Clean
            } else {
                GenerateOutcome::Stale { drift }
            })
        }
    }
}

/// Builds the scaffolded agent crate with the injected package manager, so a
/// caller can confirm the generated project compiles before reporting success.
pub async fn build_scaffolded_agent(
    project_root: &Path,
    options: &crate::primitives::run::RunPackageManagerOptions,
) -> crate::primitives::process_result::PackageManagerProcessResult {
    crate::primitives::run::spawn_cargo(
        project_root,
        &["build".to_string(), "--locked".to_string()],
        options,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(root: &Path, relative_path: &str, contents: &str) {
        let path = root.join(relative_path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("mkdir");
        }
        std::fs::write(path, contents).expect("write");
    }

    #[test]
    fn applies_a_declared_transform_exactly_once() {
        let transformed =
            apply_declared_transforms("src/app.rs", "const AGENT_NAME: &str = \"adam-agent\";\n")
                .expect("transform");
        assert!(transformed.contains("__ADAM_INIT_APP_NAME__"));
    }

    #[test]
    fn refuses_a_missing_declared_transform() {
        let error = apply_declared_transforms("src/app.rs", "nothing here").expect_err("refused");
        assert!(error.to_string().contains("found 0"));
    }

    #[test]
    fn refuses_a_duplicated_declared_transform() {
        let source =
            "const AGENT_NAME: &str = \"adam-agent\";\nconst AGENT_NAME: &str = \"adam-agent\";\n";
        let error = apply_declared_transforms("src/app.rs", source).expect_err("refused");
        assert!(error.to_string().contains("found 2"));
    }

    #[test]
    fn leaves_untransformed_paths_alone() {
        assert_eq!(
            apply_declared_transforms("src/other.rs", "body").expect("transform"),
            "body"
        );
    }

    #[test]
    fn copies_app_code_and_the_web_channel_only() {
        assert!(should_copy_source_path("src/app.rs"));
        assert!(should_copy_source_path("index.html"));
        assert!(should_copy_source_path("agent/channels/adam.rs"));
        assert!(!should_copy_source_path("agent/tools/other.rs"));
    }

    #[test]
    fn skips_dotfiles_and_source_only_entries() {
        assert!(!should_copy_source_path(".git/config"));
        assert!(!should_copy_source_path("target/debug/x"));
        assert!(!should_copy_source_path("Cargo.lock"));
        assert!(!should_copy_source_path("README.md"));
        assert!(!should_copy_source_path("build/out.rmeta"));
    }

    #[test]
    fn discovers_copied_source_files_in_sorted_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(dir.path(), "index.html", "<title>adam starter</title>");
        write(dir.path(), "src/app.rs", "body");
        write(dir.path(), "agent/channels/adam.rs", "body");
        write(dir.path(), "agent/tools/skip.rs", "body");
        write(dir.path(), "target/debug/skip", "body");
        let discovered = discover_source_files(dir.path()).expect("discover");
        assert_eq!(
            discovered,
            vec![
                "agent/channels/adam.rs".to_string(),
                "index.html".to_string(),
                "src/app.rs".to_string()
            ]
        );
    }

    #[test]
    fn parses_a_dependency_record() {
        let record = dependency_record(&["leptos@0.7".to_string(), "adam-web@0.1".to_string()])
            .expect("record");
        assert_eq!(record.get("leptos").map(String::as_str), Some("0.7"));
        assert_eq!(record.get("adam-web").map(String::as_str), Some("0.1"));
    }

    #[test]
    fn refuses_an_invalid_dependency_specifier() {
        assert!(dependency_record(&["leptos".to_string()]).is_err());
        assert!(dependency_record(&["@0.7".to_string()]).is_err());
        assert!(dependency_record(&["leptos@".to_string()]).is_err());
    }

    #[test]
    fn writing_then_checking_reports_no_drift() {
        let source = tempfile::tempdir().expect("tempdir");
        let template = tempfile::tempdir().expect("tempdir");
        write(source.path(), "index.html", "<title>adam starter</title>");
        write(
            source.path(),
            "src/app.rs",
            "const AGENT_NAME: &str = \"adam-agent\";",
        );
        let template_root = template.path().join("web");
        let written = write_web_template(source.path(), &template_root).expect("write");
        assert_eq!(written.len(), 2);
        let drift = check_web_template(source.path(), &template_root).expect("check");
        assert!(drift.is_clean());
    }

    #[test]
    fn a_changed_source_file_is_drift() {
        let source = tempfile::tempdir().expect("tempdir");
        let template = tempfile::tempdir().expect("tempdir");
        write(source.path(), "index.html", "<title>adam starter</title>");
        let template_root = template.path().join("web");
        write_web_template(source.path(), &template_root).expect("write");
        write(
            source.path(),
            "index.html",
            "<title>adam starter</title>\n<!-- new -->",
        );
        let drift = check_web_template(source.path(), &template_root).expect("check");
        assert_eq!(drift.changed, vec!["index.html".to_string()]);
        assert!(drift.message(&template_root).contains("is stale"));
    }

    #[test]
    fn a_new_source_file_is_drift() {
        let source = tempfile::tempdir().expect("tempdir");
        let template = tempfile::tempdir().expect("tempdir");
        write(source.path(), "index.html", "<title>adam starter</title>");
        let template_root = template.path().join("web");
        write_web_template(source.path(), &template_root).expect("write");
        write(source.path(), "src/lib.rs", "body");
        let drift = check_web_template(source.path(), &template_root).expect("check");
        assert_eq!(drift.added, vec!["src/lib.rs".to_string()]);
    }

    #[test]
    fn parses_the_generator_mode() {
        assert_eq!(
            GenerateMode::parse(None).expect("mode"),
            GenerateMode::Write
        );
        assert_eq!(
            GenerateMode::parse(Some("--check")).expect("mode"),
            GenerateMode::Check
        );
        assert!(GenerateMode::parse(Some("--oops")).is_err());
    }

    #[test]
    fn generate_reports_clean_and_stale() {
        let source = tempfile::tempdir().expect("tempdir");
        let template = tempfile::tempdir().expect("tempdir");
        write(source.path(), "index.html", "<title>adam starter</title>");
        let template_root = template.path().join("web");
        assert!(matches!(
            generate_web_template(GenerateMode::Write, source.path(), &template_root)
                .expect("generate"),
            GenerateOutcome::Written { .. }
        ));
        assert_eq!(
            generate_web_template(GenerateMode::Check, source.path(), &template_root)
                .expect("generate"),
            GenerateOutcome::Clean
        );
        write(source.path(), "extra.txt", "x");
        assert!(matches!(
            generate_web_template(GenerateMode::Check, source.path(), &template_root)
                .expect("generate"),
            GenerateOutcome::Stale { .. }
        ));
    }
}
