//! Extension crate scaffolding, port of the SHAPE eve's `cli/commands/extension-init.ts` produces
//! (ignoring its npm/pnpm-install, git-init, and TTY-progress portions, none of which have an
//! adam/Rust equivalent — `cargo build` is the "install" step; there's no separate
//! dependency-install phase to shell out to, and this crate does no TTY output at all).

use std::path::{Path, PathBuf};

use minijinja::Environment;

use crate::error::InitError;

const CARGO_TOML_TEMPLATE: &str = include_str!("../templates/Cargo.toml.jinja");
const BUILD_RS_TEMPLATE: &str = include_str!("../templates/build.rs.jinja");
const LIB_RS_TEMPLATE: &str = include_str!("../templates/src/lib.rs.jinja");
const EXTENSION_RS_TEMPLATE: &str = include_str!("../templates/extension.rs.jinja");
const GITIGNORE_TEMPLATE: &str = include_str!("../templates/.gitignore.jinja");

/// Entries a scaffold may coexist with in an otherwise-empty target directory
/// (`ALLOWED_CREATE_IN_PLACE_ENTRIES` / `blockingCreateInPlaceEntries` in eve's
/// `setup/scaffold/create-in-place.ts`, trimmed of Node-version-manager files `.node-version` and
/// `.nvmrc` — adam ships no Node tooling to prime — and its `isSharedMiseEntry` mise.*.toml/.lock
/// pattern, kept as a plain substring check since one extra allowed name doesn't warrant a whole
/// dependency).
const ALLOWED_CREATE_IN_PLACE_ENTRIES: &[&str] = &[
    ".DS_Store",
    ".git",
    ".gitkeep",
    ".hg",
    ".protolock",
    ".prototools",
    ".tool-versions",
    "devenv.lock",
    "devenv.nix",
    "devenv.yaml",
    "devbox.json",
    "devbox.lock",
    "flake.lock",
    "flake.nix",
];

fn is_shared_mise_entry(entry: &str) -> bool {
    let filename = entry.strip_prefix('.').unwrap_or(entry);
    let mut segments = filename.split('.');
    let Some(first) = segments.next() else {
        return false;
    };
    if first != "mise" {
        return false;
    }
    let rest: Vec<&str> = segments.collect();
    let Some((extension, variants)) = rest.split_last() else {
        return false;
    };
    (*extension == "toml" || *extension == "lock")
        && variants
            .iter()
            .all(|variant| !variant.is_empty() && *variant != "local")
}

fn blocking_create_in_place_entries(entries: &[String]) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| {
            !ALLOWED_CREATE_IN_PLACE_ENTRIES.contains(&entry.as_str())
                && !is_shared_mise_entry(entry)
        })
        .cloned()
        .collect()
}

fn assert_can_scaffold_in_place(target_dir: &Path) -> Result<(), InitError> {
    let entries: Vec<String> = match std::fs::read_dir(target_dir) {
        Ok(read_dir) => read_dir
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(InitError::Io(error)),
    };
    let blocking = blocking_create_in_place_entries(&entries);
    if blocking.is_empty() {
        return Ok(());
    }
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
    Err(InitError::message(format!(
        "Cannot create project in {} because it is not empty. Found: {visible}{suffix}. Use an empty directory.",
        target_dir.display()
    )))
}

/// Options for [`init_extension`].
#[derive(Clone, Debug)]
pub struct InitOptions {
    pub crate_name: String,
}

/// Result of [`init_extension`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitOutcome {
    pub crate_root: PathBuf,
    pub files: Vec<PathBuf>,
}

/// Scaffolds a new extension crate at `target_dir` (created if missing; must otherwise be empty
/// save for the harmless entries in [`ALLOWED_CREATE_IN_PLACE_ENTRIES`]).
pub fn init_extension(target_dir: &Path, options: InitOptions) -> Result<InitOutcome, InitError> {
    assert_can_scaffold_in_place(target_dir)?;
    std::fs::create_dir_all(target_dir)?;

    let mut env = Environment::new();
    env.add_template("Cargo.toml", CARGO_TOML_TEMPLATE)?;
    env.add_template("build.rs", BUILD_RS_TEMPLATE)?;
    env.add_template("src/lib.rs", LIB_RS_TEMPLATE)?;
    env.add_template("extension.rs", EXTENSION_RS_TEMPLATE)?;
    env.add_template(".gitignore", GITIGNORE_TEMPLATE)?;

    let context = minijinja::context! { crate_name => options.crate_name };
    let rendered: Vec<(&str, String)> = [
        ("Cargo.toml", "Cargo.toml"),
        ("build.rs", "build.rs"),
        ("src/lib.rs", "src/lib.rs"),
        ("extension.rs", "extension/extension.rs"),
        (".gitignore", ".gitignore"),
    ]
    .into_iter()
    .map(|(template, target)| -> Result<(&str, String), InitError> {
        let rendered = env.get_template(template)?.render(&context)?;
        Ok((target, rendered))
    })
    .collect::<Result<_, _>>()?;

    let mut files = Vec::with_capacity(rendered.len());
    for (relative, contents) in rendered {
        let path = target_dir.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&path, contents)?;
        files.push(path);
    }

    Ok(InitOutcome {
        crate_root: target_dir.to_path_buf(),
        files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scaffolds_into_an_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("acme-crm");
        let outcome = init_extension(
            &target,
            InitOptions {
                crate_name: "acme-crm".to_string(),
            },
        )
        .unwrap();
        assert_eq!(outcome.files.len(), 5);
        for file in &outcome.files {
            assert!(file.exists(), "{file:?} should exist");
        }
        let cargo_toml = std::fs::read_to_string(target.join("Cargo.toml")).unwrap();
        assert!(cargo_toml.contains("name = \"acme-crm\""));
        assert!(cargo_toml.contains("links = \"acme-crm\""));
        assert!(target.join("extension/extension.rs").exists());
    }

    #[test]
    fn scaffolds_in_place_over_a_directory_with_only_harmless_entries() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".gitkeep"), "").unwrap();
        std::fs::create_dir_all(dir.path().join(".git")).unwrap();
        init_extension(
            dir.path(),
            InitOptions {
                crate_name: "acme-crm".to_string(),
            },
        )
        .unwrap();
        assert!(dir.path().join("Cargo.toml").exists());
    }

    #[test]
    fn refuses_to_scaffold_into_a_non_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("README.md"), "hi").unwrap();
        let error = init_extension(
            dir.path(),
            InitOptions {
                crate_name: "acme-crm".to_string(),
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("is not empty"));
    }

    #[test]
    fn recognizes_shared_mise_entries() {
        assert!(is_shared_mise_entry("mise.toml"));
        assert!(!is_shared_mise_entry("mise.local.toml"));
        assert!(is_shared_mise_entry(".mise.lock"));
        assert!(!is_shared_mise_entry("miseconfig.toml"));
    }
}
