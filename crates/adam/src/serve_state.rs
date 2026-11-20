//! Development storage roots, independent from the authored application and its credentials.

use std::ffi::OsStr;
use std::path::{Component, Path, PathBuf};

use adam_compiler::artifacts::CompilerArtifactLocations;

use super::BoxError;

/// Runtime-owned development storage, set by the local eval spawner for each target.
pub const DEV_STATE_DIR_ENV: &str = "ADAM_DEV_STATE_DIR";

pub(crate) fn from_environment(
    app_root: &Path,
    development: bool,
) -> Result<Option<PathBuf>, BoxError> {
    resolve(
        app_root,
        development,
        std::env::var_os(DEV_STATE_DIR_ENV).as_deref(),
    )
}

fn resolve(
    app_root: &Path,
    development: bool,
    value: Option<&OsStr>,
) -> Result<Option<PathBuf>, BoxError> {
    if !development {
        return Ok(None);
    }
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    Ok(Some(std::path::absolute(app_root.join(value))?))
}

pub(crate) fn path_text(root: &Path) -> Result<&str, BoxError> {
    root.to_str()
        .ok_or_else(|| "The development state directory must be a UTF-8 path.".into())
}

pub(crate) fn artifact_locations(root: &Path) -> Result<CompilerArtifactLocations, BoxError> {
    let artifacts = root.join(".adam");
    let root = path_text(&artifacts)?.to_string();
    Ok(CompilerArtifactLocations {
        published_root: root.clone(),
        write_root: root,
    })
}

pub(crate) fn database_path(root: &Path) -> PathBuf {
    root.join(".adam").join("adam.db")
}

/// A workspace member can own only one child directory, never escape the eval's state root.
pub(crate) fn member_directory(root: &Path, name: &str) -> Result<PathBuf, BoxError> {
    let mut components = Path::new(name).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err("A workspace member must name one development state directory.".into());
    }
    Ok(root.join("agents").join(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicit_development_override_changes_the_storage_root() {
        let app = Path::new("/project/agent");
        assert_eq!(resolve(app, true, None).unwrap(), None);
        assert_eq!(resolve(app, true, Some(OsStr::new(""))).unwrap(), None);
        assert_eq!(
            resolve(app, false, Some(OsStr::new("/private/eval"))).unwrap(),
            None
        );
        assert_eq!(
            resolve(app, true, Some(OsStr::new("/private/eval"))).unwrap(),
            Some(PathBuf::from("/private/eval"))
        );
        assert_eq!(
            resolve(app, true, Some(OsStr::new(".adam/eval-servers/one"))).unwrap(),
            Some(app.join(".adam/eval-servers/one"))
        );
    }

    #[test]
    fn relative_roots_are_resolved_once_before_workspace_propagation() {
        let root = resolve(Path::new("agent"), true, Some(OsStr::new("runtime")))
            .unwrap()
            .unwrap();
        assert!(root.is_absolute());
        let member = member_directory(&root, "a").unwrap();
        assert_eq!(
            resolve(Path::new("agent/agents/a"), true, Some(member.as_os_str()))
                .unwrap()
                .unwrap(),
            member
        );
    }

    #[test]
    fn compile_and_journal_paths_are_owned_without_changing_the_authored_root() {
        let app = Path::new("/project/agent");
        let state = resolve(app, true, Some(OsStr::new("/private/eval")))
            .unwrap()
            .unwrap();
        let locations = artifact_locations(&state).unwrap();
        assert_eq!(locations.write_root, "/private/eval/.adam");
        assert_eq!(locations.published_root, locations.write_root);
        let paths = adam_compiler::artifacts::resolve_compiler_artifact_paths_at(
            app.to_str().unwrap(),
            &locations.published_root,
        );
        assert_eq!(paths.app_root, app.to_str().unwrap());
        assert_eq!(
            paths.compiled_manifest_path,
            "/private/eval/.adam/compile/compiled-agent-manifest.json"
        );
        assert_eq!(database_path(&state), state.join(".adam/adam.db"));
    }

    #[test]
    fn workspace_members_have_distinct_compile_trace_and_journal_roots() {
        let root = Path::new("/private/eval");
        let a = member_directory(root, "a").unwrap();
        let b = member_directory(root, "b").unwrap();
        assert_eq!(a, root.join("agents/a"));
        assert_eq!(b, root.join("agents/b"));
        assert_ne!(
            artifact_locations(&a).unwrap(),
            artifact_locations(&b).unwrap()
        );
        assert_ne!(database_path(&a), database_path(&b));
        assert_ne!(a.join(".adam/traces"), b.join(".adam/traces"));
        for invalid in ["", ".", "..", "../other", "/outside", "a/b"] {
            assert!(member_directory(root, invalid).is_err(), "{invalid}");
        }
    }
}
