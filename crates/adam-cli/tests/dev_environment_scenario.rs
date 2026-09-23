//! Port of eve's `test/scenarios/dev-environment.scenario.test.ts` ("loadDevelopmentEnvironmentFiles").
//!
//! eve loads the files into its own process environment; adam's CLI never mutates its
//! environment, so [`development_environment`] returns the variables the files contribute (what
//! `adam build`/`dev`/`eval` hand the processes they spawn), with the "shell" represented by the
//! set of variables the parent already defines.

use adam_cli::dev_environment::development_environment;

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let files = [
        (
            ".env",
            "EVE_DEV_DEFAULT_ONLY=from-env\nEVE_DEV_SHARED=from-env\nEVE_DEV_SHELL_ONLY=from-env",
        ),
        (
            ".env.development",
            "EVE_DEV_DEVELOPMENT_ONLY=from-development",
        ),
        (
            ".env.local",
            "EVE_DEV_LOCAL_ONLY=from-local\nEVE_DEV_SHARED=from-local",
        ),
        (
            ".env.development.local",
            "EVE_DEV_DEVELOPMENT_LOCAL_ONLY=from-development-local",
        ),
    ];
    for (name, content) in files {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    dir
}

#[test]
fn loads_local_development_env_files_in_precedence_order_without_overwriting_shell_vars() {
    let fixture = fixture();
    // `EVE_DEV_SHELL_ONLY=from-shell` is already set in the parent shell.
    let environment = development_environment(fixture.path(), &|key| key == "EVE_DEV_SHELL_ONLY");
    let value = |key: &str| {
        environment
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    };

    assert_eq!(
        value("EVE_DEV_DEVELOPMENT_LOCAL_ONLY"),
        Some("from-development-local")
    );
    assert_eq!(value("EVE_DEV_LOCAL_ONLY"), Some("from-local"));
    assert_eq!(value("EVE_DEV_DEVELOPMENT_ONLY"), Some("from-development"));
    assert_eq!(value("EVE_DEV_DEFAULT_ONLY"), Some("from-env"));
    assert_eq!(value("EVE_DEV_SHARED"), Some("from-local"));
    // The shell's own value wins: the files contribute nothing for it.
    assert_eq!(value("EVE_DEV_SHELL_ONLY"), None);
}
