//! Ports eve's `cli/commands/init-git.scenario.test.ts` case "retains an initialized repository
//! when the initial commit fails" (`withoutGitIdentity`). A process-env write is only safe when
//! nothing else in the process reads the environment concurrently (see
//! `adam-evals/tests/datadog_project_env.rs`), so this lives in its own test binary as its only
//! test rather than in `git_init.rs`'s own `mod tests`, which runs several other tests that
//! themselves spawn real `git` processes.
//!
//! eve isolates `git` from any identity the host machine has configured via
//! `GIT_CONFIG_COUNT`/`KEY_0`/`VALUE_0` (`user.useConfigOnly`), an empty `GIT_CONFIG_GLOBAL`, and
//! `GIT_CONFIG_NOSYSTEM`, then deletes `EMAIL`/`GIT_AUTHOR_*`/`GIT_COMMITTER_*` and points `HOME`
//! at a scratch directory, so the commit stage deterministically has no identity to fall back on.

use std::path::Path;

use adam_setup::scaffold::git_init::{GitInitResult, GitInitStage, try_initialize_git};

fn write(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, contents).unwrap();
}

#[test]
#[allow(clippy::disallowed_methods)]
fn retains_an_initialized_repository_when_the_initial_commit_fails() {
    let project = tempfile::tempdir().expect("project tempdir");
    let home = tempfile::tempdir().expect("home tempdir");
    write(&project.path().join("README.md"), "hello\n");

    let isolated_config = project.path().join("gitconfig");
    write(&isolated_config, "");

    // SAFETY: this binary holds exactly one test, so no other thread reads the environment.
    unsafe {
        std::env::set_var("GIT_CONFIG_COUNT", "1");
        std::env::set_var("GIT_CONFIG_KEY_0", "user.useConfigOnly");
        std::env::set_var("GIT_CONFIG_VALUE_0", "true");
        std::env::set_var("GIT_CONFIG_GLOBAL", &isolated_config);
        std::env::set_var("GIT_CONFIG_NOSYSTEM", "1");
        std::env::set_var("HOME", home.path());
        std::env::remove_var("EMAIL");
        std::env::remove_var("GIT_AUTHOR_EMAIL");
        std::env::remove_var("GIT_AUTHOR_NAME");
        std::env::remove_var("GIT_COMMITTER_EMAIL");
        std::env::remove_var("GIT_COMMITTER_NAME");
    }

    let result = try_initialize_git(project.path());

    // SAFETY: as above.
    unsafe {
        std::env::remove_var("GIT_CONFIG_COUNT");
        std::env::remove_var("GIT_CONFIG_KEY_0");
        std::env::remove_var("GIT_CONFIG_VALUE_0");
        std::env::remove_var("GIT_CONFIG_GLOBAL");
        std::env::remove_var("GIT_CONFIG_NOSYSTEM");
        std::env::remove_var("HOME");
    }

    assert!(
        matches!(
            &result,
            GitInitResult::Failed {
                repository_initialized: true,
                stage: GitInitStage::Commit,
                ..
            }
        ),
        "{result:?}"
    );
    assert!(project.path().join(".git").exists());
}
