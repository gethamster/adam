//! Read remote refs without discovering or opening a workspace repository.
use adam_definitions::BoxError;
use std::collections::BTreeSet;

pub(crate) struct GitRefsCommand {
    pub argv: Vec<String>,
    pub repository: String,
}

pub(crate) fn validate(argv: &[String]) -> Result<GitRefsCommand, BoxError> {
    if argv.len() < 3 || argv[0] != "git" || argv[1] != "ls-remote" {
        return Err(
            "Supported Git commands use git ls-remote with an explicit GitHub HTTPS repository."
                .into(),
        );
    }
    let mut flags = BTreeSet::new();
    let mut index = 2;
    while let Some(value) = argv.get(index).filter(|value| value.starts_with('-')) {
        if !matches!(
            value.as_str(),
            "--heads" | "--tags" | "--refs" | "--symref" | "--exit-code" | "--quiet"
        ) || !flags.insert(value.clone())
        {
            return Err("Unsupported or repeated ls-remote option; configuration, helpers, remote discovery and server options are disabled.".into());
        }
        index += 1;
    }
    let url = argv
        .get(index)
        .ok_or("ls-remote requires an explicit GitHub HTTPS repository.")?;
    let repository = url.strip_prefix("https://github.com/")
        .and_then(|path| path.strip_suffix(".git"))
        .ok_or("ls-remote requires https://github.com/owner/name.git without credentials, query or fragment.")?;
    let target = crate::declared_target(Some(repository))?;
    if target.repository.as_deref() != Some(repository) {
        return Err("ls-remote requires an exact owner/name GitHub repository.".into());
    }
    index += 1;
    let pattern = argv.get(index);
    if argv.len() > index + 1
        || pattern.is_some_and(|pattern| {
            !(pattern.starts_with("refs/heads/") || pattern.starts_with("refs/tags/"))
                || !crate::signed_commit::valid_ref(pattern)
        })
    {
        return Err(
            "ls-remote accepts at most one literal full refs/heads/... or refs/tags/... ref."
                .into(),
        );
    }
    let mut canonical = vec!["git".into(), "ls-remote".into()];
    canonical.extend(flags);
    canonical.push(url.clone());
    canonical.extend(pattern.cloned());
    Ok(GitRefsCommand {
        argv: canonical,
        repository: repository.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn check(command: &str) -> Result<GitRefsCommand, BoxError> {
        validate(&crate::parse_command(command)?)
    }
    #[test]
    fn canonical_remote_reference_queries_bind_the_literal_github_target() {
        let command = check("git ls-remote --symref --heads --exit-code https://github.com/acme/widgets.git refs/heads/main").unwrap();
        assert_eq!(command.repository, "acme/widgets");
        assert_eq!(
            command.argv,
            [
                "git",
                "ls-remote",
                "--exit-code",
                "--heads",
                "--symref",
                "https://github.com/acme/widgets.git",
                "refs/heads/main"
            ]
        );
        check("git ls-remote https://github.com/acme/widgets.git").unwrap();
        check("git ls-remote --tags --refs https://github.com/acme/widgets.git refs/tags/v1")
            .unwrap();
    }
    #[test]
    fn refuses_other_executors_discovery_helpers_configuration_and_target_drift() {
        for command in [
            "git status",
            "git -c credential.helper=evil ls-remote https://github.com/acme/widgets.git",
            "git ls-remote origin",
            "git ls-remote /workspace/repo",
            "git ls-remote file:///workspace/repo",
            "git ls-remote ssh://git@github.com/acme/widgets.git",
            "git ls-remote https://evil.test/acme/widgets.git",
            "git ls-remote https://token@github.com/acme/widgets.git",
            "git ls-remote https://github.com/acme/widgets.git?x=y",
            "git ls-remote https://github.com/acme/widgets.git#branch",
            "git ls-remote https://github.com/acme/widgets.git/../other.git",
            "git ls-remote --upload-pack=/workspace/helper https://github.com/acme/widgets.git",
            "git ls-remote --server-option=secret https://github.com/acme/widgets.git",
            "git ls-remote --get-url https://github.com/acme/widgets.git",
            "git ls-remote --heads --heads https://github.com/acme/widgets.git",
            "git ls-remote https://github.com/acme/widgets.git --heads",
            "git ls-remote https://github.com/acme/widgets.git refs/heads/a refs/heads/b",
            "git ls-remote https://github.com/acme/widgets.git 'refs/heads/*'",
        ] {
            assert!(check(command).is_err(), "{command}");
        }
    }
}
