//! One explicit HTTPS branch fetch; neither a remote alias nor an arbitrary refspec.
use adam_definitions::BoxError;

#[derive(Clone)]
pub(crate) struct GitFetchCommand {
    pub argv: Vec<String>,
    pub repository: String,
    pub url: String,
    pub reference: String,
}

pub(crate) fn validate(argv: &[String]) -> Result<GitFetchCommand, BoxError> {
    if argv.len() != 4 || argv[0] != "git" || argv[1] != "fetch" {
        return Err("Use git fetch https://github.com/owner/name.git refs/heads/branch without additional options or destinations.".into());
    }
    // Reuse the canonical literal-URL repository validation, not its command grammar.
    let query =
        crate::git_refs_input::validate(&["git".into(), "ls-remote".into(), argv[2].clone()])?;
    let reference = &argv[3];
    if reference.len() > 256
        || !reference
            .strip_prefix("refs/heads/")
            .is_some_and(|branch| !branch.is_empty())
        || !crate::signed_commit::valid_ref(reference)
    {
        return Err("Fetch requires one bounded literal refs/heads/branch, without wildcards, source/destination mappings or revision expressions.".into());
    }
    Ok(GitFetchCommand {
        argv: argv.to_vec(),
        repository: query.repository,
        url: argv[2].clone(),
        reference: reference.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn accepts_only_an_explicit_https_repository_and_one_full_branch_ref() {
        let value = validate(
            &crate::parse_command(
                "git fetch https://github.com/acme/widgets.git refs/heads/topic/work",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(value.repository, "acme/widgets");
        assert_eq!(value.reference, "refs/heads/topic/work");
        for command in [
            "git fetch origin main",
            "git fetch https://evil.test/acme/widgets.git refs/heads/main",
            "git fetch https://token@github.com/acme/widgets.git refs/heads/main",
            "git fetch https://github.com/acme/widgets.git refs/heads/../main",
            "git fetch https://github.com/acme/widgets.git refs/tags/v1",
            "git fetch https://github.com/acme/widgets.git refs/heads/main:refs/heads/main",
            "git fetch https://github.com/acme/widgets.git refs/heads/*",
            "git fetch https://github.com/acme/widgets.git main",
            "git fetch --all https://github.com/acme/widgets.git refs/heads/main",
            "git fetch https://github.com/acme/widgets.git refs/heads/main --depth=1",
            "git fetch https://github.com/acme/widgets.git refs/heads/main refs/heads/other",
            "git fetch https://github.com/acme/widgets.git refs/heads/",
        ] {
            assert!(
                validate(&crate::parse_command(command).unwrap()).is_err(),
                "{command}"
            );
        }
    }
}
