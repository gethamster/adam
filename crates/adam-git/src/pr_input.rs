//! Explicit pull-request commands never discover repositories, read files, or push branches.
use adam_definitions::BoxError;
use std::collections::BTreeMap;

pub(crate) struct PullRequestCommand {
    pub argv: Vec<String>,
    pub repository: String,
    pub creates: bool,
}

pub(crate) fn validate(argv: &[String]) -> Result<PullRequestCommand, BoxError> {
    let action = argv.get(2).map(String::as_str).unwrap_or_default();
    if argv.len() < 3
        || argv[0] != "gh"
        || argv[1] != "pr"
        || !matches!(action, "list" | "view" | "create")
    {
        return Err("Supported pull-request commands are gh pr list, view, and create.".into());
    }
    let mut index = 3;
    let number = if action == "view" {
        let number = argv
            .get(index)
            .ok_or("PR view requires a positive numeric pull-request number.")?;
        if number.parse::<u64>().ok().filter(|n| *n > 0).is_none()
            || !number.bytes().all(|b| b.is_ascii_digit())
        {
            return Err("PR view requires a positive numeric pull-request number.".into());
        }
        index += 1;
        Some(number.clone())
    } else {
        None
    };
    let mut values = BTreeMap::new();
    let mut draft = false;
    while index < argv.len() {
        let (flag, inline) = argv[index]
            .split_once('=')
            .map_or((argv[index].as_str(), None), |(flag, value)| {
                (flag, Some(value))
            });
        if action == "create" && flag == "--draft" && inline.is_none() && !draft {
            draft = true;
            index += 1;
            continue;
        }
        let allowed = flag == "--repo"
            || match action {
                "list" => matches!(flag, "--json" | "--limit" | "--state"),
                "view" => flag == "--json",
                "create" => matches!(flag, "--head" | "--base" | "--title" | "--body"),
                _ => false,
            };
        if !allowed {
            return Err("Unsupported pull-request option; repository discovery, files, editors, templates, host overrides, and automatic push/fork are disabled.".into());
        }
        let value = if let Some(value) = inline {
            value
        } else {
            index += 1;
            argv.get(index)
                .map(String::as_str)
                .ok_or("Pull-request option requires a value.")?
        };
        if values.insert(flag.to_owned(), value.to_owned()).is_some() {
            return Err("Repeated pull-request options are not supported.".into());
        }
        index += 1;
    }
    let repository = values
        .get("--repo")
        .ok_or("Pull-request commands require explicit --repo owner/name.")?;
    let target = crate::declared_target(Some(repository))?;
    if target.repository.as_deref() != Some(repository.as_str()) {
        return Err(
            "Pull-request --repo requires exact owner/name without a host, URL, or .git suffix."
                .into(),
        );
    }
    if action == "create" {
        for flag in ["--head", "--base"] {
            if !values
                .get(flag)
                .is_some_and(|value| crate::signed_commit::valid_ref(value))
            {
                return Err(
                    "PR create requires explicit same-repository --head and --base branch names."
                        .into(),
                );
            }
        }
        for flag in ["--title", "--body"] {
            if !values.get(flag).is_some_and(|value| {
                !value.trim().is_empty()
                    && !value
                        .chars()
                        .any(|c| c.is_control() && c != '\n' && c != '\t')
            }) {
                return Err("PR create requires explicit nonempty --title and --body text.".into());
            }
        }
    } else {
        let fields = values
            .get("--json")
            .ok_or("PR list and view require explicit --json fields.")?;
        if fields.split(',').any(|field| {
            !matches!(
                field,
                "number"
                    | "title"
                    | "url"
                    | "state"
                    | "isDraft"
                    | "baseRefName"
                    | "headRefName"
                    | "body"
            )
        }) {
            return Err("Unsupported PR JSON field; use number,title,url,state,isDraft,baseRefName,headRefName,body.".into());
        }
        if values.get("--limit").is_some_and(|limit| {
            limit
                .parse::<u32>()
                .ok()
                .filter(|n| (1..=100).contains(n))
                .is_none()
        }) {
            return Err("PR list limit must be between 1 and 100.".into());
        }
        if values
            .get("--state")
            .is_some_and(|state| !matches!(state.as_str(), "open" | "closed" | "merged" | "all"))
        {
            return Err("Unsupported PR list state.".into());
        }
    }
    let repository = repository.clone();
    let mut argv = vec!["gh".into(), "pr".into(), action.into()];
    argv.extend(number);
    // Inline values prevent title/body text beginning with '-' from becoming options.
    argv.extend(
        values
            .into_iter()
            .map(|(flag, value)| format!("{flag}={value}")),
    );
    if draft {
        argv.push("--draft".into());
    }
    Ok(PullRequestCommand {
        argv,
        repository,
        creates: action == "create",
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn check(command: &str) -> Result<PullRequestCommand, BoxError> {
        validate(&crate::parse_command(command)?)
    }
    #[test]
    fn explicit_pr_commands_canonicalize_actual_arguments() {
        for command in [
            "gh pr list --repo acme/widgets --json number,title --limit 10 --state all",
            "gh pr view 12 --repo=acme/widgets --json=number,url",
            "gh pr create --repo acme/widgets --head feature --base main --title '-draft title' --body 'Body\nparagraph' --draft",
        ] {
            let parsed = check(command).unwrap();
            assert_eq!(parsed.repository, "acme/widgets");
            assert!(parsed.argv.contains(&"--repo=acme/widgets".into()));
        }
        assert!(
            check("gh pr create --repo acme/widgets --head feature --base main --title t --body b")
                .unwrap()
                .creates
        );
    }
    #[test]
    fn refuses_implicit_targets_files_push_fork_and_unbounded_reads() {
        for command in [
            "gh pr list --json number",
            "gh pr list --repo acme/widgets",
            "gh pr list --repo acme/widgets --json number --limit 101",
            "gh pr list --repo acme/widgets --json number --jq .",
            "gh pr view https://github.com/acme/widgets/pull/1 --repo acme/widgets --json number",
            "gh pr view 0 --repo acme/widgets --json number",
            "gh pr create --repo acme/widgets --base main --title t --body b",
            "gh pr create --repo acme/widgets --head other:feature --base main --title t --body b",
            "gh pr create --repo acme/widgets --head feature --base main --title t --body-file /proc/self/environ",
            "gh pr create --repo acme/widgets --head feature --base main --title t --body b --fill",
            "gh pr list --repo github.com/acme/widgets --json number",
            "gh pr list --repo acme/widgets.git --json number",
            "gh pr list --repo acme/widgets --repo acme/other --json number",
        ] {
            assert!(check(command).is_err(), "{command}");
        }
    }
}
