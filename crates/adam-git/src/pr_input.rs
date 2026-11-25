//! Explicit issue and pull-request commands never discover repositories or read local files.
use adam_definitions::BoxError;
use std::collections::BTreeMap;

pub(crate) struct RepositoryCommand {
    pub argv: Vec<String>,
    pub repository: String,
    pub mutates: bool,
}

pub(crate) fn validate(argv: &[String]) -> Result<RepositoryCommand, BoxError> {
    let action = argv.get(2).map(String::as_str).unwrap_or_default();
    let resource = argv.get(1).map(String::as_str).unwrap_or_default();
    let pull_request = resource == "pr";
    if argv.len() < 3
        || argv[0] != "gh"
        || !matches!(resource, "pr" | "issue")
        || !matches!(
            action,
            "list"
                | "view"
                | "create"
                | "edit"
                | "comment"
                | "close"
                | "reopen"
                | "diff"
                | "checks"
                | "merge"
        )
    {
        return Err("Supported issue and pull-request commands are list, view, create, edit, comment, close, reopen, and PR diff/checks/merge.".into());
    }
    if !pull_request && matches!(action, "diff" | "checks" | "merge") {
        return Err("Diff, checks and merge require a pull request.".into());
    }
    let mut index = 3;
    let number = if !matches!(action, "list" | "create") {
        let number = argv
            .get(index)
            .ok_or("This command requires one positive numeric issue or pull-request number.")?;
        if number.parse::<u64>().ok().filter(|n| *n > 0).is_none()
            || !number.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(
                "This command requires one positive numeric issue or pull-request number.".into(),
            );
        }
        index += 1;
        Some(number.clone())
    } else {
        None
    };
    let mut values = BTreeMap::new();
    let mut draft = false;
    let mut switches = std::collections::BTreeSet::new();
    while index < argv.len() {
        let (flag, inline) = argv[index]
            .split_once('=')
            .map_or((argv[index].as_str(), None), |(flag, value)| {
                (flag, Some(value))
            });
        if pull_request && action == "create" && flag == "--draft" && inline.is_none() && !draft {
            draft = true;
            index += 1;
            continue;
        }
        if ((action == "diff" && matches!(flag, "--patch" | "--name-only"))
            || (action == "checks" && flag == "--required")
            || (action == "merge" && matches!(flag, "--merge" | "--squash" | "--rebase")))
            && inline.is_none()
        {
            if !switches.insert(flag.to_string())
                || (matches!(action, "diff" | "merge") && switches.len() > 1)
            {
                return Err("Repeated or conflicting PR options are not supported.".into());
            }
            index += 1;
            continue;
        }
        let allowed = flag == "--repo"
            || match action {
                "list" => matches!(flag, "--json" | "--limit" | "--state"),
                "view" => flag == "--json",
                "diff" => flag == "--color",
                "merge" => flag == "--match-head-commit",
                "create" => {
                    matches!(flag, "--title" | "--body")
                        || (pull_request && matches!(flag, "--head" | "--base"))
                }
                "edit" => matches!(flag, "--title" | "--body"),
                "comment" => flag == "--body",
                _ => false,
            };
        if !allowed {
            return Err("Unsupported repository command option; discovery, files, editors, templates, host overrides, and automatic push/fork are disabled.".into());
        }
        let value = if let Some(value) = inline {
            value
        } else {
            index += 1;
            argv.get(index)
                .map(String::as_str)
                .ok_or("Repository command option requires a value.")?
        };
        if values.insert(flag.to_owned(), value.to_owned()).is_some() {
            return Err("Repeated repository command options are not supported.".into());
        }
        index += 1;
    }
    let repository = values
        .get("--repo")
        .ok_or("Repository commands require explicit --repo owner/name.")?;
    let target = crate::declared_target(Some(repository))?;
    if target.repository.as_deref() != Some(repository.as_str()) {
        return Err(
            "Repository command --repo requires exact owner/name without a host, URL, or .git suffix."
                .into(),
        );
    }
    let repository = repository.clone();
    if matches!(action, "create" | "edit" | "comment") {
        for flag in ["--head", "--base"]
            .into_iter()
            .filter(|_| pull_request && action == "create")
        {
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
        let required: &[&str] = match action {
            "create" => &["--title", "--body"],
            "comment" => &["--body"],
            _ => &[],
        };
        if required.iter().any(|flag| !values.contains_key(*flag))
            || (action == "edit"
                && !values.contains_key("--title")
                && !values.contains_key("--body"))
        {
            return Err("Supply literal title/body for create, body for comment, or at least one title/body field for edit.".into());
        }
        for value in ["--title", "--body"]
            .into_iter()
            .filter_map(|flag| values.get(flag))
        {
            if value.trim().is_empty()
                || value
                    .chars()
                    .any(|c| c.is_control() && c != '\n' && c != '\t')
            {
                return Err(
                    "Repository title and body values must be nonempty literal text.".into(),
                );
            }
        }
    } else if action == "merge" {
        if switches.len() != 1
            || !values.get("--match-head-commit").is_some_and(|head| {
                head.len() == 40
                    && head.bytes().all(|byte| byte.is_ascii_hexdigit())
                    && head.bytes().any(|byte| byte != b'0')
            })
        {
            return Err("PR merge requires a full nonzero 40-digit expected head SHA and exactly one merge method.".into());
        }
    } else if action == "diff" {
        if values.get("--color").is_some_and(|color| color != "never") {
            return Err("PR diff requires --color=never.".into());
        }
        values.insert("--color".into(), "never".into());
    } else if matches!(action, "list" | "view") {
        let fields = values
            .get("--json")
            .ok_or("List and view require explicit --json fields.")?;
        if fields.split(',').any(|field| {
            !matches!(field, "number" | "title" | "url" | "state" | "body")
                && !(pull_request && matches!(field, "isDraft" | "baseRefName" | "headRefName"))
        }) {
            return Err("Unsupported JSON field; use number,title,url,state,body; PR commands also allow isDraft,baseRefName,headRefName.".into());
        }
        if values.get("--limit").is_some_and(|limit| {
            limit
                .parse::<u32>()
                .ok()
                .filter(|n| (1..=100).contains(n))
                .is_none()
        }) {
            return Err("List limit must be between 1 and 100.".into());
        }
        if values.get("--state").is_some_and(|state| {
            !(matches!(state.as_str(), "open" | "closed" | "all")
                || (pull_request && state == "merged"))
        }) {
            return Err("Unsupported list state.".into());
        }
    }
    let mut argv = vec!["gh".into(), resource.into(), action.into()];
    argv.extend(number);
    // Inline values prevent title/body text beginning with '-' from becoming options.
    argv.extend(
        values
            .into_iter()
            .map(|(flag, value)| format!("{flag}={value}")),
    );
    argv.extend(switches);
    if draft {
        argv.push("--draft".into());
    }
    Ok(RepositoryCommand {
        argv,
        repository,
        mutates: !matches!(action, "list" | "view" | "diff" | "checks"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn check(command: &str) -> Result<RepositoryCommand, BoxError> {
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
                .mutates
        );
    }
    #[test]
    fn explicit_issue_commands_keep_resource_specific_options_and_literal_text() {
        for command in [
            "gh issue list --repo acme/widgets --json number,title --state all --limit 100",
            "gh issue view 12 --repo=acme/widgets --json=number,url,body",
            "gh issue create --repo acme/widgets --title '-title' --body 'Body\nparagraph'",
        ] {
            let command = check(command).unwrap();
            assert_eq!(command.argv[1], "issue");
            assert_eq!(command.repository, "acme/widgets");
            assert!(command.argv.contains(&"--repo=acme/widgets".into()));
        }
        for command in [
            "gh issue list --json number",
            "gh issue list --repo acme/widgets --json number --limit 101",
            "gh issue list --repo acme/widgets --json number --state merged",
            "gh issue list --repo acme/widgets --json isDraft",
            "gh issue view https://github.com/other/repo/issues/1 --repo acme/widgets --json number",
            "gh issue view 0 --repo acme/widgets --json number",
            "gh issue create --repo acme/widgets --title t --body-file /proc/self/environ",
            "gh issue create --repo acme/widgets --title t --body b --template bug",
            "gh issue create --repo acme/widgets --title t --body b --draft",
            "gh issue create --repo acme/widgets --title t --body b --head feature",
            "gh issue create --repo acme/widgets --title t --body b --web",
            "gh issue create --repo acme/widgets --title t",
            "gh issue list --repo other.example/acme/widgets --json number",
            "gh issue list --repo acme/widgets --repo acme/other --json number",
            "gh issue list --repo acme/widgets --json number --jq .",
        ] {
            assert!(check(command).is_err(), "{command}");
        }
        assert!(
            check("gh issue create --repo acme/widgets --title t --body b")
                .unwrap()
                .mutates
        );
    }
    #[test]
    fn mutations_require_one_numeric_item_and_single_literal_action() {
        for resource in ["issue", "pr"] {
            for action in [
                "edit 3 --title '-literal'",
                "edit 3 --body 'Body\nparagraph'",
                "comment 3 --body 'Literal comment'",
                "close 3",
                "reopen 3",
            ] {
                let parsed = check(&format!("gh {resource} {action} --repo acme/widgets")).unwrap();
                assert!(parsed.mutates);
                assert_eq!(parsed.argv[3], "3");
            }
            for action in [
                "edit 3",
                "edit 3 4 --title t",
                "edit topic --title t",
                "edit 3 --title ''",
                "edit 3 --body-file /proc/self/environ",
                "edit 3 --attach /private/file",
                "edit 3 --add-assignee @me",
                "comment 3",
                "comment 3 --body ''",
                "comment 3 --body-file /private/file",
                "comment 3 --body b --edit-last",
                "comment 3 --body b --delete-last",
                "close 3 --delete-branch",
                "close 3 --comment b",
                "close 3 --reason duplicate",
                "reopen 3 --comment b",
                "reopen 3 --web",
                "reopen 0",
            ] {
                assert!(
                    check(&format!("gh {resource} {action} --repo acme/widgets")).is_err(),
                    "{resource} {action}"
                );
            }
            assert!(check(&format!("gh {resource} close 3")).is_err());
            assert!(check(&format!("gh {resource} edit https://github.com/foreign/repo/issues/3 --repo acme/widgets --title t")).is_err());
        }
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
