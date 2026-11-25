//! Explicit issue and pull-request commands never discover repositories or read local files.
use adam_definitions::BoxError;
use std::collections::BTreeMap;

pub(crate) struct RepositoryCommand {
    pub argv: Vec<String>,
    pub repository: String,
    pub creates: bool,
}

pub(crate) fn validate(argv: &[String]) -> Result<RepositoryCommand, BoxError> {
    let action = argv.get(2).map(String::as_str).unwrap_or_default();
    let resource = argv.get(1).map(String::as_str).unwrap_or_default();
    let pull_request = resource == "pr";
    if argv.len() < 3
        || argv[0] != "gh"
        || !matches!(resource, "pr" | "issue")
        || !matches!(action, "list" | "view" | "create")
    {
        return Err("Supported issue and pull-request commands are list, view, and create.".into());
    }
    let mut index = 3;
    let number = if action == "view" {
        let number = argv
            .get(index)
            .ok_or("View requires a positive numeric issue or pull-request number.")?;
        if number.parse::<u64>().ok().filter(|n| *n > 0).is_none()
            || !number.bytes().all(|b| b.is_ascii_digit())
        {
            return Err("View requires a positive numeric issue or pull-request number.".into());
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
        if pull_request && action == "create" && flag == "--draft" && inline.is_none() && !draft {
            draft = true;
            index += 1;
            continue;
        }
        let allowed = flag == "--repo"
            || match action {
                "list" => matches!(flag, "--json" | "--limit" | "--state"),
                "view" => flag == "--json",
                "create" => {
                    matches!(flag, "--title" | "--body")
                        || (pull_request && matches!(flag, "--head" | "--base"))
                }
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
    if action == "create" {
        for flag in ["--head", "--base"].into_iter().filter(|_| pull_request) {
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
                return Err("Create requires explicit nonempty --title and --body text.".into());
            }
        }
    } else {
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
    let repository = repository.clone();
    let mut argv = vec!["gh".into(), resource.into(), action.into()];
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
    Ok(RepositoryCommand {
        argv,
        repository,
        creates: action == "create",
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
                .creates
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
