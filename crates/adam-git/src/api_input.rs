//! The first isolated command path deliberately uses no repository or file discovery.
use adam_definitions::BoxError;

pub(crate) fn validate_api_command(argv: &[String]) -> Result<(), BoxError> {
    if argv.len() < 3 || argv[0] != "gh" || argv[1] != "api" {
        return Err("Use a supported literal gh api, explicit gh pr list/view/create, git ls-remote, explicit git fetch, or gh-signed-commit command; arbitrary gh and git execution are unavailable.".into());
    }
    let endpoint = &argv[2];
    if endpoint.is_empty()
        || endpoint.starts_with('-')
        || endpoint.starts_with("//")
        || endpoint
            .chars()
            .any(|c| !c.is_ascii_alphanumeric() && !"/_-.?&=%".contains(c))
    {
        return Err("Put a literal GitHub API path immediately after gh api; URLs and repository-discovery placeholders are not supported.".into());
    }
    let mut index = 3;
    while index < argv.len() {
        let (flag, inline) = argv[index]
            .split_once('=')
            .map_or((argv[index].as_str(), None), |(flag, value)| {
                (flag, Some(value))
            });
        match flag {
            "--paginate" | "--slurp" | "--silent" | "--include" if inline.is_none() => {},
            "--method" | "-X" | "--header" | "-H" | "--field" | "-F" | "--raw-field" | "-f" => {
                let value = if let Some(value) = inline { value } else {
                    index += 1;
                    argv.get(index).map(String::as_str).ok_or("GitHub API option requires a value.")?
                };
                validate_value(flag,value)?;
            },
            _ => return Err("This isolated gh api path supports method, header, field, pagination, slurp, silent, and include options only; host overrides and file input are disabled.".into()),
        }
        index += 1;
    }
    Ok(())
}

fn validate_value(flag: &str, value: &str) -> Result<(), BoxError> {
    if [
        "{owner}", "{repo}", "{branch}", ":owner", ":repo", ":branch",
    ]
    .iter()
    .any(|placeholder| value.contains(placeholder))
    {
        return Err(
            "Repository-discovery placeholders are disabled in isolated GitHub API commands."
                .into(),
        );
    }
    if value.chars().any(char::is_control) {
        return Err("GitHub API option values must not contain control characters.".into());
    }
    if matches!(flag, "--method" | "-X") {
        if !matches!(
            value,
            "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
        ) {
            return Err("GitHub API method is not supported.".into());
        }
    } else if matches!(flag, "--header" | "-H") {
        let (name, _) = value
            .split_once(':')
            .ok_or("GitHub API headers must use Name: value syntax.")?;
        if [
            "host",
            "connection",
            "proxy-authorization",
            "proxy-connection",
            "authorization",
            "cookie",
            "cookie2",
        ]
        .iter()
        .any(|forbidden| name.trim().eq_ignore_ascii_case(forbidden))
        {
            return Err(
                "GitHub API authorization, routing, and proxy headers cannot be overridden.".into(),
            );
        }
    } else {
        let (_, value) = value
            .split_once('=')
            .ok_or("GitHub API fields must use key=value syntax.")?;
        if value.starts_with('@') {
            return Err(
                "GitHub API file-valued fields are disabled in isolated credential execution."
                    .into(),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn check(command: &str) -> Result<(), BoxError> {
        validate_api_command(&crate::parse_command(command)?)
    }
    #[test]
    fn literal_api_requests_support_explicit_writes_without_local_files() {
        check("gh api /repos/owner/repo/issues --method POST -f 'title=Issue' --field labels[]=bug -H 'Accept: application/vnd.github+json'").unwrap();
        check("gh api graphql --method=POST --raw-field=query=mutation --paginate --slurp")
            .unwrap();
    }
    #[test]
    fn refuses_repo_discovery_host_overrides_file_reads_and_other_executors() {
        for command in [
            "gh pr list",
            "git status",
            "gh-signed-commit --repo owner/repo",
            "gh api repos/:owner/:repo",
            "gh api https://api.github.com/user",
            "gh api //evil.test",
            "gh api user --hostname evil.test",
            "gh api user --input /proc/self/environ",
            "gh api user -F query=@/run/adam-credential-control/secret",
            "gh api user --field=query=@/tmp/file",
            "gh api user --template '{{readFile}}'",
            "gh api user -H 'Host: evil.test'",
            "gh api user -H 'Authorization: token different-credential'",
            "gh api user -H 'Cookie: session=different-credential'",
            "gh api user --method TRACE",
        ] {
            assert!(check(command).is_err(), "{command}");
        }
    }
}
