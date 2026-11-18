//! A single argv command, with no shell evaluation.
use adam_definitions::BoxError;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GitHubShellInput {
    pub command: String,
    pub description: String,
    pub repository: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubTarget {
    pub owner: Option<String>,
    pub repository: Option<String>,
    pub name: Option<String>,
}

pub fn parse_command(command: &str) -> Result<Vec<String>, BoxError> {
    let mut argv = Vec::new();
    let mut token = String::new();
    let mut quote = None;
    let mut escaped = false;
    let mut started = false;
    for character in command.trim().chars() {
        if escaped {
            token.push(character);
            escaped = false;
            started = true;
            continue;
        }
        if character == '\\' && quote != Some('\'') {
            escaped = true;
            started = true;
            continue;
        }
        match quote {
            Some('\'') => {
                if character == '\'' {
                    quote = None;
                } else {
                    token.push(character);
                }
                continue;
            }
            Some('"') => {
                if character == '"' {
                    quote = None;
                } else if matches!(character, '$' | '`') {
                    return Err(syntax());
                } else {
                    token.push(character);
                }
                continue;
            }
            _ => {}
        }
        if matches!(character, '\'' | '"') {
            quote = Some(character);
            started = true;
        } else if character.is_whitespace() {
            if started {
                argv.push(std::mem::take(&mut token));
                started = false;
            }
        } else if ";&|<>$`(){}".contains(character) || character.is_control() {
            return Err(syntax());
        } else {
            token.push(character);
            started = true;
        }
    }
    if escaped || quote.is_some() {
        return Err("GitHub command contains an unfinished quote or escape.".into());
    }
    if started {
        argv.push(token);
    }
    if argv.is_empty() {
        return Err("GitHub command must not be empty.".into());
    }
    Ok(argv)
}
fn syntax() -> BoxError {
    "GitHub commands support argv syntax only, not pipes, redirects, substitutions, or shell operators.".into()
}

fn part(value: &str, repo: bool) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && (repo || value.as_bytes()[0].is_ascii_alphanumeric())
        && value != "."
        && value != ".."
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || (repo && matches!(c, '_' | '.')))
}
pub fn declared_target(value: Option<&str>) -> Result<GitHubTarget, BoxError> {
    let value = value.map(str::trim).filter(|value| !value.is_empty());
    let Some(value) = value else {
        return Ok(GitHubTarget {
            owner: None,
            repository: None,
            name: None,
        });
    };
    let value = if value.to_ascii_lowercase().ends_with(".git") {
        &value[..value.len() - 4]
    } else {
        value
    };
    let (owner, name) = value
        .split_once('/')
        .map_or((value, None), |(owner, name)| (owner, Some(name)));
    if !part(owner, false) || name.is_some_and(|name| !part(name, true)) {
        return Err("Invalid GitHub repository or owner.".into());
    }
    Ok(GitHubTarget {
        owner: Some(owner.into()),
        repository: name.map(|name| format!("{owner}/{name}")),
        name: name.map(str::to_string),
    })
}
pub fn validate_input(input: &GitHubShellInput) -> Result<(Vec<String>, GitHubTarget), BoxError> {
    if input.command.len() > 20_000
        || input.description.trim().is_empty()
        || input.description.len() > 500
    {
        return Err("Invalid GitHub command or description.".into());
    }
    let argv = parse_command(&input.command)?;
    if !matches!(argv[0].as_str(), "gh" | "git" | "gh-signed-commit") || argv.len() < 2 {
        return Err("GitHub commands must use gh, git, or gh-signed-commit with arguments.".into());
    }
    Ok((argv, declared_target(input.repository.as_deref())?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quoted_argv_is_data() {
        assert_eq!(
            parse_command("gh issue create --title 'a; b' --body \"literal text\"").unwrap(),
            [
                "gh",
                "issue",
                "create",
                "--title",
                "a; b",
                "--body",
                "literal text"
            ]
        );
        assert_eq!(
            parse_command("gh api -f title=a\\ b")
                .unwrap()
                .last()
                .unwrap(),
            "title=a b"
        );
    }
    #[test]
    fn rejects_shell_and_unfinished_syntax() {
        for command in [
            "gh api user | cat",
            "gh api `id`",
            "gh api $(id)",
            "GH_TOKEN=x gh api user",
            "gh api \"$HOME\"",
            "gh api 'unfinished",
            "gh api tail\\",
        ] {
            let parsed = parse_command(command);
            assert!(
                parsed.is_err() || parsed.unwrap().first().unwrap() != "gh",
                "{command}"
            );
        }
    }
    #[test]
    fn api_input_has_no_working_directory_control() {
        assert!(serde_json::from_value::<GitHubShellInput>(serde_json::json!({
            "command":"gh api user", "description":"Inspect caller", "workingDirectory":"/workspace"
        })).is_err());
    }
    #[test]
    fn validates_targets() {
        assert_eq!(
            declared_target(Some("acme/one.git"))
                .unwrap()
                .repository
                .as_deref(),
            Some("acme/one")
        );
        for target in ["../one", "acme/../two", "acme//one", "a/b/c"] {
            assert!(declared_target(Some(target)).is_err());
        }
    }
}
