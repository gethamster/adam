use super::*;

#[test]
fn mounted_pr_command_uses_actual_explicit_repository_and_final_argv() {
    let mut input = GitHubShellInput {
            command: "gh pr create --repo acme/widgets --head feature --base main --title '-title' --body 'literal body'".into(),
            description: "Create an explicit PR".into(),
            repository: None,
            working_directory: None,
        };
    let command = validate_command(&input).unwrap();
    assert_eq!(command.target.repository.as_deref(), Some("acme/widgets"));
    assert!(command.mutates_repository_object);
    assert!(command.argv.contains(&"--title=-title".into()));
    input.repository = Some("acme/other".into());
    assert!(validate_command(&input).is_err());
    input.repository = Some("acme".into());
    assert!(validate_command(&input).is_err());
}

#[test]
fn mounted_signed_command_binds_its_explicit_repository_and_refuses_other_workflows() {
    let mut input = GitHubShellInput {
        command: "gh-signed-commit --repo acme/widgets --branch main -m 'Publish staged work'"
            .into(),
        description: "Publish authorized staged work".into(),
        repository: None,
        working_directory: None,
    };
    let ValidatedCommand { target, signed, .. } = validate_command(&input).unwrap();
    assert_eq!(target.repository.as_deref(), Some("acme/widgets"));
    assert_eq!(signed.unwrap().branch, "main");
    input.repository = Some("other/private".into());
    assert!(validate_command(&input).is_err());
    input.repository = None;
    input.command.push_str(" --base main");
    assert!(validate_command(&input).is_err());
    input.command = "git push origin main".into();
    assert!(validate_command(&input).is_err());
}

#[test]
fn redaction_preserves_only_the_native_cleanup_control_signal() {
    let critical = redact_error(
        crate::credential_boundary::cleanup_error(),
        "token",
        "Basic encoded",
        "placeholder",
    );
    assert!(crate::credential_boundary::is_cleanup_boundary(
        critical.as_ref()
    ));
    let ordinary = redact_error("BoundaryHookError: token".into(), "token", "", "");
    assert!(!crate::credential_boundary::is_cleanup_boundary(
        ordinary.as_ref()
    ));
    assert!(!ordinary.to_string().contains("token"));
}

#[test]
fn output_redacts_all_credential_forms_before_bounding_utf8() {
    let encoded_placeholder =
        base64::engine::general_purpose::STANDARD.encode("x-access-token:placeholder");
    let text = format!(
        "{} raw-token Basic encoded-token encoded-token placeholder Basic {encoded_placeholder} {encoded_placeholder}",
        "é".repeat(MAX_OUTPUT_BYTES)
    );
    let (clean, truncated) = sanitize(&text, "raw-token", "Basic encoded-token", "placeholder");
    assert!(truncated);
    assert!(clean.len() <= MAX_OUTPUT_BYTES);
    assert!(!clean.contains("raw-token"));
    assert!(!clean.contains("encoded-token"));
    assert!(!clean.contains(&encoded_placeholder));
    assert!(!clean.contains("placeholder"));
    assert_eq!(
        sanitize("unchanged", "", "", ""),
        ("unchanged".into(), false)
    );
}

#[test]
fn environment_contains_only_placeholder_credentials_and_disables_git_helpers() {
    let env = git_environment("opaque-placeholder", "Basic opaque-placeholder");
    assert_eq!(env["GH_TOKEN"], "opaque-placeholder");
    let count = env["GIT_CONFIG_COUNT"].parse::<usize>().unwrap();
    let values: BTreeMap<_, _> = (0..count)
        .map(|index| {
            (
                env[&format!("GIT_CONFIG_KEY_{index}")].clone(),
                env[&format!("GIT_CONFIG_VALUE_{index}")].clone(),
            )
        })
        .collect();
    assert_eq!(values["credential.helper"], "");
    assert_eq!(values["core.hooksPath"], "/dev/null");
    assert_eq!(values["core.fsmonitor"], "false");
    assert_eq!(values["http.followRedirects"], "false");
}

#[test]
fn remote_refs_bind_the_actual_url_before_any_credential_selection() {
    let mut input = GitHubShellInput {
        command: "git ls-remote --symref --heads https://github.com/acme/widgets.git".into(),
        description: "Inspect remote references".into(),
        repository: None,
        working_directory: None,
    };
    let command = validate_command(&input).unwrap();
    assert_eq!(command.target.repository.as_deref(), Some("acme/widgets"));
    assert!(command.executable == Executable::Git);
    assert!(command.signed.is_none());
    assert!(!command.mutates_repository_object);
    assert_eq!(
        command.argv,
        [
            "git",
            "ls-remote",
            "--heads",
            "--symref",
            "https://github.com/acme/widgets.git"
        ]
    );
    input.repository = Some("acme/other".into());
    assert!(validate_command(&input).is_err());
    input.repository = Some("acme".into());
    assert!(validate_command(&input).is_err());
    input.repository = Some("acme/widgets".into());
    assert!(validate_command(&input).is_ok());
}

#[test]
fn git_challenge_classification_requires_the_fixed_host_failed_command_and_exact_diagnostic() {
    let mut result = adam_definitions::sandbox::SandboxCommandResult {
        exit_code:128, stdout:String::new(),
        stderr:"error: unable to read askpass response from '/bin/false'\nfatal: could not read Username for 'https://github.com': terminal prompts disabled\n".into(),
    };
    assert!(git_credential_rejected(&result));
    for code in [0, 1, 2, 127] {
        result.exit_code = code;
        assert!(!git_credential_rejected(&result));
    }
    result.exit_code = 128;
    result.stderr = result.stderr.replace("github.com", "other.example");
    assert!(!git_credential_rejected(&result));
    result.stderr = "remote: fatal: could not read Username for 'https://github.com': terminal prompts disabled".into();
    assert!(!git_credential_rejected(&result));
    result.stderr = "fatal: not a git repository".into();
    assert!(!git_credential_rejected(&result));
}

#[test]
fn mounted_fetch_binds_literal_target_before_any_credential_or_sandbox_effect() {
    let mut input = GitHubShellInput {
        command: "git fetch https://github.com/acme/widgets.git refs/heads/main".into(),
        description: "Fetch an explicit branch".into(),
        repository: None,
        working_directory: None,
    };
    let command = validate_command(&input).unwrap();
    assert_eq!(command.target.repository.as_deref(), Some("acme/widgets"));
    assert!(command.fetch.is_some());
    assert!(command.executable == Executable::Git);
    assert!(!command.mutates_repository_object);
    input.repository = Some("acme/other".into());
    assert!(validate_command(&input).is_err());
    input.repository = Some("acme".into());
    assert!(validate_command(&input).is_err());
    input.repository = Some("acme/widgets".into());
    assert!(validate_command(&input).is_ok());
}

#[test]
fn working_directory_is_source_command_only_and_root_preserves_existing_commands() {
    for command in [
        "gh api user",
        "gh pr list --repo acme/widgets --json number",
        "git ls-remote https://github.com/acme/widgets.git",
        "gh-signed-commit --repo acme/widgets --branch main -m headline",
        "git fetch https://github.com/acme/widgets.git refs/heads/main",
        "git pull --ff-only https://github.com/acme/widgets.git refs/heads/main",
    ] {
        let mut input = GitHubShellInput {
            command: command.into(),
            description: "Inspect explicit target".into(),
            repository: None,
            working_directory: None,
        };
        let command = validate_command(&input).unwrap();
        let uses_source =
            command.fetch.is_some() || command.pull.is_some() || command.signed.is_some();
        for root in [None, Some("."), Some("/workspace/")] {
            input.working_directory = root.map(str::to_owned);
            assert_eq!(
                selected_source(&input, uses_source, "/workspace/").unwrap(),
                ""
            );
        }
        input.working_directory = Some("repos/widgets".into());
        assert_eq!(
            selected_source(&input, uses_source, "/workspace/").is_ok(),
            uses_source
        );
    }
}

#[test]
fn mounted_pull_binds_target_and_preserves_original_argv() {
    let mut input = GitHubShellInput {
        command: "git pull --ff-only https://github.com/acme/widgets.git refs/heads/main".into(),
        description: "Fast-forward the selected clean checkout".into(),
        repository: Some("acme/widgets".into()),
        working_directory: Some("repos/selected".into()),
    };
    let command = validate_command(&input).unwrap();
    assert!(command.pull.is_some());
    assert!(command.fetch.is_none());
    assert_eq!(command.argv, crate::parse_command(&input.command).unwrap());
    assert_eq!(
        selected_source(&input, true, "/workspace").unwrap(),
        "repos/selected"
    );
    input.repository = Some("acme/other".into());
    assert!(validate_command(&input).is_err());
}

#[test]
fn mounted_new_branch_binds_base_and_repository_in_the_authorized_argv() {
    let mut input = crate::GitHubShellInput {
        command:"gh-signed-commit --repo acme/widgets --branch topic/new --base main -m 'Publish staged work'".into(),
        description:"Publish a new branch from the authorized base".into(), repository:None, working_directory:None,
    };
    let command = crate::execution::validate_command(&input).unwrap();
    assert_eq!(command.target.repository.as_deref(), Some("acme/widgets"));
    let signed = command.signed.unwrap();
    assert_eq!(signed.base.as_deref(), Some("main"));
    assert_eq!(signed.branch, "topic/new");
    assert!(command.argv.windows(2).any(|v| v == ["--base", "main"]));
    input.repository = Some("foreign/private".into());
    assert!(crate::execution::validate_command(&input).is_err());
}

#[test]
fn mounted_issue_commands_bind_the_explicit_repository_and_create_dispatch() {
    for command in [
        "gh issue list --repo acme/widgets --json number,title --limit 5 --state all",
        "gh issue view 12 --repo acme/widgets --json number,url,body",
        "gh issue create --repo acme/widgets --title '-literal title' --body 'Literal body'",
    ] {
        let mut input = GitHubShellInput {
            command: command.into(),
            description: "Use an explicit issue target".into(),
            repository: None,
            working_directory: None,
        };
        let parsed = validate_command(&input).expect("explicit issue command must be supported");
        assert_eq!(parsed.target.repository.as_deref(), Some("acme/widgets"));
        assert_eq!(
            parsed.mutates_repository_object,
            command.starts_with("gh issue create")
        );
        assert!(parsed.repository_command);
        assert!(parsed.argv.contains(&"--repo=acme/widgets".into()));
        assert!(
            selected_source(&input, false, "/workspace")
                .unwrap()
                .is_empty()
        );
        input.repository = Some("acme/other".into());
        assert!(validate_command(&input).is_err());
        input.repository = Some("acme".into());
        assert!(validate_command(&input).is_err());
        input.repository = Some("acme/widgets".into());
        assert!(validate_command(&input).is_ok());
        input.working_directory = Some("nested".into());
        assert!(selected_source(&input, false, "/workspace").is_err());
    }
}

#[test]
fn mounted_repository_mutations_bind_one_item_and_original_dispatch() {
    for resource in ["issue", "pr"] {
        for action in [
            "edit 12 --title '-new title' --body 'New body'",
            "comment 12 --body 'Literal comment'",
            "close 12",
            "reopen 12",
        ] {
            let mut input = GitHubShellInput {
                command: format!("gh {resource} {action} --repo acme/widgets"),
                description: "Apply one caller-approved repository change".into(),
                repository: None,
                working_directory: None,
            };
            let command =
                validate_command(&input).expect("explicit repository mutation must be supported");
            assert_eq!(command.target.repository.as_deref(), Some("acme/widgets"));
            assert!(
                command.mutates_repository_object,
                "all mutations require once-only dispatch"
            );
            assert_eq!(command.argv[3], "12");
            assert!(command.argv.contains(&"--repo=acme/widgets".into()));
            input.repository = Some("other/private".into());
            assert!(validate_command(&input).is_err());
        }
    }
}

#[test]
fn mounted_pr_reads_bind_the_explicit_repository_without_mutation_intent() {
    for command in [
        "gh pr diff 12 --repo acme/widgets",
        "gh pr diff 12 --repo acme/widgets --patch",
        "gh pr diff 12 --repo acme/widgets --name-only",
        "gh pr checks 12 --repo acme/widgets --required",
    ] {
        let input = GitHubShellInput {
            command: command.into(),
            description: "Read an explicit pull request".into(),
            repository: None,
            working_directory: None,
        };
        let parsed = validate_command(&input).expect("explicit PR read must be supported");
        assert!(!parsed.mutates_repository_object);
        assert!(parsed.repository_command);
        assert_eq!(parsed.target.repository.as_deref(), Some("acme/widgets"));
        assert_eq!(parsed.argv[3], "12");
        assert!(
            selected_source(&input, false, "/workspace")
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn pr_reads_refuse_discovery_files_programs_and_unbounded_watch() {
    for action in [
        "diff",
        "diff 0",
        "diff topic",
        "diff https://github.com/acme/widgets/pull/12",
        "diff 12 --web",
        "diff 12 --allow-escape-sequences",
        "diff 12 --color always",
        "diff 12 --patch --name-only",
        "diff 12 --patch --patch",
        "diff 12 --patch=true",
        "diff 12 --output /tmp/x",
        "diff 12 --repo other/repo",
        "diff 12 13",
        "checks 12 --json name --watch",
        "checks 12 --json name --web",
        "checks 12 --json name --jq .",
        "checks 12 --json name --template x",
        "checks 12 --json name --required --required",
        "checks 12 --json secret",
        "checks 12 --json name --interval 1",
        "checks 12 --json name --fail-fast",
    ] {
        let input = GitHubShellInput {
            command: format!("gh pr {action} --repo acme/widgets"),
            description: "Read a PR".into(),
            repository: None,
            working_directory: None,
        };
        assert!(validate_command(&input).is_err(), "{action}");
    }
    for action in ["diff 12", "checks 12 --json name"] {
        let input = GitHubShellInput {
            command: format!("gh issue {action} --repo acme/widgets"),
            description: "Invalid resource".into(),
            repository: None,
            working_directory: None,
        };
        assert!(validate_command(&input).is_err());
    }
}

#[test]
fn explicit_expected_head_merge_requires_original_repository_mutation_intent() {
    for method in ["--merge", "--squash", "--rebase"] {
        let input = GitHubShellInput {
            command: format!(
                "gh pr merge 12 --repo acme/widgets --match-head-commit {} {method}",
                "1".repeat(40)
            ),
            description: "Merge the approved PR head".into(),
            repository: None,
            working_directory: None,
        };
        let command =
            validate_command(&input).expect("explicit expected-head merge must be supported");
        assert!(command.mutates_repository_object);
        assert_eq!(command.target.repository.as_deref(), Some("acme/widgets"));
        assert!(
            command
                .argv
                .contains(&format!("--match-head-commit={}", "1".repeat(40)))
        );
        assert!(command.argv.contains(&method.to_string()));
        assert!(
            selected_source(&input, false, "/workspace")
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn expected_head_merge_refuses_implicit_targets_methods_and_additional_effects() {
    let head = "1".repeat(40);
    for (resource, suffix) in [
        ("pr", ""),
        ("pr", "--merge --squash"),
        ("pr", "--merge --merge"),
        ("pr", "--merge=true"),
        ("pr", "--merge --auto"),
        ("pr", "--merge --admin"),
        ("pr", "--merge --delete-branch"),
        ("pr", "--merge --disable-auto"),
        ("pr", "--merge --body-file /proc/self/environ"),
        ("pr", "--merge --author-email stranger@example.invalid"),
        ("pr", "--merge --subject title"),
        ("pr", "--merge --body text"),
        ("issue", "--merge"),
    ] {
        let input = GitHubShellInput {
            command: format!(
                "gh {resource} merge 12 --repo acme/widgets --match-head-commit {head} {suffix}"
            ),
            description: "Explicit merge".into(),
            repository: None,
            working_directory: None,
        };
        assert!(validate_command(&input).is_err(), "{resource} {suffix}");
    }
    for head in [
        "HEAD",
        "",
        "1234567",
        "0000000000000000000000000000000000000000",
        "111111111111111111111111111111111111111g",
    ] {
        let input = GitHubShellInput {
            command: format!(
                "gh pr merge 12 --repo acme/widgets --match-head-commit='{head}' --merge"
            ),
            description: "Explicit merge".into(),
            repository: None,
            working_directory: None,
        };
        assert!(validate_command(&input).is_err(), "{head}");
    }
    for number in [
        "",
        "0",
        "topic",
        "https://github.com/other/repo/pull/12",
        "12 13",
    ] {
        let input = GitHubShellInput {
            command: format!(
                "gh pr merge {number} --repo acme/widgets --match-head-commit {head} --merge"
            ),
            description: "Explicit merge".into(),
            repository: None,
            working_directory: None,
        };
        assert!(validate_command(&input).is_err(), "{number}");
    }
    let input = GitHubShellInput {
        command: format!("gh pr merge 12 --repo acme/widgets --match-head-commit {head} --merge"),
        description: "Wrong repository".into(),
        repository: Some("other/private".into()),
        working_directory: None,
    };
    assert!(validate_command(&input).is_err());
}
