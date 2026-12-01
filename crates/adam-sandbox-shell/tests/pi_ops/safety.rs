use super::*;

#[tokio::test]
async fn root_search_uses_relative_labels_and_never_exposes_sandbox_host_paths() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/label.txt", b"needle\n");
    let found = fixture
        .ops()
        .await
        .grep_files("needle", PiGrepOptions::default())
        .await
        .unwrap();
    assert_eq!(found, "label.txt:1:needle");
}

#[tokio::test]
async fn glob_literal_parentheses_cannot_bypass_nested_extglob_rejection() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/b.ts", b"inside");
    let error = fixture
        .ops()
        .await
        .find_files("@(a()|@(b)).ts", ".", 100)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("nested extglob"), "{error}");
}

#[tokio::test]
async fn native_regex_admission_bounds_pattern_bytes_and_alternative_count() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/needle", b"needle\n");
    let ops = fixture.ops().await;
    for pattern in ["a".repeat(4097), "a\n".repeat(129)] {
        let error = ops
            .grep_files(&pattern, PiGrepOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("admission limit"), "{error}");
    }
}

#[tokio::test]
async fn native_traversal_handles_deep_trees_without_recursive_call_stack_growth() {
    let fixture = Fixture::new().await;
    let relative = format!("{}leaf.txt", "d/".repeat(180));
    fixture.seed(&format!("repo/{relative}"), b"deep needle\n");
    let ops = fixture.ops().await;
    assert_eq!(
        ops.find_files("**/*.txt", ".", 10).await.unwrap(),
        [relative]
    );
    let found = ops
        .grep_files("needle", PiGrepOptions::default())
        .await
        .unwrap();
    assert!(found.ends_with("leaf.txt:1:deep needle"), "{found}");
}

#[cfg(unix)]
#[tokio::test]
async fn final_link_substitution_cannot_read_or_modify_outside_policy_roots() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let fixture = Fixture::new().await;
    fixture.seed("repo/race", b"inside");
    fixture.seed("outside/secret", b"OUTSIDE SENTINEL");
    let path = fixture.root.join("repo/race");
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = stop.clone();
    let swapper = std::thread::spawn(move || {
        while !thread_stop.load(Ordering::Acquire) {
            let _ = std::fs::remove_file(&path);
            let _ = std::os::unix::fs::symlink("../outside/secret", &path);
            let _ = std::fs::remove_file(&path);
            // A fresh regular file is the only allowed mutable target in this race.
            let _ = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path);
        }
    });
    let ops = fixture.ops().await;
    let mut failures = Vec::new();
    for _ in 0..200 {
        if let Ok(bytes) = ops.read_buffer("race").await
            && bytes.as_ref() == b"OUTSIDE SENTINEL"
        {
            failures.push("read outside sentinel");
        }
        let _ = ops.write_file("race", "inside update").await;
    }
    stop.store(true, Ordering::Release);
    swapper.join().unwrap();
    assert!(failures.is_empty(), "{failures:?}");
    assert_eq!(
        std::fs::read(fixture.root.join("outside/secret")).unwrap(),
        b"OUTSIDE SENTINEL"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn partial_grep_keeps_useful_matches_and_separately_caps_diagnostics() {
    use std::os::unix::fs::PermissionsExt as _;
    let fixture = Fixture::new().await;
    fixture.seed("repo/000-match", b"needle\n");
    let mut denied = Vec::new();
    for index in 0..80 {
        let name = format!("repo/{index:03}-{}", "denied".repeat(30));
        fixture.seed(&name, b"must not read\n");
        let path = fixture.root.join(name);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        denied.push(path);
    }
    // Root (as in a build container) reads mode-000 files, so the fixture cannot produce
    // permission diagnostics there; the contract is checked where permissions apply.
    if std::fs::read(&denied[0]).is_ok() {
        for path in denied {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        eprintln!("skipped: file permissions are not enforced for this user");
        return;
    }
    let result = fixture
        .ops()
        .await
        .grep_files("needle", PiGrepOptions::default())
        .await;
    // Restore owned fixtures even when qualification fails, before TempDir cleanup.
    for path in denied {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let output = result.unwrap();
    let (found, diagnostic) = output
        .split_once('\n')
        .expect("permission fixture must produce actual diagnostics");
    assert_eq!(found, "000-match:1:needle");
    assert!(diagnostic.starts_with("grep:"), "{diagnostic}");
    assert!(diagnostic.len() <= 8192, "{}", diagnostic.len());
    assert!(diagnostic.len() > 7900, "{}", diagnostic.len());
    assert!(!diagnostic.contains(fixture.root.to_str().unwrap()));
}

#[tokio::test]
async fn glob_expansion_preserves_qualified_forms_and_enforces_real_work_bounds() {
    let fixture = Fixture::new().await;
    for name in ["a.ts", "b.ts", "ab.ts", "a{b}.ts", "a{c}.ts"] {
        fixture.seed(&format!("repo/{name}"), b"inside");
    }
    let ops = fixture.ops().await;
    assert!(
        ops.find_files("[{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}]", ".", 10)
            .await
            .is_err()
    );
    for (pattern, mut expected) in [
        ("{!,x}(a).ts", vec!["b.ts", "ab.ts", "a{b}.ts", "a{c}.ts"]),
        ("@({@,x}(a)).ts", vec!["a.ts"]),
        ("a{b}.ts", vec!["a{b}.ts"]),
        ("a{{b,c}}.ts", vec!["a{b}.ts", "a{c}.ts"]),
    ] {
        expected.sort();
        assert_eq!(
            ops.find_files(pattern, ".", 10).await.unwrap(),
            expected,
            "{pattern}"
        );
    }
    for pattern in ["+(a|+(b)).ts", "!(@(a|b)).ts", "a{1..999999999}.ts"] {
        assert!(ops.find_files(pattern, ".", 10).await.is_err(), "{pattern}");
    }
    fixture.seed(
        &format!("repo/{}leaf.ts", format!("{}/", "a".repeat(48)).repeat(8)),
        b"inside",
    );
    for pattern in ["{!,x}(a).ts", "!(a).ts"] {
        let error = ops.find_files(pattern, ".", 10).await.unwrap_err();
        assert!(
            error.to_string().contains("work budget"),
            "{pattern}: {error}"
        );
    }
}

#[tokio::test]
async fn canonical_policy_admission_rejects_noncanonical_roots_and_path_prefix_collisions() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/existing", b"inside");
    fixture.seed("repoevil/existing", b"outside policy");
    for workspace in [
        "repo",
        "/workspace/repo/../repo",
        "/workspace//repo",
        "/workspace/repo\0",
    ] {
        let invalid = SandboxPathPolicy {
            workspace: workspace.into(),
            readable_roots: Vec::new(),
        };
        assert!(
            PiRemoteOps::new(fixture.handle.session(), invalid)
                .await
                .is_err(),
            "{workspace:?}"
        );
    }
    let ops = fixture.ops().await;
    for path in ["", "existing\0", "/workspace/repoevil/existing"] {
        assert!(ops.read_buffer(path).await.is_err(), "{path:?}");
        assert!(ops.write_file(path, "forbidden").await.is_err(), "{path:?}");
    }
    assert_eq!(
        std::fs::read(fixture.root.join("repoevil/existing")).unwrap(),
        b"outside policy"
    );
}
