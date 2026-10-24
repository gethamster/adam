use super::*;
use adam_sandbox::pi_remote_unix_ops::RemoteUnixError;
use std::{os::unix::fs::PermissionsExt as _, sync::atomic::Ordering};

#[tokio::test]
async fn remote_custom_realpath_and_callbacks_preserve_provider_owned_lifecycle() {
    let f = Fixture::new().await;
    f.seed("repo/actual", b"old");
    let bin = f.root.join("custom-bin");
    std::fs::create_dir(&bin).unwrap();
    let realpath = bin.join("realpath");
    std::fs::write(&realpath, "#!/bin/bash\ncase \"$1\" in */alias) printf '%s\\n' \"$PI_CUSTOM_CANONICAL\";; *) exec /usr/bin/realpath \"$@\";; esac\n").unwrap();
    std::fs::set_permissions(&realpath, std::fs::Permissions::from_mode(0o700)).unwrap();
    let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = changes.clone();
    let ops = f
        .ops()
        .await
        .with_env(
            [
                ("PATH".into(), format!("{}:/usr/bin:/bin", bin.display())),
                (
                    "PI_CUSTOM_CANONICAL".into(),
                    f.root.join("repo/actual").to_str().unwrap().into(),
                ),
            ]
            .into(),
        )
        .with_file_change_listener(Arc::new(move |change| {
            record.lock().unwrap().push(change.clone())
        }));
    assert_eq!(ops.read_buffer("alias").await.unwrap().as_ref(), b"old");
    // Existing alias must be recognized by the writable source probe before invoking realpath.
    f.seed("repo/alias", b"alias-original");
    ops.write_file("alias", "new").await.unwrap();
    assert_eq!(std::fs::read(f.root.join("repo/actual")).unwrap(), b"new");
    assert_eq!(
        std::fs::read(f.root.join("repo/alias")).unwrap(),
        b"alias-original"
    );
    {
        let events = changes.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].relative_path, "actual");
        assert_eq!(
            events[0].kind,
            adam_definitions::sandbox_filesystem::SandboxFileChangeKind::Modify
        );
    }
    drop(ops);
    // Consumer drop must not delete/stop the caller-owned sandbox.
    assert_eq!(
        f.handle.capture_state().await.unwrap().session_key,
        "pi-remote-unix"
    );
    assert!(
        f.session
            .run(adam_definitions::sandbox::SandboxRunOptions::shell(
                "printf alive"
            ))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn input_and_output_bounds_do_not_claim_success_or_emit_mutation_callbacks() {
    let f = Fixture::new().await;
    f.seed("repo/input", b"larger than eight");
    let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = changes.clone();
    let ops = RemoteUnixPiOps::new(
        f.session.clone(),
        f.policy(),
        CancelToken::new(),
        RemoteUnixLimits {
            file_bytes: 8,
            listing_bytes: 64,
            exec_bytes: 16,
        },
    )
    .await
    .unwrap()
    .with_file_change_listener(Arc::new(move |change| {
        record.lock().unwrap().push(change.clone())
    }));
    let before = f.calls.spawns.load(Ordering::SeqCst);
    assert!(
        ops.write_file("missing/new", "oversized input")
            .await
            .is_err()
    );
    assert_eq!(f.calls.spawns.load(Ordering::SeqCst), before);
    assert!(!f.root.join("repo/missing").exists());
    assert!(ops.read_buffer("input").await.is_err());
    let result = ops
        .exec(
            "printf 1234567890; printf 1234567890 >&2",
            ".",
            PiExecOptions::default(),
        )
        .await;
    assert!(
        result.is_err(),
        "combined stdout/stderr must respect the declared exec budget: {result:?}"
    );
    assert!(changes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn per_call_cancelled_exec_is_rejected_before_probe_or_command_admission() {
    let f = Fixture::new().await;
    let ops = f.ops().await;
    let abort = CancelToken::new();
    abort.cancel();
    let before = f.calls.spawns.load(Ordering::SeqCst);
    let result = ops
        .exec(
            "printf forbidden > forbidden",
            ".",
            PiExecOptions {
                abort: Some(abort),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(result, Err(RemoteUnixError::Cancelled { .. })));
    assert_eq!(f.calls.spawns.load(Ordering::SeqCst), before);
    assert!(!f.root.join("repo/forbidden").exists());
}

#[tokio::test]
async fn negative_or_unexpected_command_status_never_becomes_write_permission_or_grep_success() {
    let f = Fixture::new().await;
    f.seed("repo/existing", b"sentinel");
    let ops = f.ops().await;
    *f.calls.fault.lock().unwrap() = Some(transport::Fault::PreviousExit(-1));
    assert!(ops.write_file("existing", "forbidden").await.is_err());
    assert_eq!(
        std::fs::read(f.root.join("repo/existing")).unwrap(),
        b"sentinel"
    );
    for status in [-1, 127, 2] {
        *f.calls.fault.lock().unwrap() = Some(transport::Fault::GrepExit(status));
        assert!(
            ops.grep_files(
                "sentinel",
                PiGrepOptions {
                    path: "existing".into(),
                    ..Default::default()
                }
            )
            .await
            .is_err(),
            "unexpected grep status {status} must not be accepted"
        );
    }
}

#[tokio::test]
async fn malformed_listing_records_are_rejected_without_reinterpreting_parent_names() {
    let f = Fixture::new().await;
    let ops = f.ops().await;
    for record in [
        b"../\0".as_slice(),
        b"./\0",
        b"/\0",
        b"a//\0",
        b"raw-\xff\0",
        b"not-terminated",
    ] {
        *f.calls.fault.lock().unwrap() = Some(transport::Fault::ListingStdout(
            bytes::Bytes::copy_from_slice(record),
        ));
        assert!(
            ops.list_directory(".", 20).await.is_err(),
            "malformed listing {record:?}"
        );
    }
}

#[tokio::test]
async fn approved_read_root_search_labels_stay_absolute() {
    let f = Fixture::new().await;
    f.seed("skills/skill", b"approved\n");
    let ops = f.ops().await;
    let output = ops
        .grep_files(
            "approved",
            PiGrepOptions {
                path: f.root.join("skills").to_str().unwrap().into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        output,
        format!("{}:1:approved", f.root.join("skills/skill").display())
    );
}

#[tokio::test]
async fn naturally_failed_write_reports_possible_partial_effect_and_emits_no_callback() {
    let f = Fixture::new().await;
    f.seed("repo/output", b"original");
    let bin = f.root.join("partial-bin");
    std::fs::create_dir(&bin).unwrap();
    let cat = bin.join("cat");
    std::fs::write(&cat,"#!/bin/bash\nif [ \"$#\" -gt 0 ]; then exec /bin/cat \"$@\"; fi\nIFS= read -r line; printf '%s' \"$line\"; exit 71\n").unwrap();
    std::fs::set_permissions(&cat, std::fs::Permissions::from_mode(0o700)).unwrap();
    let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = changes.clone();
    let ops = f
        .ops()
        .await
        .with_env([("PATH".into(), format!("{}:/usr/bin:/bin", bin.display()))].into())
        .with_file_change_listener(Arc::new(move |change| {
            record.lock().unwrap().push(change.clone())
        }));
    let result = ops.write_file("output", "prefix\nrest").await.unwrap_err();
    assert_eq!(
        std::fs::read(f.root.join("repo/output")).unwrap(),
        b"prefix"
    );
    assert!(
        format!("{result:?}").contains("may_be_partial: true"),
        "partial effect was not reported: {result:?}"
    );
    assert!(changes.lock().unwrap().is_empty());
    assert_eq!(
        f.calls.spawns.load(Ordering::SeqCst),
        3,
        "probe, prior existence and one write; no retry"
    );
}

#[tokio::test]
async fn exec_accepts_raw_stderr_above_diagnostic_cap_within_its_own_output_budget() {
    let f = Fixture::new().await;
    let output = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = output.clone();
    let ops = RemoteUnixPiOps::new(
        f.session.clone(),
        f.policy(),
        CancelToken::new(),
        RemoteUnixLimits {
            exec_bytes: 10000,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    ops.exec(
        "head -c 9000 /dev/zero >&2",
        ".",
        PiExecOptions {
            on_data: Some(Arc::new(move |bytes| {
                record.lock().unwrap().extend_from_slice(&bytes)
            })),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(output.lock().unwrap().len(), 9000);
}

#[tokio::test]
async fn grep_preserves_useful_matches_and_bounds_rendered_invalid_utf8_diagnostics() {
    let f = Fixture::new().await;
    f.seed("repo/existing", b"match\n");
    let bin = f.root.join("diagnostic-bin");
    std::fs::create_dir(&bin).unwrap();
    let grep = bin.join("grep");
    std::fs::write(&grep,"#!/bin/bash\nprintf '1:match\\n'; /usr/bin/head -c 9000 /dev/zero | /usr/bin/tr '\\000' '\\377' >&2; exit 2\n").unwrap();
    std::fs::set_permissions(&grep, std::fs::Permissions::from_mode(0o700)).unwrap();
    let ops = f
        .ops()
        .await
        .with_env([("PATH".into(), format!("{}:/usr/bin:/bin", bin.display()))].into());
    let output = ops
        .grep_files(
            "match",
            PiGrepOptions {
                path: "existing".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (found, diagnostic) = output.split_once('\n').unwrap();
    assert_eq!(found, "existing:1:match");
    assert!(!diagnostic.is_empty());
    assert!(
        diagnostic.len() <= 8192,
        "rendered UTF-8 diagnostic bytes={} exceeds8192",
        diagnostic.len()
    );
}

#[tokio::test]
async fn lexical_outside_paths_are_rejected_before_even_a_realpath_probe() {
    let f = Fixture::new().await;
    f.seed("outside/secret", b"outside");
    let ops = f.ops().await;
    let before = f.calls.spawns.load(Ordering::SeqCst);
    assert!(ops.read_buffer("../outside/secret").await.is_err());
    assert!(ops.write_file("../outside/new", "forbidden").await.is_err());
    assert_eq!(f.calls.spawns.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn missing_suffix_parent_components_are_normalized_after_canonical_parent_resolution() {
    let f = Fixture::new().await;
    std::fs::create_dir(f.root.join("repo/target")).unwrap();
    f.link("target", "repo/alias");
    let ops = f.ops().await;
    ops.write_file("alias/missing/../created", "allowed")
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(f.root.join("repo/target/created")).unwrap(),
        b"allowed"
    );
    assert!(!f.root.join("repo/target/missing").exists());
}

#[tokio::test]
async fn newline_search_labels_obey_the_physical_global_output_line_cap() {
    let f = Fixture::new().await;
    f.seed("repo/first\nsecond", b"match\nmatch\n");
    let ops = f.ops().await;
    let output = ops
        .grep_files(
            "match",
            PiGrepOptions {
                limit: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        output.lines().count(),
        1,
        "physical line limit was exceeded: {output:?}"
    );
    assert_eq!(
        ops.read_buffer("first\nsecond").await.unwrap().as_ref(),
        b"match\nmatch\n"
    );
}

#[tokio::test]
async fn remote_source_object_consumes_explicit_host_mirror_paths_through_all_six_operations() {
    let f = Fixture::new().await;
    f.seed("repo/docs/file", b"old\n");
    let mirror = f.root.join("host-mirror");
    std::fs::create_dir_all(mirror.join("docs")).unwrap();
    std::fs::write(mirror.join("docs/file"), b"mirror decoy").unwrap();
    let mapper = Arc::new(
        adam_sandbox::pi_paths::PiPathMapper::new(
            mirror.clone(),
            cap_std::fs::Dir::open_ambient_dir(&mirror, cap_std::ambient_authority()).unwrap(),
            f.policy(),
        )
        .unwrap(),
    );
    let ops = RemoteUnixPiOps::new_with_paths(
        f.session.clone(),
        mapper,
        CancelToken::new(),
        RemoteUnixLimits::default(),
    )
    .await
    .unwrap();
    let path = mirror.join("docs/file").to_str().unwrap().to_string();
    let dir = mirror.join("docs").to_str().unwrap().to_string();
    assert_eq!(ops.paths().unwrap().host_work_dir(), mirror);
    assert_eq!(ops.read_buffer(&path).await.unwrap().as_ref(), b"old\n");
    ops.write_file(&path, "old updated\n").await.unwrap();
    assert_eq!(
        ops.edit_file(&path, "old", "new").await.unwrap(),
        "new updated\n"
    );
    assert_eq!(ops.list_directory(&dir, 20).await.unwrap(), ["file"]);
    assert_eq!(ops.find_files("*", &dir, 20).await.unwrap(), ["file"]);
    assert!(
        ops.grep_files(
            "new",
            PiGrepOptions {
                path: dir,
                ..Default::default()
            }
        )
        .await
        .unwrap()
        .contains("docs/file:1:new updated")
    );
    assert_eq!(
        std::fs::read(mirror.join("docs/file")).unwrap(),
        b"mirror decoy"
    );
}

#[tokio::test]
async fn grep_diagnostics_without_matches_remain_errors_for_otherwise_accepted_statuses() {
    let f = Fixture::new().await;
    f.seed("repo/existing", b"unmatched\n");
    let bin = f.root.join("stderr-only-bin");
    std::fs::create_dir(&bin).unwrap();
    let grep = bin.join("grep");
    let ops = f
        .ops()
        .await
        .with_env([("PATH".into(), format!("{}:/usr/bin:/bin", bin.display()))].into());
    for status in [0, 1, 141] {
        std::fs::write(
            &grep,
            format!("#!/bin/bash\nprintf 'read failed' >&2; exit {status}\n"),
        )
        .unwrap();
        std::fs::set_permissions(&grep, std::fs::Permissions::from_mode(0o700)).unwrap();
        let error = ops
            .grep_files(
                "match",
                PiGrepOptions {
                    path: "existing".into(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("stderr without matches must remain an error");
        assert!(error.to_string().contains("read failed"), "{error}");
    }
}

#[tokio::test]
async fn find_compatibility_uses_pinned_node_patterns_on_actual_files() {
    let fixture = Fixture::new().await;
    let names: Vec<String>=serde_json::from_str(r###"["a.ts", "b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", ".hidden.ts", "nested/a.ts", "nested/.hidden.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "a.tsx", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts", "a/z.ts", "a/?.ts", "a/.ts", "nested/nested/a.ts"]"###).unwrap();
    for name in &names {
        fixture.seed(&format!("repo/{name}"), b"inside");
    }
    let ops = fixture.ops().await;
    let cases: serde_json::Value=serde_json::from_str(r###"[{"pattern": "a{b}.ts", "matches": ["a{b}.ts"]}, {"pattern": "a{{b,c}}.ts", "matches": ["a{b}.ts", "a{c}.ts"]}, {"pattern": "a{1..3}.ts", "matches": ["a1.ts", "a2.ts", "a3.ts"]}, {"pattern": "a{01..05..2}.ts", "matches": ["a01.ts", "a03.ts", "a05.ts"]}, {"pattern": "./*.ts", "matches": []}, {"pattern": "a\\?.ts", "matches": ["a/?.ts", "a/z.ts"]}, {"pattern": "@(a|@(b)).ts", "matches": ["a.ts", "b.ts"]}, {"pattern": "{!,x}(a).ts", "matches": ["[a.ts", "a01.ts", "a03.ts", "a05.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a?.ts", "a\\?.ts", "a\\z.ts", "aa.ts", "ab.ts", "a{b}.ts", "a{c}.ts", "b.ts", "ba.ts", "{a.ts", "{b.ts", "}a.ts", "}b.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts"]}, {"pattern": "@({@,x}(a)).ts", "matches": ["a.ts"]}, {"pattern": "[{a,b}]a.ts", "matches": ["aa.ts", "ba.ts"]}, {"pattern": "*.{ts,tsx}", "matches": ["[a.ts", "a.ts", "a.tsx", "a01.ts", "a03.ts", "a05.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a?.ts", "a\\?.ts", "a\\z.ts", "aa.ts", "ab.ts", "a{b}.ts", "a{c}.ts", "b.ts", "ba.ts", "{a.ts", "{b.ts", "}a.ts", "}b.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts"]}, {"pattern": "**/*.ts", "matches": ["[a.ts", "a.ts", "a/?.ts", "a/z.ts", "a01.ts", "a03.ts", "a05.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a?.ts", "a\\?.ts", "a\\z.ts", "aa.ts", "ab.ts", "a{b}.ts", "a{c}.ts", "b.ts", "ba.ts", "nested/a.ts", "nested/nested/a.ts", "{a.ts", "{b.ts", "}a.ts", "}b.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts"]}, {"pattern": "@(a|b).ts", "matches": ["a.ts", "b.ts"]}, {"pattern": "!(a).ts", "matches": ["[a.ts", "a01.ts", "a03.ts", "a05.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a?.ts", "a\\?.ts", "a\\z.ts", "aa.ts", "ab.ts", "a{b}.ts", "a{c}.ts", "b.ts", "ba.ts", "{a.ts", "{b.ts", "}a.ts", "}b.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts"]}, {"pattern": "?.ts", "matches": ["a.ts", "b.ts", "é.ts"]}, {"pattern": "??.ts", "matches": ["[a.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a?.ts", "aa.ts", "ab.ts", "ba.ts", "{a.ts", "{b.ts", "}a.ts", "}b.ts", "éa.ts"]}, {"pattern": "*.ts", "matches": ["[a.ts", "a.ts", "a01.ts", "a03.ts", "a05.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a?.ts", "a\\?.ts", "a\\z.ts", "aa.ts", "ab.ts", "a{b}.ts", "a{c}.ts", "b.ts", "ba.ts", "{a.ts", "{b.ts", "}a.ts", "}b.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts"]}]"###).unwrap();
    let mut failures = Vec::new();
    for case in cases.as_array().unwrap() {
        let pattern = case["pattern"].as_str().unwrap();
        let expected: Vec<String> = serde_json::from_value(case["matches"].clone()).unwrap();
        let found = ops.find_files(pattern, ".", 1000).await;
        if !found.as_ref().is_ok_and(|found| found == &expected) {
            failures.push(format!("{pattern}: {found:?}, expected {expected:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn find_grouped_stars_and_class_boundaries_preserve_public_path_results() {
    let fixture = Fixture::new().await;
    for name in [
        "x.ts", "x(a).ts", "a/x.ts", "a/b/x.ts", "].ts", "@.ts", "(.ts", "a.ts", "|.ts", "b.ts",
        ").ts",
    ] {
        fixture.seed(&format!("repo/{name}"), b"inside");
    }
    let ops = fixture.ops().await;
    for (pattern, mut expected) in [
        ("@(**)/x.ts", vec!["a/x.ts"]),
        ("@(*)@(*)/x.ts", vec!["a/x.ts"]),
        ("*@(*)/x.ts", vec!["a/x.ts"]),
        ("@(*)*/x.ts", vec!["a/x.ts"]),
        ("@(*|a)@(*|b)/x.ts", vec!["a/x.ts"]),
        ("@({@,x}(a)).ts", vec!["a.ts", "x(a).ts"]),
        ("**/@(**)/x.ts", vec!["a/x.ts", "a/b/x.ts"]),
        (
            "[]@(a|b)].ts",
            vec!["].ts", "@.ts", "(.ts", "a.ts", "|.ts", "b.ts", ").ts"],
        ),
    ] {
        expected.sort();
        assert_eq!(
            ops.find_files(pattern, ".", 100).await.unwrap(),
            expected,
            "{pattern}"
        );
    }
    for pattern in [
        "a{b{c,d}.ts",
        "!(@(a|b)).ts",
        "+(a|+(b)).ts",
        "@(!|x)(a).ts",
        "@(@)(a).ts",
        "!@((a)).ts",
    ] {
        assert!(
            ops.find_files(pattern, ".", 100).await.is_err(),
            "{pattern}"
        );
    }
}
