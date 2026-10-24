use super::*;
use adam_definitions::sandbox_filesystem::SandboxFileChangeKind;
use adam_sandbox::pi_remote_ops::PiExecOptions;
use std::sync::Mutex;

#[tokio::test]
async fn file_change_consumer_reports_successful_canonical_create_modify_and_edit_only() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/empty", b"");
    let changes = Arc::new(Mutex::new(Vec::new()));
    let record = changes.clone();
    let ops = fixture
        .ops()
        .await
        .with_file_change_listener(Arc::new(move |change| {
            record.lock().unwrap().push(change.clone());
        }));
    ops.write_file("created", "first").await.unwrap();
    ops.write_file("empty", "second").await.unwrap();
    ops.edit_file("created", "first", "third").await.unwrap();
    assert!(
        ops.write_file("/workspace/outside/denied", "bad")
            .await
            .is_err()
    );
    let changes = changes.lock().unwrap();
    assert_eq!(changes.len(), 3);
    assert_eq!(changes[0].kind, SandboxFileChangeKind::Create);
    assert_eq!(changes[0].relative_path, "created");
    assert_eq!(changes[0].content.as_ref(), b"first");
    assert_eq!(changes[1].kind, SandboxFileChangeKind::Modify);
    assert_eq!(changes[2].content.as_ref(), b"third");
}

#[cfg(unix)]
#[tokio::test]
async fn typed_search_preserves_source_sort_limits_globs_binary_skipping_and_bre() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/Zeta.txt", b"ab+\nabb\nabab\nNEEDLE\n");
    fixture.seed("repo/alpha.txt", b"before\nneedle\nafter\nlater\nneedle\n");
    fixture.seed("repo/-notes.txt", b"needle\n");
    fixture.seed("repo/data.bin", b"\0needle\n");
    fixture.seed("repo/nested/child.ts", b"needle\n");
    fixture.seed("outside/secret.txt", b"outside needle\n");
    fixture.link("../outside", "repo/descendant-link");
    let ops = fixture.ops().await;
    assert_eq!(
        ops.list_directory(".", 2).await.unwrap(),
        ["-notes.txt", "alpha.txt"]
    );
    assert_eq!(
        ops.find_files("**/*.ts", ".", 10).await.unwrap(),
        ["nested/child.ts"]
    );
    assert_eq!(
        ops.find_files("*.txt", "Zeta.txt", 1).await.unwrap(),
        ["Zeta.txt"]
    );
    assert_eq!(
        ops.find_files("**", ".", 0).await.unwrap(),
        Vec::<String>::new()
    );
    let matches = ops
        .grep_files(
            "needle",
            PiGrepOptions {
                literal: true,
                ignore_case: true,
                limit: 3,
                glob: Some("*.txt".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(matches.lines().count(), 3, "{matches}");
    assert!(!matches.contains("outside"));
    assert!(!matches.contains("data.bin"));
    assert!(!matches.contains("child.ts"));
    fixture.seed(
        "repo/dialect.txt",
        b"a+b
aab
ab
abab
a^b
a$b
*a
(
",
    );
    for (pattern, expected) in [
        ("a+b", ":1:a+b"),
        (r"a\+b", ":2:aab"),
        (r"\(ab\)\1", ":4:abab"),
        (r"a\{2\}b", ":2:aab"),
        (r"absent\|abab", ":4:abab"),
        ("a^b", ":5:a^b"),
        ("a$b", ":6:a$b"),
        ("*a", ":7:*a"),
        (r"[\(]", ":8:("),
    ] {
        let output = ops
            .grep_files(
                pattern,
                PiGrepOptions {
                    path: "dialect.txt".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(output.contains(expected), "{pattern}: {output}");
    }
    assert!(
        ops.grep_files("trailing\\", PiGrepOptions::default())
            .await
            .is_err()
    );
    let literal = ops
        .grep_files(
            "ab+",
            PiGrepOptions {
                path: "Zeta.txt".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(literal.contains(":1:ab+"), "{literal}");
    assert!(!literal.contains(":2:abb"), "{literal}");
    let repeated = ops
        .grep_files(
            r"ab\+",
            PiGrepOptions {
                path: "Zeta.txt".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(repeated.contains(":2:abb"), "{repeated}");
    let backref = ops
        .grep_files(
            r"\(ab\)\1",
            PiGrepOptions {
                path: "Zeta.txt".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(backref.contains(":3:abab"), "{backref}");
    assert_eq!(
        ops.grep_files("absent", PiGrepOptions::default())
            .await
            .unwrap(),
        "No matches found"
    );
    assert!(ops.grep_files("[", PiGrepOptions::default()).await.is_err());
    let context = ops
        .grep_files(
            "needle",
            PiGrepOptions {
                path: "alpha.txt".into(),
                context: 1,
                limit: 3,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(context.lines().count(), 3, "{context}");
    assert!(context.contains("-1-before"));
    assert!(context.contains(":2:needle"));
    assert!(context.contains("-3-after"));
    assert!(
        ops.grep_files(
            "needle",
            PiGrepOptions {
                path: "-notes.txt".into(),
                literal: true,
                ..Default::default()
            }
        )
        .await
        .unwrap()
        .contains("needle")
    );
}

#[tokio::test]
async fn typed_search_bounds_matches_across_many_files_before_materializing_output() {
    let fixture = Fixture::new().await;
    for index in 0..250 {
        fixture.seed(
            &format!("repo/match-{index:03}.ts"),
            b"match first\nmatch second\n",
        );
    }
    fixture.seed("repo/many.txt", ("match\n".repeat(5_000)).as_bytes());
    let ops = fixture.ops().await;
    for options in [
        PiGrepOptions {
            glob: Some("*.ts".into()),
            limit: 3,
            ..Default::default()
        },
        PiGrepOptions {
            path: "many.txt".into(),
            limit: 3,
            ..Default::default()
        },
    ] {
        let output = ops.grep_files("match", options).await.unwrap();
        assert_eq!(output.lines().count(), 3, "{output}");
        assert!(output.len() < 256);
    }
}

#[tokio::test]
async fn execution_consumer_preserves_buffered_output_seconds_timeout_and_caller_cancellation() {
    let fixture = Fixture::new().await;
    let output = Arc::new(Mutex::new(Vec::new()));
    let record = output.clone();
    let ops = fixture.ops().await;
    let result = ops
        .exec(
            "printf out; printf err >&2",
            ".",
            PiExecOptions {
                timeout_seconds: Some(30.0),
                on_data: Some(Arc::new(move |data| record.lock().unwrap().push(data))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0);
    assert_eq!(output.lock().unwrap().concat(), b"outerr");
    let abort = adam_definitions::context::CancelToken::new();
    abort.cancel();
    let result = ops
        .exec(
            "printf forbidden > should-not-exist",
            ".",
            PiExecOptions {
                abort: Some(abort),
                ..Default::default()
            },
        )
        .await;
    assert!(result.is_err() || result.unwrap().exit_code != 0);
    assert!(!fixture.root.join("repo/should-not-exist").exists());
    assert!(
        ops.exec("true", "../outside", PiExecOptions::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn configured_execution_environment_is_forwarded_without_ambient_lookup() {
    let fixture = Fixture::new().await;
    let output = Arc::new(Mutex::new(Vec::new()));
    let record = output.clone();
    let ops = fixture
        .ops()
        .await
        .with_env([("PI_APPROVED_VAR".into(), "configured value".into())].into());
    ops.exec(
        "printf '%s' \"$PI_APPROVED_VAR\"",
        ".",
        PiExecOptions {
            on_data: Some(Arc::new(move |bytes| record.lock().unwrap().push(bytes))),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(output.lock().unwrap().concat(), b"configured value");
}

#[tokio::test]
async fn native_bootstrap_logs_keep_newline_paths_on_one_line_and_omit_content() {
    let fixture = Fixture::new().await;
    let logs = Arc::new(Mutex::new(Vec::new()));
    let record = logs.clone();
    let session = adam_sandbox::create_logging_sandbox_session(
        fixture.handle.session(),
        Some(Arc::new(move |message| {
            record.lock().unwrap().push(message.to_owned())
        })),
    );
    let ops = Fixture::from_session(session).await;
    ops.write_file("name\nforged-record", "SECRET FILE CONTENT")
        .await
        .unwrap();
    let logs = logs.lock().unwrap();
    assert_eq!(logs.len(), 1);
    assert!(!logs[0].contains('\n'), "{}", logs[0]);
    assert!(!logs[0].contains("SECRET FILE CONTENT"));
}

#[tokio::test]
async fn basic_pattern_corner_cases_keep_source_character_class_anchor_and_newline_semantics() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/pattern.txt", b"^a\na\nb\n&\n[\nneedle\nother\n");
    let ops = fixture.ops().await;
    let mut failures = Vec::new();
    for (pattern, expected) in [
        ("^^a", ":1:^a"),
        ("[a&&b]", ":2:a"),
        ("[[]", ":5:["),
        ("needle\nother", ":6:needle"),
    ] {
        let output = ops
            .grep_files(
                pattern,
                PiGrepOptions {
                    path: "pattern.txt".into(),
                    ..Default::default()
                },
            )
            .await;
        if !output
            .as_ref()
            .is_ok_and(|output| output.contains(expected))
        {
            failures.push(format!("{pattern:?}: {output:?}"));
        }
    }
    let literal = ops
        .grep_files(
            "needle\nother",
            PiGrepOptions {
                path: "pattern.txt".into(),
                literal: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    if !literal.contains(":6:needle") || !literal.contains(":7:other") {
        failures.push(format!("literal alternative: {literal}"));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn find_globs_preserve_node_dotfile_brace_and_extglob_contract() {
    let fixture = Fixture::new().await;
    for name in ["a.ts", "a.tsx", "b.ts", ".hidden.ts"] {
        fixture.seed(&format!("repo/{name}"), b"inside");
    }
    let ops = fixture.ops().await;
    let mut failures = Vec::new();
    for (pattern, expected) in [
        ("*.ts", vec!["a.ts", "b.ts"]),
        ("*.{ts,tsx}", vec!["a.ts", "a.tsx", "b.ts"]),
        ("@(a|b).ts", vec!["a.ts", "b.ts"]),
        ("+(a|b).ts", vec!["a.ts", "b.ts"]),
    ] {
        let found = ops.find_files(pattern, ".", 1000).await;
        if !found.as_ref().is_ok_and(|found| found == &expected) {
            failures.push(format!("{pattern:?}: {found:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[cfg(unix)]
#[tokio::test]
async fn native_file_read_rejects_fifo_without_waiting_for_or_consuming_a_writer() {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    use std::sync::atomic::{AtomicBool, Ordering};
    let fixture = Fixture::new().await;
    let fifo = fixture.root.join("repo/fifo");
    assert!(
        std::process::Command::new("/usr/bin/mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = stop.clone();
    let writer = std::thread::spawn(move || {
        while !thread_stop.load(Ordering::Acquire) {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&fifo)
            {
                Ok(mut file) => {
                    let _ = file.write_all(b"must not be consumed");
                    return;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(1)),
            }
        }
    });
    let result = fixture.ops().await.read_buffer("fifo").await;
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    assert!(
        result.is_err(),
        "special files must not be opened as regular Pi files"
    );
}

#[tokio::test]
async fn find_glob_named_node_controls_cover_separators_globstar_negation_and_unicode_units() {
    let fixture = Fixture::new().await;
    for name in [
        "a.ts",
        "b.ts",
        "a?.ts",
        "nested/a.ts",
        "nested/.hidden.ts",
        "é.ts",
        "😀.ts",
    ] {
        fixture.seed(&format!("repo/{name}"), b"inside");
    }
    let ops = fixture.ops().await;
    let cases: &[(&str, &[&str])] = &[
        ("*.ts", &["a.ts", "a?.ts", "b.ts", "é.ts", "😀.ts"]),
        ("a[?].ts", &["a?.ts"]),
        ("?.ts", &["a.ts", "b.ts", "é.ts"]),
        ("**/a.ts", &["a.ts", "nested/a.ts"]),
        ("!(a).ts", &["a?.ts", "b.ts", "é.ts", "😀.ts"]),
    ];
    let mut failures = Vec::new();
    for (pattern, expected) in cases {
        let found = ops.find_files(pattern, ".", 1000).await;
        if !found.as_ref().is_ok_and(|found| found == expected) {
            failures.push(format!("{pattern}: {found:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn excessive_glob_forms_are_explicit_errors_not_false_no_matches() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/a.ts", b"inside");
    let ops = fixture.ops().await;
    for pattern in ["{a,b,c,d,e,f,g}.ts"] {
        assert!(
            ops.find_files(pattern, ".", 1000).await.is_err(),
            "{pattern}"
        );
    }
    assert!(ops.find_files(&"a".repeat(1025), ".", 1000).await.is_err());
    assert!(
        ops.grep_files("[[.ch.]]", PiGrepOptions::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn native_newline_search_label_obeys_physical_global_output_line_cap() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/first\nsecond", b"match\nmatch\n");
    let ops = fixture.ops().await;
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
        "physical line cap exceeded: {output:?}"
    );
    assert_eq!(
        ops.read_buffer("first\nsecond").await.unwrap().as_ref(),
        b"match\nmatch\n"
    );
}

#[tokio::test]
async fn native_source_object_consumes_explicit_host_mirror_paths_through_all_six_operations() {
    let fixture = Fixture::new().await;
    fixture.seed("repo/docs/file", b"old\n");
    let mirror = fixture.root.join("host-mirror");
    std::fs::create_dir_all(mirror.join("docs")).unwrap();
    std::fs::write(mirror.join("docs/file"), b"mirror decoy").unwrap();
    let mapper = Arc::new(
        adam_sandbox::pi_paths::PiPathMapper::new(
            mirror.clone(),
            cap_std::fs::Dir::open_ambient_dir(&mirror, cap_std::ambient_authority()).unwrap(),
            Fixture::policy(),
        )
        .unwrap(),
    );
    let ops = PiRemoteOps::new_with_paths(fixture.handle.session(), mapper)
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
