//! Pinned Node24.13.1 path.matchesGlob results for the frozen Pi find consumer.
//! Source/probe identities are recorded in the owning upstream qualification evidence.
use adam_sandbox::pi_search_glob::FileGlob;
use serde_json::Value;

fn corpus() -> Value {
    serde_json::from_str(r###"{"candidates": ["a.ts", "b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", "./a.ts", ".hidden.ts", "nested/a.ts", "nested/.hidden.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "a.tsx", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts", "a/z.ts", "a/?.ts", "a/.ts", "nested/nested/a.ts"], "controls": [{"matches": ["a{b}.ts"], "pattern": "a{b}.ts"}, {"matches": ["a{b}.ts", "a{c}.ts"], "pattern": "a{{b,c}}.ts"}, {"matches": ["a1.ts", "a2.ts", "a3.ts"], "pattern": "a{1..3}.ts"}, {"matches": ["a01.ts", "a03.ts", "a05.ts"], "pattern": "a{01..05..2}.ts"}, {"matches": ["./a.ts"], "pattern": "./*.ts"}, {"matches": ["a/z.ts", "a/?.ts"], "pattern": "a\\?.ts"}, {"matches": ["a.ts", "b.ts"], "pattern": "@(a|@(b)).ts"}, {"matches": ["b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts"], "pattern": "{!,x}(a).ts"}, {"matches": ["a.ts"], "pattern": "@({@,x}(a)).ts"}, {"matches": ["aa.ts", "ba.ts"], "pattern": "[{a,b}]a.ts"}, {"matches": ["éa.ts"], "pattern": "é?.ts"}, {"matches": ["ab.ts", "a?.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "éa.ts", "aa.ts"], "pattern": "[éa]?.ts"}, {"matches": ["a.ts", "b.ts", "é.ts"], "pattern": "[[:alpha:]].ts"}, {"matches": ["a.ts", "b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "a.tsx", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts"], "pattern": "*.{ts,tsx}"}, {"matches": ["a.ts", "b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", "nested/a.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts", "a/z.ts", "a/?.ts", "nested/nested/a.ts"], "pattern": "**/*.ts"}, {"matches": ["a.ts", "b.ts"], "pattern": "@(a|b).ts"}, {"matches": ["b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts"], "pattern": "!(a).ts"}, {"matches": ["a.ts", "b.ts", "é.ts"], "pattern": "?.ts"}, {"matches": ["ab.ts", "a?.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "éa.ts", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts"], "pattern": "??.ts"}, {"matches": ["a.ts", "b.ts", "ab.ts", "a?.ts", "a\\z.ts", "a{b}.ts", "a{c}.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a01.ts", "a03.ts", "a05.ts", "é.ts", "éa.ts", "é😀.ts", "😀a.ts", "[a.ts", "{a.ts", "}a.ts", "aa.ts", "ba.ts", "{b.ts", "}b.ts", "a\\?.ts"], "pattern": "*.ts"}]}"###).unwrap()
}
fn verify(patterns: &[&str]) {
    let corpus = corpus();
    for pattern in patterns {
        let expected = corpus["controls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["pattern"] == *pattern)
            .unwrap();
        let glob = FileGlob::find(pattern).unwrap_or_else(|error| panic!("{pattern}: {error}"));
        let actual: Vec<_> = corpus["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| glob.matches(c.as_str().unwrap()).unwrap())
            .cloned()
            .collect();
        assert_eq!(
            &actual,
            expected["matches"].as_array().unwrap(),
            "{pattern}"
        );
    }
}

#[test]
fn singleton_and_nested_braces() {
    verify(&["a{b}.ts", "a{{b,c}}.ts"]);
}

#[test]
fn numeric_padded_stepped_ranges() {
    verify(&["a{1..3}.ts", "a{01..05..2}.ts"]);
}

#[test]
fn leading_dot_and_backslash_paths() {
    verify(&["./*.ts", "a\\?.ts"]);
}

#[test]
fn nested_extglobs() {
    verify(&["@(a|@(b)).ts"]);
}

#[test]
fn brace_generated_extglobs() {
    verify(&["{!,x}(a).ts", "@({@,x}(a)).ts"]);
}

#[test]
fn braces_inside_classes() {
    verify(&["[{a,b}]a.ts"]);
}

#[test]
fn unicode_gaps_remain_explicit_and_separate() {
    assert!(FileGlob::find("é?.ts").is_err());
    assert!(FileGlob::find("[éa]?.ts").is_err());
    assert!(
        FileGlob::find("[[:alpha:]].ts")
            .unwrap()
            .matches("é.ts")
            .is_err()
    );
}

#[test]
fn retained_forms() {
    verify(&[
        "*.{ts,tsx}",
        "**/*.ts",
        "@(a|b).ts",
        "!(a).ts",
        "?.ts",
        "??.ts",
        "*.ts",
    ]);
}

#[test]
fn ascii_ranges_dollar_braces_and_union_distribution_follow_primary_reference() {
    let corpus: Value=serde_json::from_str(r###"{"runtime": "v24.13.1", "platform": "darwin", "api": "node:path.matchesGlob", "candidates": ["file-03.ts", "file-02.ts", "file-01.ts", "file-3.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a5.ts", "aa.ts", "ab.ts", "ac.ts", "aZ.ts", "a[.ts", "a\\.ts", "a].ts", "a^.ts", "a_.ts", "a`.ts", "a.ts", "${a,b}.ts", "$a.ts", "$b.ts", "xay.ts", "xby.ts", "xayxby.ts", "xy.ts", "a.ts", "b.ts", "c.ts", "d.ts", ".hidden.ts"], "controls": [{"pattern": "file{-03..-01}.ts", "matches": ["file-03.ts", "file-02.ts", "file-01.ts"]}, {"pattern": "a{3..1}.ts", "matches": ["a1.ts", "a2.ts", "a3.ts"]}, {"pattern": "a{1..5..-2}.ts", "matches": ["a1.ts", "a3.ts", "a5.ts"]}, {"pattern": "a{c..a}.ts", "matches": ["aa.ts", "ab.ts", "ac.ts"]}, {"pattern": "a{Z..a}.ts", "matches": ["aa.ts", "aZ.ts", "a[.ts", "a].ts", "a^.ts", "a_.ts", "a`.ts", "a.ts", "a.ts"]}, {"pattern": "${a,b}.ts", "matches": ["${a,b}.ts"]}, {"pattern": "+(x@(a|b)y).ts", "matches": ["xay.ts", "xby.ts", "xayxby.ts"]}, {"pattern": "!(@(a|b)).ts", "matches": ["file-03.ts", "file-02.ts", "file-01.ts", "file-3.ts", "a1.ts", "a2.ts", "a3.ts", "a4.ts", "a5.ts", "aa.ts", "ab.ts", "ac.ts", "aZ.ts", "a[.ts", "a\\.ts", "a].ts", "a^.ts", "a_.ts", "a`.ts", "a.ts", "${a,b}.ts", "$a.ts", "$b.ts", "xay.ts", "xby.ts", "xayxby.ts", "xy.ts", "a.ts", "b.ts", "c.ts", "d.ts"]}, {"pattern": "@(a|@(b|c)).ts", "matches": ["a.ts", "a.ts", "b.ts", "c.ts"]}]}"###).unwrap();
    for row in corpus["controls"].as_array().unwrap() {
        let pattern = row["pattern"].as_str().unwrap();
        if pattern == "!(@(a|b)).ts" {
            // Exact primary Node witness is retained above; this semantics gap
            // is not part of the admitted positive-union adapter.
            assert!(FileGlob::find(pattern).is_err());
            continue;
        }
        let glob = FileGlob::find(pattern).unwrap();
        let found: Vec<_> = corpus["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| glob.matches(c.as_str().unwrap()).unwrap())
            .cloned()
            .collect();
        assert_eq!(&found, row["matches"].as_array().unwrap(), "{pattern}");
    }
}

#[test]
fn bounded_hostile_glob_compilation_child() {
    if std::env::var_os("ADAM_GLOB_BOUND_CHILD").is_none() {
        return;
    }
    serial_braces_and_empty_unions_finish_under_the_same_bounds();
    for pattern in [
        "a{1..999999999999999999999999999999999999}.ts".to_string(),
        "a{1..999999999}.ts".into(),
        "a{1..2..0}.ts".into(),
        format!("{}a{}", "@(".repeat(9), ")".repeat(9)),
        format!("{}a{}", "{".repeat(9), "}".repeat(9)),
        format!("{{{}}}", vec!["a"; 33].join(",")),
        "!(!(a)).ts".into(),
        "a".repeat(1025),
    ] {
        assert!(FileGlob::find(&pattern).is_err(), "{pattern}");
    }
    assert!(FileGlob::find("@(!(a)).ts").is_err());
    for pattern in ["!(a).ts", "{!,x}(a).ts"] {
        assert!(
            FileGlob::find(pattern)
                .unwrap()
                .matches(&format!("{}.ts", "a".repeat(400)))
                .is_err(),
            "{pattern}"
        );
    }
    assert!(
        FileGlob::find("*")
            .unwrap()
            .matches(&"a".repeat(4097))
            .is_err()
    );
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "Monotonic deadline supervises an isolated test subprocess, not a durable workflow"
)]
fn hostile_glob_inputs_finish_in_a_bounded_subprocess() {
    use std::{
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "bounded_hostile_glob_compilation_child",
            "--nocapture",
        ])
        .env("ADAM_GLOB_BOUND_CHILD", "1")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        if start.elapsed() > Duration::from_secs(3) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("glob admission/matching exceeded three seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn class_end_preserves_following_union_separator() {
    let glob = FileGlob::find("@(a[?]|@(b)).ts").unwrap();
    assert!(glob.matches("a?.ts").unwrap());
    assert!(glob.matches("b.ts").unwrap());
    assert!(!glob.matches("a.ts").unwrap());
}

#[test]
fn exact_one_group_does_not_synthesize_recursive_globstar() {
    for (pattern, expected) in [
        ("@(**)/x.ts", vec!["a/x.ts"]),
        ("@(**)", vec!["x.ts"]),
        ("**/@(**)/x.ts", vec!["a/x.ts", "a/b/x.ts"]),
    ] {
        let glob = FileGlob::find(pattern).unwrap();
        let actual: Vec<_> = ["x.ts", "a/x.ts", "a/b/x.ts"]
            .into_iter()
            .filter(|path| glob.matches(path).unwrap())
            .collect();
        assert_eq!(actual, expected, "{pattern}");
    }
}
#[test]
fn initial_closing_brackets_keep_members_outside_group_normalization() {
    let glob = FileGlob::find("[]@(a|b)].ts").unwrap();
    for name in ["].ts", "@.ts", "(.ts", "a.ts", "|.ts", "b.ts", ").ts"] {
        assert!(glob.matches(name).unwrap(), "{name}");
    }
    for name in ["ab.ts", "a|b.ts", "[a].ts"] {
        assert!(!glob.matches(name).unwrap(), "{name}");
    }
}
#[test]
fn malformed_outer_brace_with_nested_expansion_is_explicit_instead_of_literal() {
    assert!(FileGlob::find("a{b{c,d}.ts").is_err());
}

#[test]
fn brace_generated_group_retains_literal_parenthesis_alternative() {
    let glob = FileGlob::find("@({@,x}(a)).ts").unwrap();
    for name in ["a.ts", "x(a).ts"] {
        assert!(glob.matches(name).unwrap(), "{name}");
    }
    assert!(!glob.matches("xa.ts").unwrap());
}

#[test]
fn concatenated_group_wildcards_do_not_become_recursive_globstars() {
    for pattern in [
        "@(*)@(*)/x.ts",
        "*@(*)/x.ts",
        "@(*)*/x.ts",
        "@(*|a)@(*|b)/x.ts",
    ] {
        let glob = FileGlob::find(pattern).unwrap();
        let found: Vec<_> = ["x.ts", "a/x.ts", "a/b/x.ts"]
            .into_iter()
            .filter(|name| glob.matches(name).unwrap())
            .collect();
        assert_eq!(found, vec!["a/x.ts"], "{pattern}");
    }
}
#[test]
fn caller_nul_cannot_alias_internal_globstar_provenance() {
    assert!(FileGlob::find("\0/x.ts").is_err());
}
#[test]
fn serial_braces_and_empty_unions_finish_under_the_same_bounds() {
    for pattern in ["a{b}".repeat(180), "@()".repeat(250)] {
        if let Ok(glob) = FileGlob::find(&pattern) {
            assert!(!glob.matches("unrelated").unwrap());
        }
    }
}

#[test]
fn literal_parenthesis_component_does_not_hide_later_original_globstar() {
    let glob = FileGlob::find("(a/**/x.ts").unwrap();
    for name in ["(a/x.ts", "(a/b/x.ts", "(a/b/c/x.ts"] {
        assert!(glob.matches(name).unwrap(), "{name}");
    }
    assert!(!glob.matches("a/b/x.ts").unwrap());
}

#[test]
fn union_removal_cannot_synthesize_a_new_extglob_opener() {
    for pattern in ["@(!|x)(a).ts", "@(@)(a).ts", "@(+)(a).ts", "!@((a)).ts"] {
        assert!(FileGlob::find(pattern).is_err(), "{pattern}");
    }
}

#[test]
fn malformed_include_reports_the_native_compiler_error() {
    let error = FileGlob::include("[")
        .err()
        .expect("generic include keeps its compiler syntax errors");
    assert!(error.to_string().contains("invalid native file glob:"));
    assert!(error.to_string().contains("unclosed character class"));
}
