//! Pre-baseline AI a0f7700: execute real searches in the jailed managed backend.
use std::path::Path;

use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxRunOptions,
};
use adam_sandbox_shell::ShellBackend;
use adam_tools::tools::{GrepInput, execute_grep_on_sandbox};
use bytes::Bytes;

async fn session(root: &Path) -> Box<dyn SandboxBackendHandle> {
    ShellBackend
        .create(SandboxBackendCreateInput {
            template_key: None,
            session_key: "bounded-grep".into(),
            existing_metadata: None,
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: root.to_string_lossy().into_owned(),
            },
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn managed_grep_bounds_the_actual_producer_across_many_files() {
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    for index in 0..250 {
        sandbox
            .write_text_file(&format!("match-{index:03}.ts"), "needle\n".into())
            .await
            .unwrap();
    }
    let input = GrepInput {
        pattern: "needle".into(),
        glob: Some("*.ts".into()),
        literal: Some(true),
        limit: Some(3),
        ..Default::default()
    };
    let result = execute_grep_on_sandbox(&*sandbox, &input).await.unwrap();
    assert_eq!(result.match_count, 3);
    assert!(result.truncated);
    assert_eq!(
        result
            .content
            .lines()
            .filter(|line| line.contains(":1:needle"))
            .count(),
        3
    );
    let command = format!(
        "__adam_bounded_grep '{}'",
        serde_json::to_string(&input).unwrap()
    );
    let raw = sandbox
        .run(SandboxRunOptions::shell(command))
        .await
        .unwrap();
    assert_eq!(
        raw.stdout.lines().count(),
        3,
        "bound the builtin, not just the tool's rendered answer"
    );
    assert_eq!(
        raw.exit_code, 141,
        "the private builtin reports its actual producer fence"
    );
}

#[tokio::test]
async fn managed_grep_preserves_text_and_option_like_names_beside_binary_data() {
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    sandbox
        .write_text_file("-notes.txt", "hello from text\n".into())
        .await
        .unwrap();
    sandbox
        .write_binary_file("data.bin", Bytes::from_static(b"hello\n\0binary\n"))
        .await
        .unwrap();
    let input = GrepInput {
        pattern: "hello".into(),
        literal: Some(true),
        ..Default::default()
    };
    let result = execute_grep_on_sandbox(&*sandbox, &input).await.unwrap();
    assert!(result.content.contains("-notes.txt:1:hello from text"));
    assert!(!result.content.contains("data.bin"));
    let direct = execute_grep_on_sandbox(
        &*sandbox,
        &GrepInput {
            path: Some("/workspace/-notes.txt".into()),
            ..input
        },
    )
    .await
    .unwrap();
    assert!(direct.content.contains("hello from text"));
    assert_eq!(direct.match_count, 1);
}

#[tokio::test]
async fn managed_grep_reports_invalid_patterns_and_keeps_jail_boundary() {
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    sandbox
        .write_text_file("text.txt", "hello\n".into())
        .await
        .unwrap();
    let error = execute_grep_on_sandbox(
        &*sandbox,
        &GrepInput {
            pattern: "[".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("regex"), "{error}");
    let result = sandbox
        .run(SandboxRunOptions::shell(
            r#"__adam_bounded_grep '{"pattern":"hello","path":"/../../outside"}'"#,
        ))
        .await
        .unwrap();
    assert_ne!(result.exit_code, 0);
    assert!(result.stderr.contains("escape"));
}

#[tokio::test]
async fn managed_diagnostics_are_independently_bounded_and_plain_grep_is_unchanged() {
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    sandbox
        .write_text_file("text.txt", "needle\n".into())
        .await
        .unwrap();
    let ordinary = sandbox
        .run(SandboxRunOptions::shell("grep -n needle text.txt"))
        .await
        .unwrap();
    assert_eq!(ordinary.exit_code, 0);
    assert_eq!(ordinary.stdout, "1:needle\n");
    let request = serde_json::json!({"pattern": "[".repeat(20_000), "limit": 1});
    let command = format!(
        "__adam_bounded_grep {}",
        adam_tools::shell_quote::shell_quote(&request.to_string())
    );
    let raw = sandbox
        .run(SandboxRunOptions::shell(command))
        .await
        .unwrap();
    assert_eq!(raw.exit_code, 2);
    assert!(raw.stdout.is_empty());
    assert!(!raw.stderr.is_empty());
    assert!(raw.stderr.len() <= 8192);
}

#[cfg(unix)]
#[tokio::test]
async fn managed_context_fence_survives_an_earlier_traversal_diagnostic() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    for name in ["first.txt", "second.txt"] {
        sandbox
            .write_text_file(
                &format!("context-check/{name}"),
                "before\nneedle\nafter\n".into(),
            )
            .await
            .unwrap();
    }
    let directory = root
        .path()
        .join(".adam/sandbox/shell/sessions/bounded-grep/context-check");
    // Choose the filesystem's first actual entry, rather than assuming lexical or
    // creation order. Chmod changes no directory entries before either search.
    let denied = std::fs::read_dir(&directory)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    struct Restore(std::path::PathBuf, std::fs::Permissions);
    impl Drop for Restore {
        fn drop(&mut self) {
            std::fs::set_permissions(&self.0, self.1.clone()).unwrap();
        }
    }
    let _restore = Restore(
        denied.clone(),
        std::fs::metadata(&denied).unwrap().permissions(),
    );
    std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o0)).unwrap();
    if std::fs::read(&denied).is_ok() {
        // A privileged runner bypasses ordinary Unix mode checks. It cannot qualify
        // this traversal-error journey; other producer/jail controls still execute.
        eprintln!("permission-error fixture unavailable to this privileged runner");
        return;
    }
    let input = GrepInput {
        pattern: "needle".into(),
        path: Some("/workspace/context-check".into()),
        context: Some(1),
        limit: Some(3),
        ..Default::default()
    };
    let raw = sandbox
        .run(SandboxRunOptions::shell(format!(
            "__adam_bounded_grep {}",
            adam_tools::shell_quote::shell_quote(&serde_json::to_string(&input).unwrap())
        )))
        .await
        .unwrap();
    assert_eq!(raw.exit_code, 141, "{}", raw.stderr);
    assert_eq!(raw.stdout.lines().count(), 3);
    assert!(raw.stderr.contains("Permission denied"), "{}", raw.stderr);
    let result = execute_grep_on_sandbox(&*sandbox, &input).await.unwrap();
    assert_eq!(result.match_count, 1);
    assert!(
        result.truncated,
        "context rows consumed the global producer budget"
    );
    assert!(result.content.contains("Permission denied"));
    assert!(result.content.contains(":2:needle"));
}

#[tokio::test]
async fn managed_context_filters_and_byte_budgets_preserve_the_search_contract() {
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    sandbox
        .write_text_file("src/.hidden.ts", "before\nNEEDLE\nafter\n".into())
        .await
        .unwrap();
    sandbox
        .write_text_file("src/.git/ignored.ts", "NEEDLE\n".into())
        .await
        .unwrap();
    sandbox
        .write_text_file("src/ignored.txt", "NEEDLE\n".into())
        .await
        .unwrap();
    let result = execute_grep_on_sandbox(
        &*sandbox,
        &GrepInput {
            pattern: "needle".into(),
            glob: Some("*.{ts,tsx}".into()),
            ignore_case: Some(true),
            context: Some(1),
            path: Some("/workspace/src".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(result.match_count, 1);
    assert!(result.content.contains(".hidden.ts-1-before"));
    assert!(result.content.contains(".hidden.ts:2:NEEDLE"));
    assert!(result.content.contains(".hidden.ts-3-after"));
    assert!(!result.content.contains("ignored"));
    sandbox
        .write_text_file(
            "many.txt",
            format!("{}\n", "match 😀".repeat(400)).repeat(100),
        )
        .await
        .unwrap();
    let request = serde_json::json!({"pattern":"match", "limit":1000,"path":"/workspace/many.txt"});
    let raw = sandbox
        .run(SandboxRunOptions::shell(format!(
            "__adam_bounded_grep {}",
            adam_tools::shell_quote::shell_quote(&request.to_string())
        )))
        .await
        .unwrap();
    assert_eq!(raw.exit_code, 141);
    assert!(raw.stdout.len() <= 50 * 1024);
    assert!(raw.stderr.is_empty());
    let result = execute_grep_on_sandbox(
        &*sandbox,
        &GrepInput {
            pattern: "match".into(),
            path: Some("/workspace/many.txt".into()),
            limit: Some(1000),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(result.truncated);
    assert!(result.content.contains("truncated"));
}

#[cfg(unix)]
#[tokio::test]
async fn managed_search_never_follows_a_workspace_link_outside_the_jail() {
    let root = tempfile::tempdir().unwrap();
    let handle = session(root.path()).await;
    let sandbox = handle.session();
    std::fs::write(root.path().join("outside.txt"), "private-sentinel-needle\n").unwrap();
    let workspace = root
        .path()
        .join(".adam/sandbox/shell/sessions/bounded-grep");
    std::os::unix::fs::symlink(
        root.path().join("outside.txt"),
        workspace.join("outside-link"),
    )
    .unwrap();
    let result = execute_grep_on_sandbox(
        &*sandbox,
        &GrepInput {
            pattern: "needle".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(result.content, "No matches found");
    let missing = execute_grep_on_sandbox(
        &*sandbox,
        &GrepInput {
            pattern: "needle".into(),
            path: Some("/workspace/missing".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(missing.to_string().contains("No such file"));
    let malformed = sandbox
        .run(SandboxRunOptions::shell(
            "__adam_bounded_grep '{invalid json}'",
        ))
        .await
        .unwrap();
    assert_eq!(malformed.exit_code, 2);
    assert!(malformed.stderr.contains("invalid bounded-search request"));
}
