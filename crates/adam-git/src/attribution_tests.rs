use super::*;
use std::collections::BTreeMap;
use std::sync::Mutex;

use adam_definitions::sandbox::{
    SandboxCommandResult, SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions,
    SandboxRunOptions,
};
use adam_definitions::{BoxFuture, BoxStream};
use bytes::Bytes;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Operation {
    Read(String),
    Write(String, String),
}
#[derive(Default)]
struct Files {
    contents: Mutex<BTreeMap<String, String>>,
    operations: Mutex<Vec<Operation>>,
}
impl Files {
    fn new(values: &[(&str, &str)]) -> Self {
        Self {
            contents: Mutex::new(
                values
                    .iter()
                    .map(|(path, body)| (path.to_string(), body.to_string()))
                    .collect(),
            ),
            ..Default::default()
        }
    }
    fn writes(&self) -> Vec<(String, String)> {
        self.operations
            .lock()
            .unwrap()
            .iter()
            .filter_map(|op| match op {
                Operation::Write(path, body) => Some((path.clone(), body.clone())),
                _ => None,
            })
            .collect()
    }
}
impl SandboxSession for Files {
    fn id(&self) -> &str {
        "attribution-files"
    }
    fn resolve_path(&self, path: &str) -> String {
        format!("/workspace/{path}")
    }
    fn run(&self, _: SandboxRunOptions) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async { panic!("Attribution must not execute commands") })
    }
    fn spawn(
        &self,
        _: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { panic!("Attribution must not spawn commands") })
    }
    fn read_file(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { panic!("Unexpected file API") })
    }
    fn read_binary_file(&self, _: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { panic!("Unexpected file API") })
    }
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        self.operations
            .lock()
            .unwrap()
            .push(Operation::Read(options.path.clone()));
        let value = self.contents.lock().unwrap().get(&options.path).cloned();
        Box::pin(async move { Ok(value) })
    }
    fn write_file(
        &self,
        _: &str,
        _: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { panic!("Unexpected file API") })
    }
    fn write_binary_file(&self, _: &str, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { panic!("Unexpected file API") })
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.operations
            .lock()
            .unwrap()
            .push(Operation::Write(path.to_string(), text.clone()));
        self.contents.lock().unwrap().insert(path.to_string(), text);
        Box::pin(async { Ok(()) })
    }
    fn remove_path(&self, _: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { panic!("Attribution must not remove files") })
    }
    fn set_network_policy(&self, _: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { panic!("Attribution must not acquire credentials") })
    }
}
fn author() -> GitHubCoAuthor {
    GitHubCoAuthor {
        name: "Alice Example".into(),
        email: "alice@example.test".into(),
    }
}
fn argv(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| (*v).into()).collect()
}
fn command(value: AttributedCommand) -> Vec<String> {
    match value {
        AttributedCommand::Command(argv) => argv,
        other => panic!("Expected command: {other:?}"),
    }
}

#[test]
fn validates_identity_before_constructing_a_single_trailer_line() {
    assert_eq!(
        co_author_trailer(&GitHubCoAuthor {
            name: " Alice Example ".into(),
            email: " alice@example.test ".into()
        })
        .unwrap(),
        "Co-authored-by: Alice Example <alice@example.test>"
    );
    for name in [
        "",
        "Alice\r\nInjected: yes",
        "Alice <owner>",
        "Alice\0Other",
    ] {
        assert!(
            co_author_trailer(&GitHubCoAuthor {
                name: name.into(),
                ..author()
            })
            .is_err()
        );
    }
    for email in [
        "",
        "missing-at",
        "a@",
        "@b",
        "a@b@c",
        "a @b",
        "a@b\nInjected: yes",
        "<a@b>",
        "a@b\0",
    ] {
        assert!(
            co_author_trailer(&GitHubCoAuthor {
                email: email.into(),
                ..author()
            })
            .is_err()
        );
    }
}

#[test]
fn appends_idempotently_and_extends_only_an_existing_trailer_paragraph() {
    let trailer = co_author_trailer(&author()).unwrap();
    assert_eq!(with_trailer(" \t\n", &trailer), trailer);
    assert_eq!(
        with_trailer("Summary   \n", &trailer),
        format!("Summary\n\n{trailer}")
    );
    assert_eq!(
        with_trailer(
            "Summary\r\n\r\nSigned-off-by: Bob <bob@example.test>\r\n",
            &trailer
        ),
        format!("Summary\r\n\r\nSigned-off-by: Bob <bob@example.test>\n{trailer}")
    );
    assert_eq!(
        with_trailer("Signed-off-by: Bob <bob@example.test>", &trailer),
        format!("Signed-off-by: Bob <bob@example.test>\n\n{trailer}")
    );
    let existing = "Summary\r\n\r\n  co-AUTHORED-by: alice example <ALICE@example.test>  \r\n\r\n";
    assert_eq!(with_trailer(existing, &trailer), existing);
    let once = with_trailer("Summary\n\nFixes: #123", &trailer);
    assert_eq!(with_trailer(&once, &trailer), once);
}

#[tokio::test]
async fn signed_commit_body_is_appended_without_mutating_original_arguments() {
    let sandbox = Files::default();
    let trailer = co_author_trailer(&author()).unwrap();
    let original = argv(&[
        "gh-signed-commit",
        "--repo",
        "acme/widgets",
        "--branch",
        "main",
        "-m",
        "title",
    ]);
    let result = command(
        attribute_command(
            &original,
            &author(),
            &sandbox,
            "/workspace",
            "/tmp/new-body",
        )
        .await
        .unwrap(),
    );
    assert_eq!(result[..original.len()], original);
    assert_eq!(
        &result[original.len()..],
        &["-b".to_string(), trailer.clone()]
    );
    let original = argv(&[
        "gh-signed-commit",
        "--repo",
        "acme/widgets",
        "--branch",
        "main",
        "-m",
        "title",
        "-b",
        "-b",
    ]);
    let snapshot = original.clone();
    let result = command(
        attribute_command(
            &original,
            &author(),
            &sandbox,
            "/workspace",
            "/tmp/new-body",
        )
        .await
        .unwrap(),
    );
    assert_eq!(original, snapshot);
    assert_eq!(result.last().unwrap(), &format!("-b\n\n{trailer}"));
    assert!(sandbox.operations.lock().unwrap().is_empty());
}

#[tokio::test]
async fn inline_and_separate_body_flags_preserve_other_options_and_body_data() {
    let sandbox = Files::default();
    let trailer = co_author_trailer(&author()).unwrap();
    for flag in [
        "--body=original body",
        "-boriginal body",
        "-b=original body",
    ] {
        let original = argv(&["gh", "pr", "create", "--title", "Title", flag, "--draft"]);
        let snapshot = original.clone();
        let result = command(
            attribute_command(
                &original,
                &author(),
                &sandbox,
                "/workspace",
                "/tmp/new-body",
            )
            .await
            .unwrap(),
        );
        assert_eq!(original, snapshot);
        assert_eq!(result[4], "Title");
        assert_eq!(result.last().unwrap(), "--draft");
        assert!(result[5].ends_with(&format!("original body\n\n{trailer}")));
    }
    let original = argv(&[
        "gh",
        "pr",
        "create",
        "--body",
        "first",
        "--body",
        "--body-file=literal body",
    ]);
    let result = command(
        attribute_command(
            &original,
            &author(),
            &sandbox,
            "/workspace",
            "/tmp/new-body",
        )
        .await
        .unwrap(),
    );
    assert_eq!(result[4], "first");
    assert_eq!(result[6], format!("--body-file=literal body\n\n{trailer}"));
    assert!(sandbox.operations.lock().unwrap().is_empty());
}

#[tokio::test]
async fn body_files_are_copied_to_fresh_path_with_original_contents_preserved() {
    let trailer = co_author_trailer(&author()).unwrap();
    for option in [
        vec!["--body-file", "../body.md"],
        vec!["--body-file=../body.md"],
        vec!["-F../body.md"],
        vec!["-F=../body.md"],
    ] {
        let sandbox = Files::new(&[(
            "/workspace/body.md",
            "Original body\n\nSigned-off-by: Bob <bob@example.test>\n",
        )]);
        let original = argv(&[vec!["gh", "pr", "create", "--title", "Title"], option].concat());
        let snapshot = original.clone();
        let result = command(
            attribute_command(
                &original,
                &author(),
                &sandbox,
                "/workspace/repo dir",
                "/tmp/fresh-body.md",
            )
            .await
            .unwrap(),
        );
        assert_eq!(original, snapshot);
        assert_eq!(
            sandbox.contents.lock().unwrap()["/workspace/body.md"],
            "Original body\n\nSigned-off-by: Bob <bob@example.test>\n"
        );
        assert_eq!(
            sandbox.writes(),
            vec![(
                "/tmp/fresh-body.md".into(),
                format!("Original body\n\nSigned-off-by: Bob <bob@example.test>\n{trailer}")
            )]
        );
        assert!(result.last().unwrap().ends_with("/tmp/fresh-body.md"));
    }
}

#[tokio::test]
async fn missing_file_returns_before_write_or_credential_and_preserves_argv() {
    let sandbox = Files::default();
    let original = argv(&["gh", "pr", "create", "--body-file", "missing.md"]);
    let snapshot = original.clone();
    assert_eq!(
        attribute_command(
            &original,
            &author(),
            &sandbox,
            "/workspace/repo",
            "/tmp/fresh-body.md"
        )
        .await
        .unwrap(),
        AttributedCommand::MissingBodyFile {
            path: "missing.md".into()
        }
    );
    assert_eq!(original, snapshot);
    assert_eq!(
        *sandbox.operations.lock().unwrap(),
        vec![Operation::Read("/workspace/repo/missing.md".into())]
    );
}

#[tokio::test]
async fn stdin_fill_editor_and_nonpublishing_commands_remain_unchanged() {
    let sandbox = Files::default();
    for original in [
        argv(&["gh", "pr", "create", "-F", "-"]),
        argv(&["gh", "pr", "create", "--body-file=-"]),
        argv(&["gh", "pr", "create", "-F-"]),
        argv(&["gh", "pr", "create", "--fill", "--title", "Title"]),
        argv(&["gh", "pr", "create", "--fill-first"]),
        argv(&["gh", "pr", "create", "--editor"]),
        argv(&["gh", "pr", "view", "7"]),
        argv(&["git", "status"]),
    ] {
        assert_eq!(
            command(
                attribute_command(
                    &original,
                    &author(),
                    &sandbox,
                    "/workspace",
                    "/tmp/fresh-body.md"
                )
                .await
                .unwrap()
            ),
            original
        );
    }
    assert!(sandbox.operations.lock().unwrap().is_empty());
}

#[tokio::test]
async fn invalid_identity_and_reused_destination_do_not_write_any_body() {
    let sandbox = Files::new(&[
        ("/workspace/source.md", "Original"),
        ("/tmp/existing.md", "Unrelated"),
    ]);
    let original = argv(&["gh", "pr", "create", "--body-file", "source.md"]);
    let invalid = GitHubCoAuthor {
        name: "Alice\nInjected: yes".into(),
        ..author()
    };
    assert!(
        attribute_command(
            &original,
            &invalid,
            &sandbox,
            "/workspace",
            "/tmp/fresh-body.md"
        )
        .await
        .is_err()
    );
    assert!(sandbox.operations.lock().unwrap().is_empty());
    assert!(
        attribute_command(
            &original,
            &author(),
            &sandbox,
            "/workspace",
            "/workspace/./source.md"
        )
        .await
        .is_err()
    );
    assert!(
        attribute_command(
            &original,
            &author(),
            &sandbox,
            "/workspace",
            "/tmp/existing.md"
        )
        .await
        .is_err()
    );
    assert!(sandbox.writes().is_empty());
    assert_eq!(
        sandbox.contents.lock().unwrap()["/workspace/source.md"],
        "Original"
    );
    assert_eq!(
        sandbox.contents.lock().unwrap()["/tmp/existing.md"],
        "Unrelated"
    );
}
