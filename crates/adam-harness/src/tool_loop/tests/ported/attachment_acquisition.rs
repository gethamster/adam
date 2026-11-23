//! Acquisition failure is attachment-local; history identity and direct IO errors survive.
use super::*;
use crate::attachment_staging::stage_tool_result_media;
use adam_context::sandbox_access::SandboxAccess;
use adam_definitions::sandbox::*;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ToolContentPart, ToolResultContentPart,
    ToolResultOutput, UserMessageKind,
};
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};

const PRIVATE_FAILURE: &str =
    "resume failed at provider-private-path; token=private-fixture-secret";

#[derive(Clone, Copy, Debug)]
enum Unavailable {
    Error,
    Missing,
}

struct UnavailableAccess {
    outcome: Unavailable,
    gets: StdArc<AtomicUsize>,
}

impl SandboxAccess for UnavailableAccess {
    fn get(&self) -> BoxFuture<'_, Result<Option<StdArc<dyn SandboxSession>>, BoxError>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            match self.outcome {
                Unavailable::Error => Err(PRIVATE_FAILURE.into()),
                Unavailable::Missing => Ok(None),
            }
        })
    }
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        panic!("attachment operations must not capture/recreate sandbox authority")
    }
    fn delete(&self, _: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        panic!("attachment acquisition cannot delete")
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        panic!("attachment acquisition cannot stop")
    }
    fn skill_handle(&self, _: &str) -> Box<dyn adam_definitions::skill::SkillHandle> {
        panic!("attachment acquisition cannot mount skills")
    }
}

fn unavailable(outcome: Unavailable) -> (adam_context::SharedContext, StdArc<AtomicUsize>) {
    let gets = StdArc::new(AtomicUsize::new(0));
    let access: StdArc<dyn SandboxAccess> = StdArc::new(UnavailableAccess {
        outcome,
        gets: gets.clone(),
    });
    (
        context_with(move |ctx| {
            ctx.set(&adam_context::keys::SANDBOX_KEY, access);
        }),
        gets,
    )
}

fn options(label: &str) -> JsonObject {
    object(json!({"fixture":label}))
}

fn returned_file(data: FileData) -> ToolResultOutput {
    ToolResultOutput::Content {
        value: vec![
            ToolResultContentPart::Text {
                text: "retained neighboring output".into(),
                provider_options: Some(options("neighbor")),
            },
            ToolResultContentPart::File {
                data,
                filename: Some("chart.png".into()),
                media_type: "image/png".into(),
                provider_options: Some(options("inline-file")),
            },
        ],
    }
}

fn returned_inline_variants() -> [ToolResultOutput; 2] {
    let file = returned_file(FileData::Bytes(small_image()));
    let mut canonical = file.clone();
    let ToolResultOutput::Content { value } = &mut canonical else {
        unreachable!()
    };
    value[1] = ToolResultContentPart::FileData {
        data: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, small_image()),
        filename: Some("chart.png".into()),
        media_type: "image/png".into(),
        provider_options: Some(options("inline-file")),
    };
    [file, canonical]
}

fn returned_note(note: &str) -> ToolResultOutput {
    ToolResultOutput::Content {
        value: vec![
            ToolResultContentPart::Text {
                text: "retained neighboring output".into(),
                provider_options: Some(options("neighbor")),
            },
            ToolResultContentPart::Text {
                text: note.into(),
                provider_options: None,
            },
        ],
    }
}

fn structured_history(output: ToolResultOutput) -> Vec<ModelMessage> {
    vec![
        ModelMessage::Tool {
            content: vec![
                ToolContentPart::ToolResult {
                    tool_call_id: "original-tool-call".into(),
                    tool_name: "inspect".into(),
                    output: output.clone(),
                    provider_options: Some(options("tool-result")),
                },
                ToolContentPart::ToolResult {
                    tool_call_id: "json-neighbor".into(),
                    tool_name: "status".into(),
                    output: ToolResultOutput::Json {
                        value: json!({"keep":true}),
                    },
                    provider_options: Some(options("json-result")),
                },
                ToolContentPart::ToolApprovalResponse {
                    approval_id: "existing-approval".into(),
                    approved: true,
                    reason: Some("original decision".into()),
                },
            ],
            provider_options: Some(options("tool-message")),
        },
        ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![
                AssistantContentPart::Text {
                    text: "assistant prefix".into(),
                    provider_options: Some(options("assistant-text")),
                },
                AssistantContentPart::ToolCall {
                    tool_call_id: "original-assistant-call".into(),
                    tool_name: "inspect".into(),
                    input: json!({"source":"original"}),
                    provider_executed: Some(true),
                    provider_options: Some(options("call")),
                },
                AssistantContentPart::ToolResult {
                    tool_call_id: "original-assistant-call".into(),
                    tool_name: "inspect".into(),
                    output,
                    provider_executed: Some(true),
                    provider_options: Some(options("assistant-result")),
                },
                AssistantContentPart::File {
                    data: FileData::Bytes(vec![1, 2, 3]),
                    media_type: "image/png".into(),
                    filename: Some("ordinary-assistant.png".into()),
                    provider_options: Some(options("ordinary-file")),
                },
            ]),
            provider_options: Some(options("assistant-message")),
        },
    ]
}

fn first_file(messages: &[ModelMessage]) -> &FileData {
    let ModelMessage::Tool { content, .. } = &messages[0] else {
        panic!("typed tool message")
    };
    let ToolContentPart::ToolResult {
        output: ToolResultOutput::Content { value },
        ..
    } = &content[0]
    else {
        panic!("typed content output")
    };
    let ToolResultContentPart::File { data, .. } = &value[1] else {
        panic!("staged typed file")
    };
    data
}

#[tokio::test]
async fn historical_tool_and_typed_assistant_refs_degrade_only_when_acquisition_is_unavailable() {
    for output in returned_inline_variants() {
        let (sandbox, mock) = fresh();
        let original = structured_history(output);
        let staged = adam_context::scoped(
            bound_context(Some(sandbox.clone()), None),
            stage_tool_result_media(original),
        )
        .await
        .unwrap();
        let reference = sandbox_ref(first_file(&staged));
        let ModelMessage::Tool { content, .. } = &staged[0] else {
            unreachable!()
        };
        let ToolContentPart::ToolResult {
            output: ToolResultOutput::Content { value },
            ..
        } = &content[0]
        else {
            unreachable!()
        };
        assert!(
            matches!(&value[1],ToolResultContentPart::File {provider_options:Some(retained),..} if retained == &options("inline-file")),
            "successful inline staging retains file provider options"
        );
        assert_eq!(
            mock.writes().len(),
            2,
            "each typed result is staged through the actual bound sandbox"
        );
        let note = format!(
            "FileNotFound: Current snapshot may be newer and does not contain {}.",
            reference.path
        );
        for outcome in [Unavailable::Error, Unavailable::Missing] {
            let (context, gets) = unavailable(outcome);
            let hydrated =
                adam_context::scoped(context, hydrate_sandbox_attachments(staged.clone()))
                    .await
                    .unwrap();
            assert_eq!(
                hydrated,
                structured_history(returned_note(&note)),
                "{outcome:?}: roles, IDs, providerExecuted, options and siblings are retained"
            );
            assert_eq!(
                gets.load(Ordering::SeqCst),
                1,
                "one real acquisition attempt per hydration"
            );
            assert!(
                !serde_json::to_string(&hydrated)
                    .unwrap()
                    .contains("private-fixture-secret")
            );
            assert!(
                matches!(first_file(&staged), FileData::Url(_)),
                "hydration cannot mutate historical refs"
            );
        }
    }
}

#[tokio::test]
async fn historical_user_ref_get_error_and_none_use_exact_existing_missing_file_rendering() {
    let (sandbox, _) = fresh();
    let parts = stage_parts(
        &sandbox,
        None,
        vec![file(
            FileData::Bytes(small_image()),
            "logo.png",
            "image/png",
        )],
    )
    .await;
    let reference = sandbox_ref(file_fields(&parts[0]).0);
    let history = vec![ModelMessage::User {
        content: UserMessageContent::Parts(parts.clone()),
        kind: Some(UserMessageKind::ContextState),
        metadata: Some(options("user-metadata")),
        provider_options: Some(options("user-message")),
    }];
    let expected = vec![ModelMessage::User {
        content: UserMessageContent::Parts(vec![text(&format!(
            "FileNotFound: Current snapshot may be newer and does not contain {}.",
            reference.path
        ))]),
        kind: Some(UserMessageKind::ContextState),
        metadata: Some(options("user-metadata")),
        provider_options: Some(options("user-message")),
    }];
    for outcome in [Unavailable::Error, Unavailable::Missing] {
        let (context, gets) = unavailable(outcome);
        assert_eq!(
            adam_context::scoped(context, hydrate_sandbox_attachments(history.clone()))
                .await
                .unwrap(),
            expected
        );
        assert_eq!(gets.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn missing_key_renders_historical_tool_refs_as_notes_and_ref_free_history_never_acquires() {
    let reference: FileData = FileData::Url("eve-sandbox:?path=%2Fworkspace%2Fattachments%2Fdeadbeefdeadbeef%2Fa.png&size=1&type=image%2Fpng".parse().unwrap());
    let history = adam_context::scoped(
        bound_context(None, None),
        hydrate_sandbox_attachments(structured_history(returned_file(reference))),
    )
    .await
    .unwrap();
    let encoded = serde_json::to_string(&history).unwrap();
    assert!(encoded.contains("FileNotFound"));
    assert!(!encoded.contains("eve-sandbox:"));
    let history = structured_history(returned_file(FileData::Bytes(small_image())));
    let (context, gets) = unavailable(Unavailable::Error);
    assert_eq!(
        adam_context::scoped(context, hydrate_sandbox_attachments(history.clone()))
            .await
            .unwrap(),
        history
    );
    assert_eq!(
        gets.load(Ordering::SeqCst),
        0,
        "ref-free typed history must not invoke get"
    );
}

#[tokio::test]
async fn unavailable_inbound_media_becomes_safe_notes_while_existing_references_keep_identity() {
    for outcome in [Unavailable::Error, Unavailable::Missing] {
        let (context, gets) = unavailable(outcome);
        let remote = UserContentPart::File {
            data: FileData::Url("https://files.fixture/chart.png".parse().unwrap()),
            filename: Some("remote.png".into()),
            media_type: "image/png".into(),
            provider_options: Some(options("remote")),
        };
        let image = UserContentPart::Image {
            image: FileData::Bytes(vec![1, 2, 3]),
            media_type: Some("image/png".into()),
            provider_options: Some(options("image")),
        };
        let reference = url_file(
            "eve-sandbox:?path=%2Fworkspace%2Fa.png&size=1&type=image%2Fpng",
            "/workspace/a.png",
            "image/png",
        );
        let content = UserContent::Parts(vec![
            text("see attached"),
            file(
                FileData::Bytes(b"hello".to_vec()),
                "notes.txt",
                "text/plain",
            ),
            remote.clone(),
            reference.clone(),
            image.clone(),
        ]);
        let staged = adam_context::scoped(context, stage_attachments_to_sandbox(content))
            .await
            .unwrap();
        assert_eq!(
            staged,
            UserContent::Parts(vec![
                text("see attached"),
                text("Attachment notes.txt could not be stored: no sandbox is available."),
                text("Attachment remote.png could not be stored: no sandbox is available."),
                reference,
                text("Attachment file could not be stored: no sandbox is available.")
            ])
        );
        assert_eq!(gets.load(Ordering::SeqCst), 1);
        assert!(
            !serde_json::to_string(&staged)
                .unwrap()
                .contains("private-fixture-secret")
        );
    }
}

#[tokio::test]
async fn post_tool_inline_file_get_error_and_none_become_exact_safe_returned_file_notes() {
    for outcome in [Unavailable::Error, Unavailable::Missing] {
        for output in returned_inline_variants() {
            let (context, gets) = unavailable(outcome);
            let staged =
                adam_context::scoped(context, stage_tool_result_media(structured_history(output)))
                    .await
                    .unwrap();
            assert_eq!(
                staged,
                structured_history(returned_note(
                    "Returned file chart.png (image/png) could not be stored."
                ))
            );
            assert_eq!(gets.load(Ordering::SeqCst), 1);
            assert!(
                !serde_json::to_string(&staged)
                    .unwrap()
                    .contains("private-fixture-secret")
            );
        }
    }
}

#[tokio::test]
async fn attachment_degradation_does_not_replace_or_recover_the_original_sandbox_access() {
    let (context, gets) = unavailable(Unavailable::Error);
    let access = context
        .lock()
        .get(&adam_context::keys::SANDBOX_KEY)
        .cloned()
        .unwrap();
    let _ = adam_context::scoped(
        context,
        stage_tool_result_media(structured_history(returned_file(FileData::Bytes(
            small_image(),
        )))),
    )
    .await
    .unwrap();
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    let error = access
        .get()
        .await
        .err()
        .expect("direct access must still return its original provider failure");
    assert_eq!(error.to_string(), PRIVATE_FAILURE);
    assert_eq!(
        gets.load(Ordering::SeqCst),
        2,
        "direct tools retain their own real acquisition attempt"
    );
}

#[tokio::test]
async fn post_tool_urls_refs_and_other_output_variants_keep_their_original_route_without_get() {
    let file_options = Some(options("untouched-file"));
    let output = ToolResultOutput::Content {
        value: vec![
            ToolResultContentPart::File {
                data: FileData::Url("https://files.fixture/chart.png".parse().unwrap()),
                media_type: "image/png".into(),
                filename: Some("remote.png".into()),
                provider_options: file_options.clone(),
            },
            ToolResultContentPart::File {
                data: FileData::Url(
                    "eve-sandbox:?path=%2Fworkspace%2Fa.png&size=1&type=image%2Fpng"
                        .parse()
                        .unwrap(),
                ),
                media_type: "image/png".into(),
                filename: Some("existing.png".into()),
                provider_options: file_options.clone(),
            },
            ToolResultContentPart::Media {
                data: "opaque-provider-media".into(),
                media_type: "image/png".into(),
                provider_options: file_options.clone(),
            },
            ToolResultContentPart::FileData {
                data: "opaque-provider-file".into(),
                media_type: "image/png".into(),
                filename: Some("opaque.png".into()),
                provider_options: file_options,
            },
        ],
    };
    let mut messages = structured_history(output);
    for output in [
        ToolResultOutput::Text {
            value: "text".into(),
        },
        ToolResultOutput::Json {
            value: json!({"data":"preserved"}),
        },
        ToolResultOutput::ErrorText {
            value: "tool error".into(),
        },
        ToolResultOutput::ErrorJson {
            value: json!({"error":true}),
        },
        ToolResultOutput::ExecutionDenied {
            reason: Some("denied".into()),
        },
    ] {
        messages.extend(structured_history(output));
    }
    let (context, gets) = unavailable(Unavailable::Error);
    assert_eq!(
        adam_context::scoped(context, stage_tool_result_media(messages.clone()))
            .await
            .unwrap(),
        messages
    );
    assert_eq!(
        gets.load(Ordering::SeqCst),
        0,
        "returned external URLs never acquire/fetch as fallback"
    );
}

struct IoFailureSandbox(StdArc<dyn SandboxSession>);
impl SandboxSession for IoFailureSandbox {
    fn id(&self) -> &str {
        self.0.id()
    }
    fn resolve_path(&self, path: &str) -> String {
        self.0.resolve_path(path)
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        self.0.run(options)
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.0.spawn(options)
    }
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        self.0.read_file(path)
    }
    fn read_binary_file(&self, _: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Err("fixture read IO failure".into()) })
    }
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        self.0.read_text_file(options)
    }
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.write_file(path, data)
    }
    fn write_binary_file(&self, _: &str, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("fixture write IO failure".into()) })
    }
    fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.write_text_file(path, text)
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.remove_path(options)
    }
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0.set_network_policy(policy)
    }
}

#[tokio::test]
async fn attachment_read_write_and_malformed_reference_failures_become_notes_while_direct_io_still_errors()
 {
    let (sandbox, _) = fresh();
    let parts = stage_parts(
        &sandbox,
        None,
        vec![file(
            FileData::Bytes(small_image()),
            "logo.png",
            "image/png",
        )],
    )
    .await;
    let fail: StdArc<dyn SandboxSession> = StdArc::new(IoFailureSandbox(sandbox));
    let hydrated = adam_context::scoped(
        bound_context(Some(fail.clone()), None),
        hydrate_sandbox_attachments(vec![user_parts(parts)]),
    )
    .await
    .unwrap();
    assert!(
        serde_json::to_string(&hydrated)
            .unwrap()
            .contains("FileNotFound")
    );
    let staged = adam_context::scoped(
        bound_context(Some(fail.clone()), None),
        stage_attachments_to_sandbox(UserContent::Parts(vec![file(
            FileData::Bytes(small_image()),
            "new.png",
            "image/png",
        )])),
    )
    .await
    .unwrap();
    assert!(
        serde_json::to_string(&staged)
            .unwrap()
            .contains("could not be stored")
    );
    let returned = adam_context::scoped(
        bound_context(Some(fail.clone()), None),
        stage_tool_result_media(structured_history(returned_file(FileData::Bytes(
            small_image(),
        )))),
    )
    .await
    .unwrap();
    assert!(
        serde_json::to_string(&returned)
            .unwrap()
            .contains("could not be stored")
    );
    let malformed = vec![user_parts(vec![url_file(
        "eve-sandbox:?path=%2Fworkspace%2Fbad.png&size=wrong&type=image%2Fpng",
        "bad.png",
        "image/png",
    )])];
    let projected = adam_context::scoped(
        bound_context(Some(fail.clone()), None),
        hydrate_sandbox_attachments(malformed),
    )
    .await
    .unwrap();
    assert!(
        serde_json::to_string(&projected)
            .unwrap()
            .contains("could not be read")
    );
    assert!(
        fail.read_binary_file("/workspace/direct.png")
            .await
            .unwrap_err()
            .to_string()
            .contains("fixture read IO failure")
    );
    assert!(
        fail.write_binary_file("/workspace/direct.png", Bytes::new())
            .await
            .unwrap_err()
            .to_string()
            .contains("fixture write IO failure")
    );
}
