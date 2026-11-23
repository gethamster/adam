//! `harness/attachment-staging.integration.test.ts`, ported 1:1: staging and hydration through
//! the ambient context (`SANDBOX_KEY` bound to a mock sandbox access, the channel adapter under
//! `eve.channel`) rather than the explicit-argument unit seam.

use super::*;
use crate::attachment_staging::tests::{MockSandbox, mock_sandbox};
use crate::attachment_staging::{
    ATTACHMENTS_ROOT, hydrate_sandbox_attachments, stage_attachments_to_sandbox,
};
use adam_channel::adapter::{AdapterBehavior, ChannelAdapter, FetchFileFn, FetchFileResult};
use adam_channel::attachment_error::EveAttachmentError;
use adam_protocol::attachments::{decode_sandbox_ref, is_sandbox_ref_url};
use adam_protocol::{FileData, UserContentPart, UserMessageContent};
use regex::Regex;

/// The runtime's `eve.channel` key, declared locally so the harness tests need not link the
/// runtime; staging reads it by name.
static TEST_CHANNEL_KEY: adam_context::ContextKey<ChannelAdapter> =
    adam_context::ContextKey::transient(adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME);

type FetchResult = Result<Option<FetchFileResult>, adam_definitions::BoxError>;

struct FetchBehavior(StdArc<dyn Fn(String, JsonObject) -> FetchResult + Send + Sync>);

impl AdapterBehavior for FetchBehavior {
    fn fetch_file(&self) -> Option<FetchFileFn> {
        let fetch = StdArc::clone(&self.0);
        Some(StdArc::new(move |url, context| {
            let result = fetch(url, context.map(|c| c.state).unwrap_or_default());
            Box::pin(async move { result })
        }))
    }
}

fn fetching_adapter(
    state: JsonValue,
    fetch: impl Fn(String, JsonObject) -> FetchResult + Send + Sync + 'static,
) -> ChannelAdapter {
    ChannelAdapter::new(
        "custom-channel",
        Some(object(state)),
        StdArc::new(FetchBehavior(StdArc::new(fetch))),
    )
}

fn bound_context(
    sandbox: Option<StdArc<dyn adam_definitions::sandbox::SandboxSession>>,
    channel: Option<ChannelAdapter>,
) -> adam_context::SharedContext {
    context_with(move |ctx| {
        if let Some(session) = sandbox {
            let access: StdArc<dyn adam_context::sandbox_access::SandboxAccess> =
                StdArc::new(MockSandboxAccess(session));
            ctx.set(&adam_context::keys::SANDBOX_KEY, access);
        }
        if let Some(channel) = channel {
            ctx.set(&TEST_CHANNEL_KEY, channel);
        }
    })
}

async fn stage_in(
    sandbox: &StdArc<dyn adam_definitions::sandbox::SandboxSession>,
    channel: Option<ChannelAdapter>,
    content: UserContent,
) -> UserContent {
    adam_context::scoped(
        bound_context(Some(sandbox.clone()), channel),
        stage_attachments_to_sandbox(content),
    )
    .await
    .unwrap()
}

async fn stage_parts(
    sandbox: &StdArc<dyn adam_definitions::sandbox::SandboxSession>,
    channel: Option<ChannelAdapter>,
    parts: Vec<UserContentPart>,
) -> Vec<UserContentPart> {
    match stage_in(sandbox, channel, UserContent::Parts(parts)).await {
        UserContent::Parts(parts) => parts,
        other => panic!("expected parts, got {other:?}"),
    }
}

async fn hydrate_in(
    sandbox: &StdArc<dyn adam_definitions::sandbox::SandboxSession>,
    messages: Vec<ModelMessage>,
) -> Vec<ModelMessage> {
    adam_context::scoped(
        bound_context(Some(sandbox.clone()), None),
        hydrate_sandbox_attachments(messages),
    )
    .await
    .unwrap()
}

fn file(data: FileData, filename: &str, media_type: &str) -> UserContentPart {
    UserContentPart::File {
        data,
        filename: Some(filename.into()),
        media_type: media_type.into(),
        provider_options: None,
    }
}

fn url_file(url: &str, filename: &str, media_type: &str) -> UserContentPart {
    file(FileData::Url(url.parse().unwrap()), filename, media_type)
}

fn text(text: &str) -> UserContentPart {
    UserContentPart::Text {
        text: text.into(),
        provider_options: None,
    }
}

fn file_fields(part: &UserContentPart) -> (&FileData, &str, &str) {
    match part {
        UserContentPart::File {
            data,
            filename,
            media_type,
            ..
        } => (data, filename.as_deref().unwrap_or_default(), media_type),
        other => panic!("expected a file part, got {other:?}"),
    }
}

fn sandbox_ref(data: &FileData) -> adam_protocol::attachments::SandboxRef {
    match data {
        FileData::Url(url) if is_sandbox_ref_url(url) => decode_sandbox_ref(url).unwrap(),
        other => panic!("expected an eve-sandbox: ref, got {other:?}"),
    }
}

fn staged_path_pattern(name: &str) -> Regex {
    Regex::new(&format!(
        "^{ATTACHMENTS_ROOT}/[0-9a-f]{{16}}/{}$",
        regex::escape(name)
    ))
    .unwrap()
}

fn user_parts(parts: Vec<UserContentPart>) -> ModelMessage {
    ModelMessage::User {
        content: UserMessageContent::Parts(parts),
        kind: None,
        metadata: None,
        provider_options: None,
    }
}

fn hydrated_parts(messages: &[ModelMessage]) -> Vec<UserContentPart> {
    match &messages[0] {
        ModelMessage::User {
            content: UserMessageContent::Parts(parts),
            ..
        } => parts.clone(),
        other => panic!("expected user parts, got {other:?}"),
    }
}

fn is_file(part: &UserContentPart) -> bool {
    matches!(part, UserContentPart::File { .. })
}

fn fresh() -> (
    StdArc<dyn adam_definitions::sandbox::SandboxSession>,
    StdArc<MockSandbox>,
) {
    mock_sandbox()
}

// --- stageAttachmentsToSandbox (integration) ---------------------------------------------------

#[tokio::test]
async fn writes_file_part_bytes_into_the_active_sandbox_and_rewrites_data_to_an_eve_sandbox_ref() {
    let (sandbox, mock) = fresh();
    let csv = b"id,name\n1,alpha\n".to_vec();

    let staged = stage_parts(
        &sandbox,
        None,
        vec![
            text("summarize this csv"),
            file(FileData::Bytes(csv.clone()), "report.csv", "text/csv"),
        ],
    )
    .await;

    assert_eq!(staged.len(), 2);
    assert_eq!(staged[0], text("summarize this csv"));
    let (data, filename, media_type) = file_fields(&staged[1]);
    assert_eq!(media_type, "text/csv");
    let reference = sandbox_ref(data);
    assert_eq!(reference.media_type, "text/csv");
    assert_eq!(reference.size, csv.len() as u64);
    assert!(staged_path_pattern("report.csv").is_match(&reference.path));
    assert_eq!(filename, reference.path);
    let writes = mock.writes();
    assert_eq!(writes.len(), 1);
    assert!(staged_path_pattern("report.csv").is_match(&writes[0].path));
    assert_eq!(writes[0].content, csv);
}

#[tokio::test]
async fn exposes_the_staged_path_to_authored_tools_via_get_sandbox_read_file() {
    let (sandbox, _mock) = fresh();
    let payload = "id,name\n1,alpha\n";

    let staged = stage_parts(
        &sandbox,
        None,
        vec![file(
            FileData::Bytes(payload.as_bytes().to_vec()),
            "quarterly.csv",
            "text/csv",
        )],
    )
    .await;

    // eve's authored tool reads through `ctx.getSandbox()`; the same bound access resolves here.
    let (_, staged_path, _) = file_fields(&staged[0]);
    let ctx = bound_context(Some(sandbox.clone()), None);
    let access = ctx
        .lock()
        .get(&adam_context::keys::SANDBOX_KEY)
        .cloned()
        .unwrap();
    let live = access.get().await.unwrap().unwrap();
    let bytes = live.read_binary_file(staged_path).await.unwrap().unwrap();
    assert_eq!(std::str::from_utf8(&bytes).unwrap(), payload);
}

#[tokio::test]
async fn passes_text_only_messages_through_without_touching_the_sandbox() {
    let (sandbox, mock) = fresh();

    let result = stage_in(&sandbox, None, UserContent::Text("hello".into())).await;

    assert_eq!(result, UserContent::Text("hello".into()));
    assert!(mock.writes().is_empty());
}

#[tokio::test]
async fn passes_user_content_arrays_with_no_file_parts_through_untouched() {
    let (sandbox, mock) = fresh();
    let content = UserContent::Parts(vec![text("just text")]);

    let staged = stage_in(&sandbox, None, content.clone()).await;

    assert_eq!(staged, content);
    assert!(mock.writes().is_empty());
}

#[tokio::test]
async fn replaces_eligible_inline_file_with_a_note_when_no_sandbox_key_is_bound() {
    let content = UserContent::Parts(vec![file(
        FileData::Bytes(b"bytes".to_vec()),
        "orphan.txt",
        "text/plain",
    )]);

    let staged = adam_context::scoped(
        bound_context(None, None),
        stage_attachments_to_sandbox(content.clone()),
    )
    .await
    .unwrap();

    assert_eq!(
        staged,
        UserContent::Parts(vec![text(
            "Attachment orphan.txt could not be stored: no sandbox is available."
        )])
    );
}

#[tokio::test]
async fn dedupes_repeated_uploads_of_the_same_payload_within_one_session() {
    let (sandbox, mock) = fresh();
    let payload = b"shared-payload".to_vec();

    let first = stage_parts(
        &sandbox,
        None,
        vec![file(
            FileData::Bytes(payload.clone()),
            "one.txt",
            "text/plain",
        )],
    )
    .await;
    let second = stage_parts(
        &sandbox,
        None,
        vec![file(FileData::Bytes(payload), "two.txt", "text/plain")],
    )
    .await;

    let sha = |part: &UserContentPart| {
        let (_, filename, _) = file_fields(part);
        Regex::new("attachments/([0-9a-f]{16})/")
            .unwrap()
            .captures(filename)
            .map(|captures| captures[1].to_string())
    };
    assert!(sha(&first[0]).is_some());
    assert_eq!(sha(&first[0]), sha(&second[0]));
    assert_eq!(mock.writes().len(), 2);
}

#[tokio::test]
async fn resolves_url_file_parts_via_the_bound_adapter_s_fetch_file() {
    let resolved = b"resolved-ref-bytes".to_vec();
    let calls = StdArc::new(PlMutex::new(0usize));
    let counter = StdArc::clone(&calls);
    let bytes = resolved.clone();
    let adapter = fetching_adapter(
        json!({ "installationTeamId": "T_INSTALLATION" }),
        move |url, state| {
            *counter.lock() += 1;
            assert_eq!(url, "https://example.com/file");
            assert_eq!(
                JsonValue::Object(state),
                json!({ "installationTeamId": "T_INSTALLATION" })
            );
            Ok(Some(FetchFileResult::from(bytes::Bytes::from(
                bytes.clone(),
            ))))
        },
    );
    let (sandbox, mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![
            text("what do you see?"),
            url_file("https://example.com/file", "report.csv", "text/csv"),
        ],
    )
    .await;

    assert_eq!(*calls.lock(), 1);
    assert_eq!(staged.len(), 2);
    let (data, filename, _) = file_fields(&staged[1]);
    assert!(staged_path_pattern("report.csv").is_match(filename));
    let reference = sandbox_ref(data);
    assert_eq!(reference.size, resolved.len() as u64);
    assert_eq!(reference.media_type, "text/csv");
    assert_eq!(reference.path, filename);
    let writes = mock.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].content, resolved);
}

#[tokio::test]
async fn refines_file_part_media_type_when_fetch_file_returns_a_fetch_file_result() {
    let adapter = fetching_adapter(json!({}), |_, _| {
        Ok(Some(FetchFileResult {
            bytes: bytes::Bytes::from_static(b"\x89PNG\r\n\x1a\nPNGDATA"),
            media_type: Some("image/png".into()),
            filename: None,
        }))
    });
    let (sandbox, _mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![url_file(
            "https://example.com/image",
            "image",
            "application/octet-stream",
        )],
    )
    .await;

    assert_eq!(file_fields(&staged[0]).2, "image/png");
}

#[tokio::test]
async fn preserves_file_part_media_type_when_fetch_file_returns_a_bare_buffer() {
    let adapter = fetching_adapter(json!({}), |_, _| {
        Ok(Some(FetchFileResult::from(bytes::Bytes::from_static(
            b"CSV",
        ))))
    });
    let (sandbox, _mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![url_file(
            "https://example.com/report.csv",
            "report.csv",
            "text/csv",
        )],
    )
    .await;

    assert_eq!(file_fields(&staged[0]).2, "text/csv");
}

#[tokio::test]
async fn unresolved_non_https_files_become_notes_before_history_without_a_channel_resolver() {
    let adapter = ChannelAdapter::new(
        "custom-channel",
        Some(JsonObject::new()),
        StdArc::new(adam_channel::adapter::NoBehavior),
    );
    let (sandbox, mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![url_file(
            "custom:file-not-resolved",
            "a.bin",
            "application/octet-stream",
        )],
    )
    .await;

    assert!(
        matches!(&staged[0], UserContentPart::Text { text, .. } if text.contains("Only public https://"))
    );
    assert!(mock.writes().is_empty());
}

#[tokio::test]
async fn degrades_plain_resolver_errors_to_a_channel_neutral_safe_note() {
    let adapter = fetching_adapter(json!({}), |_, _| {
        Err("boom https://secret.example/file?token=private".into())
    });
    let (sandbox, mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![url_file(
            "https://example.com/a.bin",
            "a.bin",
            "application/octet-stream",
        )],
    )
    .await;

    assert_eq!(
        staged,
        vec![text(
            "Attachment a.bin could not be retrieved: Attachment retrieval failed in the \"custom-channel\" channel."
        )]
    );
    assert!(!format!("{staged:?}").contains("secret.example"));
    assert!(mock.writes().is_empty());
}

#[tokio::test]
async fn exposes_a_channel_authored_safe_resolver_error_to_the_model() {
    let adapter = fetching_adapter(json!({}), |_, _| {
        Err(Box::new(EveAttachmentError::resolver_threw(
            Some("custom-channel"),
            "Slack file fetch returned HTTP 403.",
        )))
    });
    let (sandbox, mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![url_file(
            "https://example.com/a.bin",
            "a.bin",
            "application/octet-stream",
        )],
    )
    .await;

    assert_eq!(
        staged,
        vec![text(
            "Attachment a.bin could not be retrieved: Slack file fetch returned HTTP 403."
        )]
    );
    assert!(mock.writes().is_empty());
}

#[tokio::test]
async fn stages_sibling_attachments_when_one_resolver_call_fails() {
    let adapter = fetching_adapter(json!({}), |url, _| {
        if url.ends_with("missing.bin") {
            return Err(Box::new(EveAttachmentError::resolver_threw(
                Some("custom-channel"),
                "Attachment service returned HTTP 503.",
            )));
        }
        Ok(Some(FetchFileResult::from(bytes::Bytes::from_static(
            b"available",
        ))))
    });
    let (sandbox, mock) = fresh();

    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![
            url_file(
                "https://example.com/missing.bin",
                "missing.bin",
                "application/octet-stream",
            ),
            url_file(
                "https://example.com/available.bin",
                "available.bin",
                "application/octet-stream",
            ),
        ],
    )
    .await;

    assert_eq!(
        staged[0],
        text(
            "Attachment missing.bin could not be retrieved: Attachment service returned HTTP 503."
        )
    );
    assert!(file_fields(&staged[1]).1.ends_with("/available.bin"));
    assert_eq!(mock.writes().len(), 1);
}

#[tokio::test]
async fn stages_images_and_files_alongside_text_in_the_same_user_message() {
    let (sandbox, mock) = fresh();
    let image = UserContentPart::Image {
        image: FileData::Bytes(vec![137, 80, 78, 71]),
        media_type: Some("image/png".into()),
        provider_options: None,
    };

    let staged = stage_parts(
        &sandbox,
        None,
        vec![
            text("what do you see?"),
            image.clone(),
            file(FileData::Bytes(b"text".to_vec()), "notes.txt", "text/plain"),
        ],
    )
    .await;

    assert_eq!(staged.len(), 3);
    assert_eq!(staged[0], text("what do you see?"));
    let image_ref = sandbox_ref(file_fields(&staged[1]).0);
    assert_eq!(image_ref.size, 4);
    assert_eq!(image_ref.media_type, "application/octet-stream");
    assert!(
        Regex::new("/attachments/[0-9a-f]{16}/notes\\.txt$")
            .unwrap()
            .is_match(file_fields(&staged[2]).1)
    );
    assert_eq!(mock.writes().len(), 2);
}

// --- hydrateSandboxAttachments (integration) ---------------------------------------------------

fn small_image() -> Vec<u8> {
    let mut bytes = vec![0x89; 1024];
    bytes[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    bytes[16..20].copy_from_slice(&1_u32.to_be_bytes());
    bytes[20..24].copy_from_slice(&1_u32.to_be_bytes());
    bytes
}

fn small_pdf() -> Vec<u8> {
    let mut bytes = vec![0x25; 1024];
    bytes[..5].copy_from_slice(b"%PDF-");
    bytes
}

/// Stages `parts` in `sandbox`, then hydrates the staged user message against `hydrate_with`.
async fn stage_then_hydrate(
    sandbox: &StdArc<dyn adam_definitions::sandbox::SandboxSession>,
    hydrate_with: &StdArc<dyn adam_definitions::sandbox::SandboxSession>,
    parts: Vec<UserContentPart>,
) -> (Vec<UserContentPart>, Vec<UserContentPart>) {
    let staged = stage_parts(sandbox, None, parts).await;
    let hydrated = hydrate_in(hydrate_with, vec![user_parts(staged.clone())]).await;
    (staged, hydrated_parts(&hydrated))
}

#[tokio::test]
async fn hydrates_small_images_inline_as_bytes_provider_consumes_them_multimodally() {
    let (sandbox, _mock) = fresh();

    let (staged, hydrated) = stage_then_hydrate(
        &sandbox,
        &sandbox,
        vec![
            text("describe the image"),
            file(FileData::Bytes(small_image()), "logo.png", "image/png"),
        ],
    )
    .await;

    let staged_file = staged.iter().find(|part| is_file(part)).unwrap();
    sandbox_ref(file_fields(staged_file).0);
    let hydrated_file = hydrated.iter().find(|part| is_file(part)).unwrap();
    let (data, filename, media_type) = file_fields(hydrated_file);
    assert_eq!(data, &FileData::Bytes(small_image()));
    assert_eq!(media_type, "image/png");
    assert!(staged_path_pattern("logo.png").is_match(filename));
}

#[tokio::test]
async fn hydrates_small_pdfs_inline_as_bytes_provider_handles_them_natively() {
    let (sandbox, _mock) = fresh();

    let (_, hydrated) = stage_then_hydrate(
        &sandbox,
        &sandbox,
        vec![file(
            FileData::Bytes(small_pdf()),
            "doc.pdf",
            "application/pdf",
        )],
    )
    .await;

    let (data, _, media_type) = file_fields(hydrated.iter().find(|part| is_file(part)).unwrap());
    assert_eq!(data, &FileData::Bytes(small_pdf()));
    assert_eq!(media_type, "application/pdf");
}

#[tokio::test]
async fn substitutes_non_inlinable_file_parts_with_a_text_reference_pointing_at_the_sandbox_path() {
    let (sandbox, _mock) = fresh();

    let (staged, hydrated) = stage_then_hydrate(
        &sandbox,
        &sandbox,
        vec![
            text("summarize"),
            file(
                FileData::Bytes(b"id,name\n1,alpha\n".to_vec()),
                "report.csv",
                "text/csv",
            ),
        ],
    )
    .await;

    let staged_file = staged.iter().find(|part| is_file(part)).unwrap();
    sandbox_ref(file_fields(staged_file).0);
    let staged_path = file_fields(staged_file).1.to_string();
    assert_eq!(
        hydrated,
        vec![
            text("summarize"),
            text(&format!("Attached file {staged_path} (text/csv)")),
        ]
    );
}

async fn assert_oversized_renders_text_reference(bytes: Vec<u8>, filename: &str, media_type: &str) {
    let (sandbox, _mock) = fresh();

    let (staged, hydrated) = stage_then_hydrate(
        &sandbox,
        &sandbox,
        vec![file(FileData::Bytes(bytes), filename, media_type)],
    )
    .await;

    let staged_path = file_fields(&staged[0]).1.to_string();
    assert_eq!(
        hydrated[0],
        text(&format!("Attached file {staged_path} ({media_type})"))
    );
}

#[tokio::test]
async fn treats_oversized_images_3_mib_as_non_inlinable_renders_a_text_reference_instead_of_bytes()
{
    assert_oversized_renders_text_reference(
        {
            let mut bytes = small_image();
            bytes.resize(3 * 1024 * 1024 + 1, 0x89);
            bytes
        },
        "huge.png",
        "image/png",
    )
    .await;
}

#[tokio::test]
async fn treats_oversized_pdfs_20_mib_as_non_inlinable_renders_a_text_reference_instead_of_bytes() {
    assert_oversized_renders_text_reference(
        {
            let mut bytes = small_pdf();
            bytes.resize(20 * 1024 * 1024 + 1, 0x25);
            bytes
        },
        "huge.pdf",
        "application/pdf",
    )
    .await;
}

#[tokio::test]
async fn treats_unknown_binary_media_types_as_non_inlinable_renders_a_text_reference() {
    assert_oversized_renders_text_reference(
        vec![0x00, 0x01, 0x02, 0x03],
        "payload.bin",
        "application/octet-stream",
    )
    .await;
}

#[tokio::test]
async fn returns_the_input_array_unchanged_no_allocation_when_no_messages_contain_sandbox_refs() {
    let (sandbox, _mock) = fresh();
    let messages = vec![ModelMessage::user_text("plain text")];

    let hydrated = hydrate_in(&sandbox, messages.clone()).await;

    assert_eq!(hydrated, messages);
}

#[tokio::test]
async fn is_idempotent_on_inline_buffer_file_parts() {
    let (sandbox, _mock) = fresh();
    let messages = vec![user_parts(vec![file(
        FileData::Bytes(b"hi".to_vec()),
        "hi.txt",
        "text/plain",
    )])];

    let hydrated = hydrate_in(&sandbox, messages.clone()).await;

    assert_eq!(hydrated, messages);
}

#[tokio::test]
async fn degrades_to_a_text_reference_when_an_inlinable_sandbox_ref_points_at_a_missing_file() {
    let (sandbox, _mock) = fresh();
    let dangling = "eve-sandbox:?path=%2Fworkspace%2Fattachments%2Fdeadbeefdeadbeef%2Fghost.png&size=5&type=image%2Fpng";
    let messages = vec![user_parts(vec![
        text("what's in the image?"),
        url_file(
            dangling,
            "/workspace/attachments/deadbeefdeadbeef/ghost.png",
            "image/png",
        ),
    ])];

    let hydrated = hydrated_parts(&hydrate_in(&sandbox, messages).await);

    assert_eq!(
        hydrated,
        vec![
            text("what's in the image?"),
            text(
                "FileNotFound: Current snapshot may be newer and does not contain /workspace/attachments/deadbeefdeadbeef/ghost.png."
            ),
        ]
    );
}

#[tokio::test]
async fn survives_a_resume_after_the_staging_sandbox_was_torn_down_276() {
    let (staging, _staging_mock) = fresh();
    let (fresh_sandbox, _fresh_mock) = fresh();

    let (staged, hydrated) = stage_then_hydrate(
        &staging,
        &fresh_sandbox,
        vec![
            text("describe the image"),
            file(FileData::Bytes(small_image()), "logo.png", "image/png"),
        ],
    )
    .await;

    let staged_path = file_fields(staged.iter().find(|part| is_file(part)).unwrap())
        .1
        .to_string();
    assert_eq!(
        hydrated,
        vec![
            text("describe the image"),
            text(&format!(
                "FileNotFound: Current snapshot may be newer and does not contain {staged_path}."
            )),
        ]
    );
}

#[tokio::test]
async fn does_not_touch_the_sandbox_when_every_ref_is_non_inlinable_text_references_carry_all_the_info()
 {
    let (sandbox, mock) = fresh();
    let staged = stage_parts(
        &sandbox,
        None,
        vec![file(
            FileData::Bytes(b"id,name\n1,alpha\n".to_vec()),
            "r.csv",
            "text/csv",
        )],
    )
    .await;

    // A second mock with no writes answers every read with "missing": if hydration read the
    // bytes, the text reference would turn into a FileNotFound note.
    let (empty, _empty_mock) = fresh();
    let hydrated = hydrated_parts(&hydrate_in(&empty, vec![user_parts(staged.clone())]).await);

    let staged_path = file_fields(&staged[0]).1.to_string();
    assert_eq!(
        hydrated,
        vec![text(&format!("Attached file {staged_path} (text/csv)"))]
    );
    assert_eq!(mock.writes().len(), 1);
}

#[path = "attachment_final_policy.rs"]
mod final_upload_policy;

#[path = "attachment_integrity.rs"]
mod staged_integrity;

#[path = "attachment_acquisition.rs"]
mod sandbox_acquisition;

#[tokio::test]
async fn cancelled_preamble_preserves_staged_attachment_in_recoverable_input_or_history() {
    for cancel in [true, false] {
        let (sandbox, written) = fresh();
        let context = bound_context(Some(sandbox), None);
        let collector = EventCollector::new();
        let model =
            ScriptedModel::new(|_, _| panic!("a preamble cancellation must precede the model"));
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        );
        config.handle_event = Some(hooked_emit(&collector, move |event| {
            if event.event_type() == "turn.started" {
                return Err(if cancel {
                    HarnessError::turn_cancelled()
                } else {
                    boundary_denied("stop before model")
                });
            }
            Ok(())
        }));
        let input = StepInput {
            message: Some(UserContent::Parts(vec![
                text("Keep my attachment."),
                file(FileData::Bytes(small_image()), "keep.png", "image/png"),
            ])),
            ..Default::default()
        };
        let result = adam_context::scoped(
            context.clone(),
            ToolLoopHarness::new(config).run_step(test_session(), Some(input)),
        )
        .await;
        assert_eq!(model.calls(), 0);
        assert_eq!(
            written.writes().len(),
            1,
            "the real file was staged before the preamble"
        );
        if cancel {
            assert!(matches!(result, Err(HarnessError::TurnCancelled { .. })));
            let (_, pending) =
                crate::applied_session::read(&context).expect("applied cancellation state");
            let pending = pending.expect("input cancelled before admission remains recoverable");
            let encoded = serde_json::to_string(&pending).unwrap();
            assert!(
                encoded.contains("eve-sandbox:"),
                "recovery must retain the staged reference, not only the old inline payload"
            );
            let restored: StepInput = serde_json::from_str(&encoded).unwrap();
            assert_eq!(
                serde_json::to_value(restored).unwrap(),
                serde_json::to_value(pending).unwrap()
            );
        } else {
            let result = result.unwrap();
            assert!(result.next.is_park());
            let encoded = serde_json::to_string(&result.session).unwrap();
            assert!(
                encoded.contains("eve-sandbox:"),
                "a handled boundary failure must retain the uploaded message"
            );
            let _: HarnessSession = serde_json::from_str(&encoded).unwrap();
        }
    }
}
