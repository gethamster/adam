//! Attachment staging into the sandbox and hydration for one model call
//! (`harness/attachment-staging.ts`, `internal/attachments/data.ts`).

use std::sync::Arc;

use adam_channel::adapter::{ChannelAdapter, FetchFileContext, FetchFileResult, get_adapter_kind};
use adam_channel::attachment_error::EveAttachmentError;
use adam_channel::upload_policy::{
    UploadPolicy, evaluate_file_bytes, format_upload_policy_violation, is_uploads_disabled,
    verify_media_type,
};
use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
use adam_context::keys::SANDBOX_KEY;
use adam_context::sandbox_access::SandboxAccess;
use adam_context::{ContextReader, ContextReaderExt, current_context};
use adam_definitions::sandbox::SandboxSession;
use adam_protocol::attachments::media_metadata::{MediaMetadata, read_media_metadata};
use adam_protocol::attachments::{
    SandboxRef, decode_sandbox_ref, deserialize_url_file_part, encode_sandbox_ref,
    is_sandbox_ref_url, is_serialized_url_file_part,
};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, FileData, JsonValue, ModelMessage,
    TaggedFileData, ToolContentPart, ToolResultContentPart, ToolResultOutput, UserContent,
    UserContentPart, UserMessageContent,
};
use base64::Engine;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::attachment_fetch::PublicDownloads;
use crate::error::{HarnessError, HarnessResult};
use adam_model::http::public_url::PublicUrlNetwork;

/// Sandbox directory where inbound file attachments are staged before the model call.
pub const ATTACHMENTS_ROOT: &str = "/workspace/attachments";
const SHA_PREFIX_LENGTH: usize = 16;
const DEFAULT_MEDIA_TYPE: &str = "application/octet-stream";

/// Reads the channel adapter the runtime stored under `eve.channel`, when one is bound.
pub fn current_channel_adapter(ctx: &dyn ContextReader) -> Option<ChannelAdapter> {
    ctx.get_erased(CHANNEL_CONTEXT_KEY_NAME)?
        .downcast_ref::<ChannelAdapter>()
        .cloned()
}

/// Converts any inline `FileData` into raw bytes; `None` for URL-shaped inputs the caller must
/// resolve out-of-band (`fileDataToBytes`).
pub fn file_data_to_bytes(data: &FileData) -> Option<Vec<u8>> {
    match data {
        FileData::Bytes(bytes) => Some(bytes.clone()),
        FileData::Text(text) => decode_string_data(text),
        FileData::Url(url) => {
            if url.scheme() == "data" {
                decode_string_data(url.as_str())
            } else {
                None
            }
        }
        FileData::Tagged(TaggedFileData::Data { data }) => file_data_to_bytes(data),
        FileData::Tagged(TaggedFileData::Text { text }) => Some(text.as_bytes().to_vec()),
        FileData::Tagged(_) => None,
    }
}

fn decode_string_data(value: &str) -> Option<Vec<u8>> {
    if let Some(rest) = value.strip_prefix("data:") {
        let comma = rest.find(',')?;
        let header = &rest[..comma];
        let body = &rest[comma + 1..];
        if header.ends_with(";base64") {
            return base64::engine::general_purpose::STANDARD
                .decode(body.trim())
                .ok()
                .or_else(|| {
                    base64::engine::general_purpose::STANDARD_NO_PAD
                        .decode(body.trim())
                        .ok()
                });
        }
        return Some(percent_decode(body));
    }
    if value.starts_with("http://") || value.starts_with("https://") {
        return None;
    }
    base64::engine::general_purpose::STANDARD
        .decode(value.trim())
        .ok()
        .or_else(|| {
            base64::engine::general_purpose::STANDARD_NO_PAD
                .decode(value.trim())
                .ok()
        })
}

fn percent_decode(value: &str) -> Vec<u8> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (
                bytes.get(index + 1).and_then(|b| (*b as char).to_digit(16)),
                bytes.get(index + 2).and_then(|b| (*b as char).to_digit(16)),
            )
        {
            out.push((high * 16 + low) as u8);
            index += 3;
            continue;
        }
        out.push(bytes[index]);
        index += 1;
    }
    out
}

/// Writes inbound file part bytes into the sandbox and rewrites each staged part to a compact
/// `eve-sandbox:` ref. Unresolved links and unreadable data become explanatory notes.
pub async fn stage_attachments_for_adapter(
    content: UserContent,
    sandbox: &Arc<dyn SandboxSession>,
    adapter: Option<&ChannelAdapter>,
) -> HarnessResult<UserContent> {
    stage_attachments_with_network(content, sandbox, adapter, PublicUrlNetwork::system()).await
}

async fn stage_attachments_with_network(
    content: UserContent,
    sandbox: &Arc<dyn SandboxSession>,
    adapter: Option<&ChannelAdapter>,
    network: PublicUrlNetwork,
) -> HarnessResult<UserContent> {
    let UserContent::Parts(parts) = content else {
        return Ok(content);
    };
    let mut downloads = PublicDownloads::new(
        adapter.and_then(|adapter| adapter.upload_policy.as_ref()),
        network,
    );
    let reconstituted = reconstitute_file_part_urls(parts);
    let mut staged = Vec::with_capacity(reconstituted.len());
    for part in reconstituted {
        match part {
            UserContentPart::File {
                data,
                filename,
                media_type,
                provider_options,
            } => staged.push(
                stage_file_part(
                    data,
                    filename,
                    media_type,
                    provider_options,
                    sandbox,
                    adapter,
                    &mut downloads,
                )
                .await?,
            ),
            other => staged.push(other),
        }
    }
    Ok(UserContent::Parts(staged))
}

/// Context-bound staging. Unstored incoming attachments become safe notes when the bound
/// sandbox is unavailable; existing sandbox and provider references retain their identity.
pub async fn stage_attachments_to_sandbox(message: UserContent) -> HarnessResult<UserContent> {
    let UserContent::Parts(parts) = &message else {
        return Ok(message);
    };
    if !parts.iter().any(|part| {
        matches!(
            part,
            UserContentPart::File { .. } | UserContentPart::Image { .. }
        )
    }) {
        return Ok(message);
    }
    let Some(ctx) = current_context() else {
        return Ok(note_unstored_files(message));
    };
    let (sandbox_access, adapter) = {
        let guard = ctx.lock();
        (
            guard.get(&SANDBOX_KEY).cloned(),
            current_channel_adapter(&*guard),
        )
    };
    let Some(sandbox) = attachment_sandbox(sandbox_access).await else {
        return Ok(note_unstored_files(message));
    };
    stage_attachments_for_adapter(message, &sandbox, adapter.as_ref()).await
}

fn note_unstored_files(content: UserContent) -> UserContent {
    let UserContent::Parts(parts) = content else {
        return content;
    };
    UserContent::Parts(
        reconstitute_file_part_urls(parts)
            .into_iter()
            .map(|part| match &part {
                UserContentPart::File { data, filename, .. }
                    if sandbox_ref_of(data).is_none()
                        && !matches!(data, FileData::Tagged(TaggedFileData::Reference { .. })) =>
                {
                    attachment_note(
                        filename.as_deref(),
                        "could not be stored: no sandbox is available.",
                    )
                }
                _ => part,
            })
            .collect(),
    )
}

fn attachment_note(filename: Option<&str>, outcome: &str) -> UserContentPart {
    UserContentPart::Text {
        text: format!("Attachment {} {outcome}", attachment_name(filename)),
        provider_options: None,
    }
}

/// Acquisition degradation belongs only to attachments. Direct sandbox tools continue to call
/// the original access and observe its error. Never log the potentially sensitive resume error.
async fn attachment_sandbox(
    access: Option<Arc<dyn SandboxAccess>>,
) -> Option<Arc<dyn SandboxSession>> {
    match access?.get().await {
        Ok(sandbox) => sandbox,
        Err(_) => {
            tracing::warn!("session sandbox unavailable; degrading attachments to text");
            None
        }
    }
}

/// Stages only inline model-facing tool files after execution. Raw action results are separate;
/// an unavailable sandbox becomes an ordinary stored tool note rather than an execution retry.
pub(crate) async fn stage_tool_result_media(
    mut messages: Vec<ModelMessage>,
) -> HarnessResult<Vec<ModelMessage>> {
    if !messages
        .iter()
        .any(|message| tool_message_matches(message, output_has_inline_file))
    {
        return Ok(messages);
    }
    let access = current_context().and_then(|ctx| ctx.lock().get(&SANDBOX_KEY).cloned());
    let sandbox = attachment_sandbox(access).await;
    for message in &mut messages {
        transform_tool_message(message, sandbox.as_ref(), FileOperation::Stage).await?;
    }
    Ok(messages)
}

/// Hydrates historical refs for one model call. Unresolved data and unavailable sandbox files
/// become notes so an old attachment cannot repeatedly fail otherwise valid model requests.
pub async fn hydrate_sandbox_attachments(
    mut messages: Vec<ModelMessage>,
) -> HarnessResult<Vec<ModelMessage>> {
    for message in &mut messages {
        if let ModelMessage::User {
            content: UserMessageContent::Parts(parts),
            ..
        } = message
        {
            *parts = std::mem::take(parts)
                .into_iter()
                .map(|part| {
                    let (data, filename) = match &part {
                        UserContentPart::File { data, filename, .. } => (data, filename.as_deref()),
                        UserContentPart::Image { image, .. } => (image, None),
                        _ => return part,
                    };
                    let data = normalize_file_data(data.clone());
                    if sandbox_ref_of(&data).is_none()
                        && !matches!(data, FileData::Tagged(TaggedFileData::Reference { .. }))
                        && file_data_to_bytes(&data).is_none()
                    {
                        return attachment_note(filename, "could not be retrieved.");
                    }
                    part
                })
                .collect();
        }
    }
    if !messages.iter().any(message_contains_sandbox_ref) {
        return Ok(messages);
    }
    let access = current_context().and_then(|ctx| ctx.lock().get(&SANDBOX_KEY).cloned());
    let sandbox = attachment_sandbox(access).await;
    for message in &mut messages {
        if let ModelMessage::User {
            content: UserMessageContent::Parts(parts),
            ..
        } = message
        {
            let mut hydrated = Vec::with_capacity(parts.len());
            for part in std::mem::take(parts) {
                hydrated.push(hydrate_part(part, sandbox.as_ref()).await?);
            }
            *parts = hydrated;
        } else {
            transform_tool_message(message, sandbox.as_ref(), FileOperation::Hydrate).await?;
        }
    }
    Ok(messages)
}

#[derive(Clone, Copy)]
enum FileOperation {
    Stage,
    Hydrate,
}

async fn transform_tool_message(
    message: &mut ModelMessage,
    sandbox: Option<&Arc<dyn SandboxSession>>,
    operation: FileOperation,
) -> HarnessResult<()> {
    match message {
        ModelMessage::Tool { content, .. } => {
            for part in content {
                if let ToolContentPart::ToolResult { output, .. } = part {
                    transform_tool_output(output, sandbox, operation).await?;
                }
            }
        }
        ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(parts),
            ..
        } => {
            for part in parts {
                if let AssistantContentPart::ToolResult { output, .. } = part {
                    transform_tool_output(output, sandbox, operation).await?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

async fn transform_tool_output(
    output: &mut ToolResultOutput,
    sandbox: Option<&Arc<dyn SandboxSession>>,
    operation: FileOperation,
) -> HarnessResult<()> {
    let ToolResultOutput::Content { value } = output else {
        return Ok(());
    };
    let mut transformed = Vec::with_capacity(value.len());
    for part in std::mem::take(value) {
        let (data, filename, media_type, provider_options) = match part {
            ToolResultContentPart::File {
                data,
                filename,
                media_type,
                provider_options,
            } => (data, filename, media_type, provider_options),
            // Authored ToolModelOutput inline files normalize to this base64 variant.
            ToolResultContentPart::FileData {
                data,
                filename,
                media_type,
                provider_options,
            } if matches!(operation, FileOperation::Stage)
                && decode_string_data(&data).is_some() =>
            {
                (FileData::Text(data), filename, media_type, provider_options)
            }
            other => {
                transformed.push(other);
                continue;
            }
        };
        let file = UserContentPart::File {
            data,
            filename,
            media_type,
            provider_options,
        };
        let part = match operation {
            FileOperation::Hydrate => hydrate_part(file, sandbox).await?,
            FileOperation::Stage => stage_returned_file(file, sandbox).await?,
        };
        transformed.push(match part {
            UserContentPart::File {
                data,
                filename,
                media_type,
                provider_options,
            } => ToolResultContentPart::File {
                data,
                filename,
                media_type,
                provider_options,
            },
            UserContentPart::Text {
                text,
                provider_options,
            } => ToolResultContentPart::Text {
                text,
                provider_options,
            },
            UserContentPart::Image { .. } => {
                return Err(HarnessError::message(
                    "Tool file staging produced an invalid image part.",
                ));
            }
        });
    }
    *value = transformed;
    Ok(())
}

async fn stage_returned_file(
    part: UserContentPart,
    sandbox: Option<&Arc<dyn SandboxSession>>,
) -> HarnessResult<UserContentPart> {
    let UserContentPart::File {
        data,
        filename,
        media_type,
        provider_options,
    } = part
    else {
        return Ok(part);
    };
    if !is_inline_file(&data) {
        return Ok(UserContentPart::File {
            data,
            filename,
            media_type,
            provider_options,
        });
    }
    let Some(sandbox) = sandbox else {
        return Ok(UserContentPart::Text {
            text: format!(
                "Returned file {} ({media_type}) could not be stored.",
                attachment_name(filename.as_deref())
            ),
            provider_options: None,
        });
    };
    let mut downloads = PublicDownloads::new(None, PublicUrlNetwork::system());
    stage_file_part(
        data,
        filename,
        media_type,
        provider_options,
        sandbox,
        None,
        &mut downloads,
    )
    .await
}

fn attachment_name(filename: Option<&str>) -> &str {
    filename
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or("file")
}

fn is_inline_file(data: &FileData) -> bool {
    sandbox_ref_of(data).is_none() && file_data_to_bytes(data).is_some()
}

fn output_has_inline_file(output: &ToolResultOutput) -> bool {
    matches!(output, ToolResultOutput::Content { value } if value.iter().any(|part| match part {
        ToolResultContentPart::File { data, .. } => is_inline_file(data),
        ToolResultContentPart::FileData { data, .. } => decode_string_data(data).is_some(),
        _ => false,
    }))
}

fn output_has_sandbox_ref(output: &ToolResultOutput) -> bool {
    matches!(output, ToolResultOutput::Content { value } if value.iter().any(|part|
        matches!(part, ToolResultContentPart::File { data, .. } if sandbox_ref_of(data).is_some())))
}

fn tool_message_matches(message: &ModelMessage, predicate: fn(&ToolResultOutput) -> bool) -> bool {
    match message {
        ModelMessage::Tool { content, .. } => content.iter().any(|part|
            matches!(part, ToolContentPart::ToolResult { output, .. } if predicate(output))),
        ModelMessage::Assistant { content: AssistantMessageContent::Parts(parts), .. } => parts.iter().any(|part|
            matches!(part, AssistantContentPart::ToolResult { output, .. } if predicate(output))),
        _ => false,
    }
}

fn sandbox_ref_of(data: &FileData) -> Option<url::Url> {
    let url = match data {
        FileData::Url(url) => url.clone(),
        FileData::Text(text) if is_serialized_url_file_part(text) => {
            deserialize_url_file_part(text).ok()?
        }
        FileData::Text(text) => url::Url::parse(text).ok()?,
        FileData::Tagged(TaggedFileData::Data { data }) => return sandbox_ref_of(data),
        FileData::Tagged(TaggedFileData::Url { url }) => url::Url::parse(url).ok()?,
        _ => return None,
    };
    is_sandbox_ref_url(&url).then_some(url)
}

fn message_contains_sandbox_ref(message: &ModelMessage) -> bool {
    match message {
        ModelMessage::User { content: UserMessageContent::Parts(parts), .. } => parts.iter().any(
            |part| matches!(part, UserContentPart::File { data, .. } if sandbox_ref_of(data).is_some()),
        ),
        _ => tool_message_matches(message, output_has_sandbox_ref),
    }
}

async fn hydrate_part(
    part: UserContentPart,
    sandbox: Option<&Arc<dyn SandboxSession>>,
) -> HarnessResult<UserContentPart> {
    let UserContentPart::File {
        data,
        filename,
        media_type,
        provider_options,
    } = &part
    else {
        return Ok(part);
    };
    let Some(url) = sandbox_ref_of(data) else {
        return Ok(part);
    };
    let reference = match decode_sandbox_ref(&url) {
        Ok(reference) => reference,
        Err(_) => return Ok(attachment_note(filename.as_deref(), "could not be read.")),
    };
    if !should_inline_sandbox_ref_as_bytes(&reference) {
        return Ok(render_sandbox_ref_as_text_part(&reference));
    }
    let bytes = match sandbox {
        Some(sandbox) => sandbox
            .read_binary_file(&reference.path)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    let Some(bytes) = bytes else {
        tracing::warn!(
            media_type = %reference.media_type,
            path = %reference.path,
            size = reference.size,
            "sandbox-ref attachment bytes missing on hydration — degrading to text reference"
        );
        return Ok(missing_sandbox_ref_part(&reference));
    };
    let recorded_hash = std::path::Path::new(&reference.path)
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str());
    // Sandbox tools may overwrite a staged path. Only the original content-addressed
    // bytes may be presented to the model as this attachment, including after approval.
    if bytes.len() as u64 != reference.size || recorded_hash != Some(sha256_prefix(&bytes).as_str())
    {
        tracing::warn!(
            media_type = %reference.media_type,
            path = %reference.path,
            size = reference.size,
            "sandbox-ref attachment bytes changed since staging — degrading to text reference"
        );
        return Ok(missing_sandbox_ref_part(&reference));
    }
    let metadata = read_media_metadata(&bytes, verify_media_type(&bytes, &reference.media_type));
    if !metadata.can_inline() {
        return Ok(render_sandbox_ref_as_text_part(&reference));
    }
    let _ = media_type;
    Ok(UserContentPart::File {
        data: FileData::Bytes(bytes.to_vec()),
        filename: filename.clone(),
        media_type: metadata.media_type,
        provider_options: provider_options.clone(),
    })
}

fn missing_sandbox_ref_part(reference: &SandboxRef) -> UserContentPart {
    UserContentPart::Text {
        text: format!(
            "FileNotFound: Current snapshot may be newer and does not contain {}.",
            reference.path
        ),
        provider_options: None,
    }
}

fn should_inline_sandbox_ref_as_bytes(reference: &SandboxRef) -> bool {
    MediaMetadata {
        media_type: reference.media_type.clone(),
        size: reference.size,
        width: None,
        height: None,
        pages: None,
    }
    .can_inline()
}

/// Renders a sandbox-resident attachment as the text the model uses to reach it through
/// filesystem tools; matches the compaction summarizer's file stub.
fn render_sandbox_ref_as_text_part(reference: &SandboxRef) -> UserContentPart {
    UserContentPart::Text {
        text: format!(
            "Attached file {} ({})",
            reference.path, reference.media_type
        ),
        provider_options: None,
    }
}

async fn stage_file_part(
    data: FileData,
    filename: Option<String>,
    media_type: String,
    provider_options: Option<adam_protocol::JsonObject>,
    sandbox: &Arc<dyn SandboxSession>,
    adapter: Option<&ChannelAdapter>,
    downloads: &mut PublicDownloads,
) -> HarnessResult<UserContentPart> {
    if let Some(reference) = sandbox_ref_of(&data) {
        if decode_sandbox_ref(&reference).is_err() {
            return Ok(attachment_note(filename.as_deref(), "could not be read."));
        }
        return Ok(UserContentPart::File {
            data,
            filename,
            media_type,
            provider_options,
        });
    }
    if let FileData::Url(url) = &data
        && url.scheme() != "data"
    {
        let resolved = match try_fetch_file(url.as_str(), adapter).await {
            Ok(Some(resolved)) => Ok(resolved),
            Ok(None) => {
                downloads
                    .fetch(url, adapter.map(get_adapter_kind).unwrap_or("none"))
                    .await
            }
            Err(error) => Err(error),
        };
        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(error) => {
                let name = filename
                    .as_deref()
                    .map(str::trim)
                    .filter(|f| !f.is_empty())
                    .unwrap_or("file")
                    .to_string();
                tracing::warn!(
                    adapter_kind = error.adapter_kind.as_deref().unwrap_or(""),
                    filename = %name,
                    kind = ?error.kind,
                    "attachment resolver failed — degrading to text part"
                );
                return Ok(UserContentPart::Text {
                    text: format!("Attachment {name} could not be retrieved: {error}"),
                    provider_options: None,
                });
            }
        };
        return stage_resolved_bytes(
            resolved,
            filename,
            media_type,
            provider_options,
            sandbox,
            adapter.and_then(|adapter| adapter.upload_policy.as_ref()),
        )
        .await;
    }
    if matches!(data, FileData::Tagged(TaggedFileData::Reference { .. })) {
        return Ok(UserContentPart::File {
            data,
            filename,
            media_type,
            provider_options,
        });
    }
    let Some(bytes) = file_data_to_bytes(&data) else {
        return Ok(attachment_note(filename.as_deref(), "could not be read."));
    };
    stage_resolved_bytes(
        FetchFileResult {
            bytes: Bytes::from(bytes),
            media_type: None,
            filename: None,
        },
        filename,
        media_type,
        provider_options,
        sandbox,
        adapter.and_then(|adapter| adapter.upload_policy.as_ref()),
    )
    .await
}

async fn stage_resolved_bytes(
    resolved: FetchFileResult,
    filename: Option<String>,
    media_type: String,
    provider_options: Option<adam_protocol::JsonObject>,
    sandbox: &Arc<dyn SandboxSession>,
    policy: Option<&UploadPolicy>,
) -> HarnessResult<UserContentPart> {
    let media_type = resolved.media_type.clone().unwrap_or_else(|| {
        if media_type.is_empty() {
            DEFAULT_MEDIA_TYPE.to_string()
        } else {
            media_type
        }
    });
    let media_type = verify_media_type(&resolved.bytes, &media_type).to_string();
    if let Some(policy) = policy {
        let outcome = if is_uploads_disabled(policy) {
            Some("this channel does not accept file uploads.".to_string())
        } else {
            evaluate_file_bytes(&resolved.bytes, &media_type, None, policy)
                .map(|violation| format_upload_policy_violation(&violation))
        };
        if let Some(outcome) = outcome {
            let name = filename
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .unwrap_or("file");
            return Ok(UserContentPart::Text {
                text: format!("Attachment {name} was not accepted: {outcome}"),
                provider_options: None,
            });
        }
    }
    let sha = sha256_prefix(&resolved.bytes);
    let name = safe_filename(resolved.filename.as_deref().or(filename.as_deref()), &sha);
    let authored = format!("{ATTACHMENTS_ROOT}/{sha}/{name}");
    let size = resolved.bytes.len() as u64;
    if sandbox
        .write_binary_file(&authored, resolved.bytes)
        .await
        .is_err()
    {
        tracing::warn!("attachment sandbox write failed; degrading to a stored note");
        return Ok(attachment_note(filename.as_deref(), "could not be stored."));
    }
    let resolved_path = sandbox.resolve_path(&authored);
    let reference = encode_sandbox_ref(&SandboxRef {
        media_type: media_type.clone(),
        path: resolved_path.clone(),
        size,
    })
    .map_err(|error| HarnessError::message(error.0))?;
    Ok(UserContentPart::File {
        data: FileData::Url(reference),
        filename: Some(resolved_path),
        media_type,
        provider_options,
    })
}

async fn try_fetch_file(
    url: &str,
    adapter: Option<&ChannelAdapter>,
) -> Result<Option<FetchFileResult>, EveAttachmentError> {
    let Some(adapter) = adapter else {
        return Ok(None);
    };
    let Some(fetch) = adapter.fetch_file() else {
        return Ok(None);
    };
    let adapter_kind = get_adapter_kind(adapter).to_string();
    let context = FetchFileContext {
        state: adapter.state.clone().unwrap_or_default(),
    };
    // A channel-authored `EveAttachmentError` carries a model-safe message; any other failure may
    // quote URLs or credentials, so it degrades to a channel-neutral note.
    fetch(url.to_string(), Some(context))
        .await
        .map_err(|cause| match cause.downcast::<EveAttachmentError>() {
            Ok(safe) => EveAttachmentError {
                adapter_kind: Some(adapter_kind),
                ..*safe
            },
            Err(cause) => EveAttachmentError {
                cause: Some(cause),
                ..EveAttachmentError::resolver_threw(
                    Some(&adapter_kind),
                    format!("Attachment retrieval failed in the \"{adapter_kind}\" channel."),
                )
            },
        })
}

/// Reconstitutes `URL` values from `eve-url:` serialized strings in file part data.
fn normalize_file_data(data: FileData) -> FileData {
    match data {
        FileData::Tagged(TaggedFileData::Data { data }) => normalize_file_data(*data),
        FileData::Tagged(TaggedFileData::Url { url }) => normalize_file_data(FileData::Text(url)),
        FileData::Text(text) if is_serialized_url_file_part(&text) => {
            deserialize_url_file_part(&text)
                .map(FileData::Url)
                .unwrap_or(FileData::Text(text))
        }
        FileData::Text(text) => url::Url::parse(&text)
            .map(FileData::Url)
            .unwrap_or(FileData::Text(text)),
        other => other,
    }
}

fn reconstitute_file_part_urls(parts: Vec<UserContentPart>) -> Vec<UserContentPart> {
    parts
        .into_iter()
        .map(|part| match part {
            UserContentPart::File {
                data,
                filename,
                media_type,
                provider_options,
            } => UserContentPart::File {
                data: normalize_file_data(data),
                filename,
                media_type,
                provider_options,
            },
            UserContentPart::Image {
                image,
                media_type,
                provider_options,
            } => UserContentPart::File {
                data: normalize_file_data(image),
                filename: None,
                media_type: media_type.unwrap_or_else(|| DEFAULT_MEDIA_TYPE.into()),
                provider_options,
            },
            other => other,
        })
        .collect()
}

fn sha256_prefix(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))[..SHA_PREFIX_LENGTH].to_string()
}

fn safe_filename(provided: Option<&str>, sha: &str) -> String {
    let Some(provided) = provided else {
        return format!("file-{sha}");
    };
    let base = provided.rsplit(['/', '\\']).next().unwrap_or(provided);
    let sanitized: String = {
        let mut out = String::new();
        let mut in_run = false;
        for ch in base.chars() {
            if ch.is_alphanumeric() || ch == '_' || ch == '.' || ch == '-' {
                out.push(ch);
                in_run = false;
            } else if !in_run {
                out.push('_');
                in_run = true;
            }
        }
        out
    };
    if sanitized.is_empty() {
        format!("file-{sha}")
    } else {
        sanitized
    }
}

/// Serializes a JSON file value for callers that only hold JSON (`known byte length` helpers
/// live in `adam-channel`).
pub fn json_file_data(value: &JsonValue) -> Option<FileData> {
    serde_json::from_value(value.clone()).ok()
}

#[cfg(test)]
#[path = "attachment_ingestion_tests.rs"]
mod ingestion_tests;

#[cfg(test)]
pub(crate) mod tests {
    //! eve's "accepts ArrayBuffer and Uint8Array payloads transparently"
    //! (`harness/attachment-staging.test.ts`) has no Rust counterpart: `FileData::Bytes` is
    //! adam's single inline-byte representation, so there is no ArrayBuffer/Uint8Array/Buffer
    //! distinction to stage separately from `stages_a_file_part_rewrites_data_to_a_sandbox_ref_and_preserves_media_type`.

    use super::*;
    use adam_definitions::sandbox::{
        SandboxCommandResult, SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions,
        SandboxRemovePathOptions, SandboxRunOptions, SandboxSpawnOptions,
    };
    use adam_definitions::{BoxError, BoxFuture, BoxStream};
    use parking_lot::Mutex;
    use regex::Regex;

    #[derive(Clone, Debug, PartialEq)]
    pub(crate) struct SandboxWrite {
        pub(crate) path: String,
        pub(crate) content: Vec<u8>,
    }

    #[derive(Default)]
    pub(crate) struct MockSandbox {
        writes: Mutex<Vec<SandboxWrite>>,
    }

    impl MockSandbox {
        pub(crate) fn writes(&self) -> Vec<SandboxWrite> {
            self.writes.lock().clone()
        }
        fn find_write(&self, suffix: &str) -> Option<SandboxWrite> {
            self.writes()
                .into_iter()
                .find(|write| write.path.ends_with(suffix))
        }
    }

    impl SandboxSession for MockSandbox {
        fn id(&self) -> &str {
            "mock-sandbox"
        }
        fn resolve_path(&self, path: &str) -> String {
            if path.starts_with('/') {
                path.to_string()
            } else {
                format!("/workspace/{path}")
            }
        }
        fn run(
            &self,
            _options: SandboxRunOptions,
        ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
            unimplemented!("staging never runs commands")
        }
        fn spawn(
            &self,
            _options: SandboxSpawnOptions,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
            unimplemented!("staging never spawns processes")
        }
        fn read_file(
            &self,
            _path: &str,
        ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>>
        {
            Box::pin(async { Ok(None) })
        }
        fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
            let found = self
                .writes()
                .into_iter()
                .rev()
                .find(|write| write.path == path)
                .map(|write| Bytes::from(write.content));
            Box::pin(async move { Ok(found) })
        }
        fn read_text_file(
            &self,
            _options: SandboxReadTextFileOptions,
        ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            Box::pin(async { Ok(None) })
        }
        fn write_file(
            &self,
            _path: &str,
            _data: BoxStream<'static, Result<Bytes, BoxError>>,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            unimplemented!("staging writes binary files")
        }
        fn write_binary_file(
            &self,
            path: &str,
            data: Bytes,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.writes.lock().push(SandboxWrite {
                path: path.to_string(),
                content: data.to_vec(),
            });
            Box::pin(async { Ok(()) })
        }
        fn write_text_file(&self, path: &str, text: String) -> BoxFuture<'_, Result<(), BoxError>> {
            self.writes.lock().push(SandboxWrite {
                path: path.to_string(),
                content: text.into_bytes(),
            });
            Box::pin(async { Ok(()) })
        }
        fn remove_path(
            &self,
            _options: SandboxRemovePathOptions,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
        fn set_network_policy(
            &self,
            _policy: SandboxNetworkPolicy,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Ok(()) })
        }
    }

    pub(crate) fn mock_sandbox() -> (Arc<dyn SandboxSession>, Arc<MockSandbox>) {
        let sandbox = Arc::new(MockSandbox::default());
        (sandbox.clone() as Arc<dyn SandboxSession>, sandbox)
    }

    fn file_part(data: FileData, filename: Option<&str>, media_type: &str) -> UserContentPart {
        UserContentPart::File {
            data,
            filename: filename.map(str::to_string),
            media_type: media_type.to_string(),
            provider_options: None,
        }
    }

    async fn stage(parts: Vec<UserContentPart>) -> (Vec<UserContentPart>, Arc<MockSandbox>) {
        let (session, mock) = mock_sandbox();
        let (network, _) = super::ingestion_tests::network(b"downloaded file", "text/plain");
        let staged =
            stage_attachments_with_network(UserContent::Parts(parts), &session, None, network)
                .await
                .expect("staged");
        let UserContent::Parts(parts) = staged else {
            panic!("expected content parts");
        };
        (parts, mock)
    }

    fn as_file(part: &UserContentPart) -> (&FileData, Option<&str>, &str) {
        let UserContentPart::File {
            data,
            filename,
            media_type,
            ..
        } = part
        else {
            panic!("expected a file part");
        };
        (data, filename.as_deref(), media_type.as_str())
    }

    fn as_url(data: &FileData) -> &url::Url {
        match data {
            FileData::Url(url) => url,
            other => panic!("expected a URL, got {other:?}"),
        }
    }

    fn attachments_path_pattern() -> Regex {
        Regex::new(r"^/workspace/attachments/[0-9a-f]{16}/").expect("valid pattern")
    }

    #[tokio::test]
    async fn passes_plain_string_messages_through_unchanged_and_never_touches_the_sandbox() {
        let (session, mock) = mock_sandbox();
        let result = stage_attachments_for_adapter(
            UserContent::Text("summarize this".into()),
            &session,
            None,
        )
        .await
        .expect("staged");

        assert_eq!(result, UserContent::Text("summarize this".into()));
        assert!(mock.writes().is_empty());
    }

    #[tokio::test]
    async fn stages_a_file_part_rewrites_data_to_a_sandbox_ref_and_preserves_media_type() {
        let data = b"id,name\n1,alpha\n".to_vec();
        let (staged, mock) = stage(vec![
            UserContentPart::Text {
                text: "summarize this csv".into(),
                provider_options: None,
            },
            file_part(
                FileData::Bytes(data.clone()),
                Some("quarterly.csv"),
                "text/csv",
            ),
        ])
        .await;

        assert_eq!(staged.len(), 2);
        assert_eq!(
            staged[0],
            UserContentPart::Text {
                text: "summarize this csv".into(),
                provider_options: None,
            }
        );
        let (file_data, filename, media_type) = as_file(&staged[1]);
        // The media type is preserved in parallel with the ref.
        assert_eq!(media_type, "text/csv");
        // `data` is an eve-sandbox: ref URL, never raw bytes.
        assert!(is_sandbox_ref_url(as_url(file_data)));
        let reference = decode_sandbox_ref(as_url(file_data)).expect("decoded");
        assert_eq!(reference.media_type, "text/csv");
        assert_eq!(reference.size, data.len() as u64);
        assert!(
            Regex::new(r"^/workspace/attachments/[0-9a-f]{16}/quarterly\.csv$")
                .expect("valid pattern")
                .is_match(&reference.path),
            "{}",
            reference.path
        );
        assert_eq!(filename, Some(reference.path.as_str()));

        let writes = mock.writes();
        assert_eq!(writes.len(), 1);
        assert!(
            Regex::new(&format!(
                r"^{ATTACHMENTS_ROOT}/[0-9a-f]{{16}}/quarterly\.csv$"
            ))
            .expect("valid pattern")
            .is_match(&writes[0].path),
            "{}",
            writes[0].path
        );
        assert_eq!(writes[0].content, data);
    }

    #[tokio::test]
    async fn sanitizes_caller_supplied_filenames_stripping_path_traversal_to_the_basename() {
        let (staged, mock) = stage(vec![file_part(
            FileData::Bytes(b"root:x:0:0".to_vec()),
            Some("../../etc/passwd"),
            "text/plain",
        )])
        .await;

        let (_, filename, _) = as_file(&staged[0]);
        let filename = filename.expect("a filename");
        assert!(filename.ends_with("/passwd"), "{filename}");
        assert!(!filename.contains(".."), "{filename}");
        let write = &mock.writes()[0];
        assert!(
            Regex::new(r"/attachments/[0-9a-f]{16}/passwd$")
                .expect("valid pattern")
                .is_match(&write.path),
            "{}",
            write.path
        );
        assert!(!write.path.contains(".."));
    }

    #[tokio::test]
    async fn replaces_unsafe_characters_in_the_filename_with_underscores() {
        let (staged, _) = stage(vec![file_part(
            FileData::Bytes(b"hi".to_vec()),
            Some("weird name!.txt"),
            "text/plain",
        )])
        .await;

        let (_, filename, _) = as_file(&staged[0]);
        assert!(
            filename.expect("a filename").ends_with("/weird_name_.txt"),
            "{filename:?}"
        );
    }

    #[tokio::test]
    async fn falls_back_to_file_sha_when_no_filename_is_supplied() {
        let (staged, _) = stage(vec![file_part(
            FileData::Bytes(b"raw".to_vec()),
            None,
            "application/octet-stream",
        )])
        .await;

        let (_, filename, _) = as_file(&staged[0]);
        assert!(
            Regex::new(r"/attachments/[0-9a-f]{16}/file-[0-9a-f]{16}$")
                .expect("valid pattern")
                .is_match(filename.expect("a filename")),
            "{filename:?}"
        );
    }

    #[tokio::test]
    async fn decodes_data_url_file_payloads_before_writing_and_rewrites_data_to_a_sandbox_ref() {
        let payload = "id,name\n1,alpha";
        let data_url = format!(
            "data:text/csv;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(payload)
        );
        let (staged, mock) = stage(vec![file_part(
            FileData::Url(url::Url::parse(&data_url).expect("valid data URL")),
            Some("report.csv"),
            "text/csv",
        )])
        .await;

        let (file_data, filename, _) = as_file(&staged[0]);
        assert!(filename.expect("a filename").ends_with("/report.csv"));
        // Post-staging `data` is the sandbox ref — not the bytes — so history never carries the
        // raw payload across step boundaries.
        assert!(is_sandbox_ref_url(as_url(file_data)));
        let reference = decode_sandbox_ref(as_url(file_data)).expect("decoded");
        assert_eq!(reference.size, payload.len() as u64);
        assert_eq!(reference.media_type, "text/csv");

        let write = mock.find_write("report.csv").expect("a write");
        assert_eq!(String::from_utf8(write.content).expect("utf8"), payload);
    }

    #[tokio::test]
    async fn decodes_bare_base64_strings_and_rewrites_data_to_a_sandbox_ref() {
        let payload = "hello-from-base64";
        let base64 = base64::engine::general_purpose::STANDARD.encode(payload);
        let (staged, mock) = stage(vec![file_part(
            FileData::Text(base64),
            Some("plain.txt"),
            "text/plain",
        )])
        .await;

        let (file_data, _, _) = as_file(&staged[0]);
        assert!(is_sandbox_ref_url(as_url(file_data)));
        assert_eq!(
            String::from_utf8(mock.writes()[0].content.clone()).expect("utf8"),
            payload
        );
    }

    #[tokio::test]
    async fn stages_public_urls_before_the_provider_receives_history() {
        let remote = url::Url::parse("https://example.com/chart.png").expect("valid URL");
        let (staged, mock) = stage(vec![file_part(
            FileData::Url(remote.clone()),
            Some("chart.png"),
            "image/png",
        )])
        .await;

        let (file_data, filename, _) = as_file(&staged[0]);
        assert!(filename.unwrap().ends_with("chart.png"));
        assert!(is_sandbox_ref_url(as_url(file_data)));
        assert_eq!(mock.writes()[0].content, b"downloaded file");
    }

    #[tokio::test]
    async fn passes_already_staged_sandbox_ref_parts_through_unchanged() {
        let existing = url::Url::parse(
            "eve-sandbox:?path=%2Fworkspace%2Fattachments%2Fdeadbeef01234567%2Ffoo.png&size=42&type=image%2Fpng",
        )
        .expect("valid ref");
        let (staged, mock) = stage(vec![file_part(
            FileData::Url(existing.clone()),
            Some("/workspace/attachments/deadbeef01234567/foo.png"),
            "image/png",
        )])
        .await;

        let (file_data, _, _) = as_file(&staged[0]);
        // Same URL, no re-write, no re-fetch.
        assert_eq!(as_url(file_data), &existing);
        assert!(mock.writes().is_empty());
    }

    #[tokio::test]
    async fn dedupes_identical_payloads_under_the_same_sha_directory() {
        let bytes = b"shared".to_vec();
        let (staged, _) = stage(vec![
            file_part(FileData::Bytes(bytes.clone()), Some("a.txt"), "text/plain"),
            file_part(FileData::Bytes(bytes), Some("b.txt"), "text/plain"),
        ])
        .await;

        let sha_of = |part: &UserContentPart| {
            let (_, filename, _) = as_file(part);
            Regex::new(r"attachments/([0-9a-f]{16})/")
                .expect("valid pattern")
                .captures(filename.expect("a filename"))
                .map(|captures| captures[1].to_string())
        };

        let first = sha_of(&staged[0]);
        assert!(first.is_some());
        assert_eq!(first, sha_of(&staged[1]));
    }

    #[tokio::test]
    async fn preserves_text_and_stages_image_inputs_without_trusting_declared_media() {
        let image = UserContentPart::Image {
            image: FileData::Bytes(vec![1, 2, 3]),
            media_type: Some("image/png".into()),
            provider_options: None,
        };
        let (staged, mock) = stage(vec![
            UserContentPart::Text {
                text: "hi".into(),
                provider_options: None,
            },
            image.clone(),
        ])
        .await;

        assert_eq!(
            staged[0],
            UserContentPart::Text {
                text: "hi".into(),
                provider_options: None,
            }
        );
        let (data, _, media_type) = as_file(&staged[1]);
        let reference = decode_sandbox_ref(as_url(data)).unwrap();
        assert_eq!(reference.size, 3);
        assert_eq!(media_type, "application/octet-stream");
        assert_eq!(mock.writes().len(), 1);
    }

    #[tokio::test]
    async fn falls_back_to_octet_stream_in_the_ref_when_no_media_type_is_supplied() {
        // The ref's `type` param still has to be populated because decode_sandbox_ref rejects
        // empty strings.
        let (staged, _) = stage(vec![file_part(
            FileData::Bytes(b"bytes".to_vec()),
            Some("x.bin"),
            "",
        )])
        .await;

        let (file_data, _, media_type) = as_file(&staged[0]);
        assert!(is_sandbox_ref_url(as_url(file_data)));
        let reference = decode_sandbox_ref(as_url(file_data)).expect("decoded");
        assert_eq!(reference.media_type, "application/octet-stream");
        assert_eq!(media_type, "application/octet-stream");
    }

    #[tokio::test]
    async fn resolves_authored_paths_through_the_sandbox() {
        // Backend-specific workspace roots are honored by routing through `resolve_path`.
        let (staged, _) = stage(vec![file_part(
            FileData::Bytes(b"resolve".to_vec()),
            Some("resolve.txt"),
            "text/plain",
        )])
        .await;

        let (_, filename, _) = as_file(&staged[0]);
        assert!(
            attachments_path_pattern().is_match(filename.expect("a filename")),
            "{filename:?}"
        );
    }
}

#[cfg(test)]
#[path = "attachment_data_tests.rs"]
mod attachment_data_tests;
