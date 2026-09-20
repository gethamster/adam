//! Attachment staging into the sandbox and hydration for one model call
//! (`harness/attachment-staging.ts`, `internal/attachments/data.ts`).

use std::sync::Arc;

use adam_channel::adapter::{ChannelAdapter, FetchFileContext, FetchFileResult, get_adapter_kind};
use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
use adam_context::keys::SANDBOX_KEY;
use adam_context::{ContextReader, ContextReaderExt, SharedContext, current_context};
use adam_definitions::sandbox::SandboxSession;
use adam_protocol::attachments::{
    SandboxRef, decode_sandbox_ref, deserialize_url_file_part, encode_sandbox_ref,
    is_sandbox_ref_url, is_serialized_url_file_part,
};
use adam_protocol::{
    FileData, JsonValue, ModelMessage, TaggedFileData, UserContent, UserContentPart,
    UserMessageContent,
};
use base64::Engine;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::error::{HarnessError, HarnessResult};

/// Sandbox directory where inbound file attachments are staged before the model call.
pub const ATTACHMENTS_ROOT: &str = "/workspace/attachments";
const SHA_PREFIX_LENGTH: usize = 16;
const DEFAULT_MEDIA_TYPE: &str = "application/octet-stream";
const HYDRATE_IMAGE_INLINE_MAX_BYTES: u64 = 3 * 1024 * 1024;
const HYDRATE_PDF_INLINE_MAX_BYTES: u64 = 20 * 1024 * 1024;
const PDF_MEDIA_TYPE: &str = "application/pdf";
const IMAGE_MEDIA_TYPE_PREFIX: &str = "image/";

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
        return Some(percent_decode(body).into_bytes());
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

fn percent_decode(value: &str) -> String {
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
    String::from_utf8_lossy(&out).into_owned()
}

/// Writes inbound file part bytes into the sandbox and rewrites each staged part to a compact
/// `eve-sandbox:` ref. Remote HTTP URLs and existing refs pass through.
pub async fn stage_attachments_for_adapter(
    content: UserContent,
    sandbox: &Arc<dyn SandboxSession>,
    adapter: Option<&ChannelAdapter>,
) -> HarnessResult<UserContent> {
    let UserContent::Parts(parts) = content else {
        return Ok(content);
    };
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
                )
                .await?,
            ),
            other => staged.push(other),
        }
    }
    Ok(UserContent::Parts(staged))
}

/// Context-bound variant: returns the input unchanged when there is no active sandbox or no file
/// parts.
pub async fn stage_attachments_to_sandbox(message: UserContent) -> HarnessResult<UserContent> {
    let UserContent::Parts(parts) = &message else {
        return Ok(message);
    };
    if !parts
        .iter()
        .any(|part| matches!(part, UserContentPart::File { .. }))
    {
        return Ok(message);
    }
    let Some(ctx) = current_context() else {
        return Ok(message);
    };
    let (sandbox_access, adapter) = {
        let guard = ctx.lock();
        (
            guard.get(&SANDBOX_KEY).cloned(),
            current_channel_adapter(&*guard),
        )
    };
    let Some(sandbox_access) = sandbox_access else {
        return Ok(message);
    };
    let Some(sandbox) = sandbox_access.get().await.map_err(HarnessError::from_box)? else {
        return Ok(message);
    };
    stage_attachments_for_adapter(message, &sandbox, adapter.as_ref()).await
}

/// Hydrates `eve-sandbox:` file refs for a single model call. Small images and PDFs inline as
/// bytes; larger or unsupported files become text references to their sandbox path.
pub async fn hydrate_sandbox_attachments(
    messages: Vec<ModelMessage>,
) -> HarnessResult<Vec<ModelMessage>> {
    if !messages.iter().any(message_contains_sandbox_ref) {
        return Ok(messages);
    }
    let ctx: SharedContext = current_context().ok_or_else(|| {
        HarnessError::message(
            "Cannot hydrate sandbox-ref FilePart: no SandboxKey is bound on the active eve context. Hydration must run inside a step scope with the framework sandbox provider installed.",
        )
    })?;
    let sandbox_access = ctx.lock().get(&SANDBOX_KEY).cloned().ok_or_else(|| {
        HarnessError::message(
            "Cannot hydrate sandbox-ref FilePart: no SandboxKey is bound on the active eve context. Hydration must run inside a step scope with the framework sandbox provider installed.",
        )
    })?;
    let sandbox = sandbox_access
        .get()
        .await
        .map_err(HarnessError::from_box)?
        .ok_or_else(|| {
            HarnessError::message(
                "Cannot hydrate sandbox-ref FilePart: SandboxKey is bound but no active sandbox session is available.",
            )
        })?;
    let mut hydrated = Vec::with_capacity(messages.len());
    for message in messages {
        if !message_contains_sandbox_ref(&message) {
            hydrated.push(message);
            continue;
        }
        let ModelMessage::User {
            content: UserMessageContent::Parts(parts),
            kind,
            metadata,
            provider_options,
        } = message
        else {
            hydrated.push(message);
            continue;
        };
        let mut next_parts = Vec::with_capacity(parts.len());
        for part in parts {
            next_parts.push(hydrate_part(part, &sandbox).await?);
        }
        hydrated.push(ModelMessage::User {
            content: UserMessageContent::Parts(next_parts),
            kind,
            metadata,
            provider_options,
        });
    }
    Ok(hydrated)
}

fn sandbox_ref_of(data: &FileData) -> Option<url::Url> {
    match data {
        FileData::Url(url) if is_sandbox_ref_url(url) => Some(url.clone()),
        FileData::Text(text) => {
            let url = url::Url::parse(text).ok()?;
            is_sandbox_ref_url(&url).then_some(url)
        }
        _ => None,
    }
}

fn message_contains_sandbox_ref(message: &ModelMessage) -> bool {
    let ModelMessage::User {
        content: UserMessageContent::Parts(parts),
        ..
    } = message
    else {
        return false;
    };
    parts.iter().any(
        |part| matches!(part, UserContentPart::File { data, .. } if sandbox_ref_of(data).is_some()),
    )
}

async fn hydrate_part(
    part: UserContentPart,
    sandbox: &Arc<dyn SandboxSession>,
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
    let reference = decode_sandbox_ref(&url).map_err(|error| HarnessError::message(error.0))?;
    if !should_inline_sandbox_ref_as_bytes(&reference) {
        return Ok(render_sandbox_ref_as_text_part(&reference));
    }
    let bytes = sandbox
        .read_binary_file(&reference.path)
        .await
        .map_err(HarnessError::from_box)?;
    let Some(bytes) = bytes else {
        tracing::warn!(
            media_type = %reference.media_type,
            path = %reference.path,
            size = reference.size,
            "sandbox-ref attachment bytes missing on hydration — degrading to text reference"
        );
        return Ok(UserContentPart::Text {
            text: format!(
                "FileNotFound: Current snapshot may be newer and does not contain {}.",
                reference.path
            ),
            provider_options: None,
        });
    };
    let _ = media_type;
    Ok(UserContentPart::File {
        data: FileData::Bytes(bytes.to_vec()),
        filename: filename.clone(),
        media_type: reference.media_type,
        provider_options: provider_options.clone(),
    })
}

fn should_inline_sandbox_ref_as_bytes(reference: &SandboxRef) -> bool {
    if reference.media_type.starts_with(IMAGE_MEDIA_TYPE_PREFIX) {
        return reference.size <= HYDRATE_IMAGE_INLINE_MAX_BYTES;
    }
    if reference.media_type == PDF_MEDIA_TYPE {
        return reference.size <= HYDRATE_PDF_INLINE_MAX_BYTES;
    }
    false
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
) -> HarnessResult<UserContentPart> {
    if sandbox_ref_of(&data).is_some() {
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
            Ok(resolved) => resolved,
            Err(error) => {
                let name = filename
                    .as_deref()
                    .map(str::trim)
                    .filter(|f| !f.is_empty())
                    .unwrap_or("file")
                    .to_string();
                tracing::warn!(
                    adapter_kind = adapter.map(get_adapter_kind).unwrap_or(""),
                    filename = %name,
                    error = %error,
                    "attachment resolver failed — degrading to text part"
                );
                return Ok(UserContentPart::Text {
                    text: format!("Attachment {name} could not be retrieved: {error}"),
                    provider_options: None,
                });
            }
        };
        let Some(resolved) = resolved else {
            return Ok(UserContentPart::File {
                data,
                filename,
                media_type,
                provider_options,
            });
        };
        return stage_resolved_bytes(resolved, filename, media_type, provider_options, sandbox)
            .await;
    }
    let Some(bytes) = file_data_to_bytes(&data) else {
        return Ok(UserContentPart::File {
            data,
            filename,
            media_type,
            provider_options,
        });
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
    )
    .await
}

async fn stage_resolved_bytes(
    resolved: FetchFileResult,
    filename: Option<String>,
    media_type: String,
    provider_options: Option<adam_protocol::JsonObject>,
    sandbox: &Arc<dyn SandboxSession>,
) -> HarnessResult<UserContentPart> {
    let sha = sha256_prefix(&resolved.bytes);
    let media_type = resolved.media_type.clone().unwrap_or_else(|| {
        if media_type.is_empty() {
            DEFAULT_MEDIA_TYPE.to_string()
        } else {
            media_type
        }
    });
    let name = safe_filename(resolved.filename.as_deref().or(filename.as_deref()), &sha);
    let authored = format!("{ATTACHMENTS_ROOT}/{sha}/{name}");
    let size = resolved.bytes.len() as u64;
    sandbox
        .write_binary_file(&authored, resolved.bytes)
        .await
        .map_err(HarnessError::from_box)?;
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
) -> HarnessResult<Option<FetchFileResult>> {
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
    fetch(url.to_string(), Some(context))
        .await
        .map_err(|cause| {
            HarnessError::message(format!(
                "Attachment retrieval failed in the \"{adapter_kind}\" channel. {cause}"
            ))
        })
}

/// Reconstitutes `URL` values from `eve-url:` serialized strings in file part data.
fn reconstitute_file_part_urls(parts: Vec<UserContentPart>) -> Vec<UserContentPart> {
    parts
        .into_iter()
        .map(|part| match part {
            UserContentPart::File {
                data: FileData::Text(text),
                filename,
                media_type,
                provider_options,
            } if is_serialized_url_file_part(&text) => match deserialize_url_file_part(&text) {
                Ok(url) => UserContentPart::File {
                    data: FileData::Url(url),
                    filename,
                    media_type,
                    provider_options,
                },
                Err(_) => UserContentPart::File {
                    data: FileData::Text(text),
                    filename,
                    media_type,
                    provider_options,
                },
            },
            UserContentPart::File {
                data: FileData::Text(text),
                filename,
                media_type,
                provider_options,
            } if text.starts_with("http://") || text.starts_with("https://") => {
                match url::Url::parse(&text) {
                    Ok(url) => UserContentPart::File {
                        data: FileData::Url(url),
                        filename,
                        media_type,
                        provider_options,
                    },
                    Err(_) => UserContentPart::File {
                        data: FileData::Text(text),
                        filename,
                        media_type,
                        provider_options,
                    },
                }
            }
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
