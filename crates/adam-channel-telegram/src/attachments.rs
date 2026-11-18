//! Inbound attachment shaping and Telegram file download (eve `telegram/attachments.ts`).

use adam_channel::adapter::{FetchFileContext, FetchFileResult};
use adam_channel::attachment_error::EveAttachmentError;
use adam_channel::upload_policy::{
    UploadPolicy, UploadPolicyViolation, evaluate_file_part, format_upload_policy_violation,
    is_media_type_allowed, is_uploads_disabled,
};
use adam_protocol::{FileData, UserContent, UserContentPart};
use bytes::Bytes;
use url::Url;

use crate::BoxError;
use crate::api::{
    TelegramApiOptions, TelegramCredentials, download_telegram_file, get_telegram_file,
};
use crate::inbound::{TelegramAttachment, TelegramAttachmentKind};

/// URL scheme used by the channel to defer Telegram file downloads to `fetch_file`.
pub const TELEGRAM_FILE_URL_PROTOCOL: &str = adam_protocol::attachments::TELEGRAM_FILE_URL_PROTOCOL;

/// Emits one [`UserContentPart::File`] per supported Telegram attachment.
pub fn collect_telegram_file_parts(
    attachments: &[TelegramAttachment],
    policy: &UploadPolicy,
) -> Vec<UserContentPart> {
    if is_uploads_disabled(policy) {
        return Vec::new();
    }

    let mut parts = Vec::new();
    for attachment in attachments {
        let Some(part) = to_telegram_file_part(attachment, parts.len()) else {
            continue;
        };
        let (media_type, filename) = match &part {
            UserContentPart::File {
                media_type,
                filename,
                ..
            } => (media_type.clone(), filename.clone()),
            _ => unreachable!("to_telegram_file_part only returns File parts"),
        };
        if let Some(violation) =
            evaluate_telegram_file_part(&media_type, filename.as_deref(), attachment.size, policy)
        {
            tracing::warn!(
                file_id = %attachment.file_id,
                name = ?attachment.file_name,
                "dropped attachment — {}",
                format_upload_policy_violation(&violation)
            );
            continue;
        }
        parts.push(part);
    }
    parts
}

/// Combines text/caption + file parts into the [`UserContent`] shape the harness expects.
pub fn build_telegram_turn_message(
    text_or_caption: &str,
    file_parts: Vec<UserContentPart>,
) -> UserContent {
    if file_parts.is_empty() {
        return UserContent::text(text_or_caption);
    }
    if text_or_caption.trim().is_empty() {
        return UserContent::Parts(file_parts);
    }
    let mut parts = vec![UserContentPart::Text {
        text: text_or_caption.to_string(),
        provider_options: None,
    }];
    parts.extend(file_parts);
    UserContent::Parts(parts)
}

/// Reference decoded from a `telegram-file:` URL.
struct TelegramFileRef {
    file_id: String,
    filename: Option<String>,
    media_type: Option<String>,
}

/// Creates a `fetch_file` function for `telegram-file:` URLs. The returned function resolves to
/// `Ok(None)` for unrecognized URLs and errors on HTTP failures or upload-policy violations.
pub fn create_telegram_fetch_file(
    client: reqwest::Client,
    api: TelegramApiOptions,
    credentials: TelegramCredentials,
    policy: UploadPolicy,
) -> impl Fn(
    String,
    Option<FetchFileContext>,
) -> adam_channel::BoxFuture<'static, Result<Option<FetchFileResult>, BoxError>>
+ Send
+ Sync
+ 'static {
    move |url: String, _context: Option<FetchFileContext>| {
        let client = client.clone();
        let api = api.clone();
        let credentials = credentials.clone();
        let policy = policy.clone();
        Box::pin(async move {
            let Some(reference) = parse_telegram_file_url(&url) else {
                return Ok(None);
            };

            let file = get_telegram_file(&client, &api, &credentials, &reference.file_id).await?;
            let response =
                download_telegram_file(&client, &api, &credentials, &file.file_path).await?;
            if !response.status().is_success() {
                return Err(telegram_attachment_error(format!(
                    "Telegram file fetch returned HTTP {}.",
                    response.status().as_u16()
                )));
            }

            let media_type = response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
                .or_else(|| reference.media_type.clone())
                .unwrap_or_else(|| "application/octet-stream".to_string());
            let bytes: Bytes = response.bytes().await?;

            let violation = evaluate_file_part(
                &FileData::Bytes(bytes.to_vec()),
                &media_type,
                reference.filename.as_deref(),
                &policy,
            );
            if let Some(violation) = violation {
                return Err(telegram_attachment_error(format!(
                    "Telegram file rejected — {}",
                    format_upload_policy_violation(&violation)
                )));
            }

            Ok(Some(FetchFileResult {
                bytes,
                media_type: Some(media_type),
                filename: reference.filename,
            }))
        })
    }
}

/// Builds a `telegram-file:` URL (file id in the path, optional `filename` and `mediaType` query
/// params) that defers the download to the channel's `fetch_file`.
/// `parse_telegram_file_url` parses it back.
pub fn create_telegram_file_url(
    file_id: &str,
    filename: Option<&str>,
    media_type: Option<&str>,
) -> Url {
    let mut query = String::new();
    if let Some(filename) = filename {
        query.push_str("filename=");
        query.push_str(&encode_uri_component(filename));
    }
    if let Some(media_type) = media_type {
        if !query.is_empty() {
            query.push('&');
        }
        query.push_str("mediaType=");
        query.push_str(&encode_uri_component(media_type));
    }
    let suffix = if query.is_empty() {
        String::new()
    } else {
        format!("?{query}")
    };
    let raw = format!(
        "{TELEGRAM_FILE_URL_PROTOCOL}:{}{suffix}",
        encode_uri_component(file_id)
    );
    Url::parse(&raw).expect("telegram-file: URLs are always well-formed")
}

fn to_telegram_file_part(attachment: &TelegramAttachment, index: usize) -> Option<UserContentPart> {
    let media_type = attachment
        .media_type
        .clone()
        .unwrap_or_else(|| match attachment.kind {
            TelegramAttachmentKind::Photo => "image/jpeg".to_string(),
            TelegramAttachmentKind::Document => "application/octet-stream".to_string(),
        });
    let filename = attachment
        .file_name
        .clone()
        .unwrap_or_else(|| match attachment.kind {
            TelegramAttachmentKind::Photo => format!("photo-{index}.jpg"),
            TelegramAttachmentKind::Document => format!("file-{index}"),
        });

    Some(UserContentPart::File {
        data: FileData::Url(create_telegram_file_url(
            &attachment.file_id,
            Some(&filename),
            Some(&media_type),
        )),
        filename: Some(filename),
        media_type,
        provider_options: None,
    })
}

fn parse_telegram_file_url(url: &str) -> Option<TelegramFileRef> {
    let parsed = Url::parse(url).ok()?;
    if parsed.scheme() != TELEGRAM_FILE_URL_PROTOCOL {
        return None;
    }
    let file_id = decode_uri_component(parsed.path());
    if file_id.is_empty() {
        return None;
    }
    let mut filename = None;
    let mut media_type = None;
    for (key, value) in parsed.query_pairs() {
        match key.as_ref() {
            "filename" => filename = Some(value.into_owned()),
            "mediaType" => media_type = Some(value.into_owned()),
            _ => {}
        }
    }
    Some(TelegramFileRef {
        file_id,
        filename,
        media_type,
    })
}

fn evaluate_telegram_file_part(
    media_type: &str,
    filename: Option<&str>,
    size: Option<u64>,
    policy: &UploadPolicy,
) -> Option<UploadPolicyViolation> {
    if matches!(policy, UploadPolicy::Disabled) || !is_media_type_allowed(media_type, policy) {
        // Delegate to the generic evaluator for the disabled/disallowed-media-type cases; it
        // does not need a known byte length for those branches. The data value itself is
        // irrelevant here since only its (unknown) byte length would matter, and that path is
        // never reached below.
        return evaluate_file_part(&FileData::Text(String::new()), media_type, filename, policy);
    }
    let UploadPolicy::Config(config) = policy else {
        return None;
    };
    if let Some(size) = size
        && size > config.max_bytes
    {
        return Some(UploadPolicyViolation::TooLarge {
            media_type: media_type.to_string(),
            filename: filename.map(str::to_string),
            byte_length: size,
            limit: config.max_bytes,
        });
    }
    None
}

/// `encodeURIComponent` equivalent: percent-encodes every byte outside the unreserved set
/// (`A-Za-z0-9 - _ . ! ~ * ' ( )`).
fn encode_uri_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let unreserved = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            );
        if unreserved {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// `decodeURIComponent` equivalent.
fn decode_uri_component(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[index + 1..index + 3])
            && let Ok(decoded) = u8::from_str_radix(hex, 16)
        {
            out.push(decoded);
            index += 3;
            continue;
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A model-safe `resolver-threw` failure tagged with the `telegram` adapter kind.
fn telegram_attachment_error(message: String) -> BoxError {
    Box::new(EveAttachmentError::resolver_threw(
        Some("telegram"),
        message,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_channel::upload_policy::{AllowedMediaTypes, UploadPolicyConfig};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn image_only_policy() -> UploadPolicy {
        UploadPolicy::Config(UploadPolicyConfig {
            max_bytes: 1024,
            allowed_media_types: AllowedMediaTypes::List(vec!["image/*".to_string()]),
        })
    }

    #[test]
    fn collect_telegram_file_parts_emits_url_backed_parts_and_applies_the_upload_policy() {
        let attachments = vec![
            TelegramAttachment {
                file_id: "photo-id".to_string(),
                file_name: Some("photo.jpg".to_string()),
                file_unique_id: None,
                height: None,
                kind: TelegramAttachmentKind::Photo,
                media_type: Some("image/jpeg".to_string()),
                size: Some(100),
                width: None,
            },
            TelegramAttachment {
                file_id: "pdf-id".to_string(),
                file_name: Some("report.pdf".to_string()),
                file_unique_id: None,
                height: None,
                kind: TelegramAttachmentKind::Document,
                media_type: Some("application/pdf".to_string()),
                size: Some(100),
                width: None,
            },
        ];
        let parts = collect_telegram_file_parts(&attachments, &image_only_policy());
        assert_eq!(parts.len(), 1);
        let UserContentPart::File {
            filename,
            media_type,
            data,
            ..
        } = &parts[0]
        else {
            panic!("expected file part");
        };
        assert_eq!(filename.as_deref(), Some("photo.jpg"));
        assert_eq!(media_type, "image/jpeg");
        assert!(data.byte_length().is_none());
        let FileData::Url(url) = data else {
            panic!("expected url data");
        };
        assert!(url.as_str().contains("telegram-file:"));
    }

    #[tokio::test]
    async fn create_telegram_fetch_file_resolves_get_file_and_downloads_bytes() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/bot123456:ABCDEF/getFile"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "result": { "file_path": "documents/report.pdf" },
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/file/bot123456:ABCDEF/documents/report.pdf"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("PDF", "application/pdf"))
            .mount(&server)
            .await;

        let fetch_file = create_telegram_fetch_file(
            reqwest::Client::new(),
            TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            TelegramCredentials {
                bot_token: Some("123456:ABCDEF".into()),
            },
            UploadPolicy::Config(UploadPolicyConfig {
                max_bytes: 1024,
                allowed_media_types: AllowedMediaTypes::List(vec!["application/pdf".to_string()]),
            }),
        );

        let url = create_telegram_file_url("file-id", Some("report.pdf"), Some("application/pdf"));
        let result = fetch_file(url.to_string(), None).await.unwrap().unwrap();
        assert_eq!(result.filename.as_deref(), Some("report.pdf"));
        assert_eq!(result.media_type.as_deref(), Some("application/pdf"));
        assert_eq!(result.bytes.as_ref(), b"PDF");
    }

    #[tokio::test]
    async fn create_telegram_fetch_file_returns_none_for_non_telegram_urls() {
        let fetch_file = create_telegram_fetch_file(
            reqwest::Client::new(),
            TelegramApiOptions::default(),
            TelegramCredentials {
                bot_token: Some("bot-token".into()),
            },
            UploadPolicy::Config(UploadPolicyConfig {
                max_bytes: 1024,
                allowed_media_types: AllowedMediaTypes::Any,
            }),
        );
        let result = fetch_file("https://example.com/file.png".to_string(), None)
            .await
            .unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn create_telegram_fetch_file_reports_download_status_without_exposing_the_file_reference()
     {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/bot123456:PRIVATE/getFile"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ok": true,
                "result": { "file_path": "private/path.pdf" },
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/file/bot123456:PRIVATE/private/path.pdf"))
            .respond_with(ResponseTemplate::new(403).set_body_string("forbidden"))
            .mount(&server)
            .await;

        let fetch_file = create_telegram_fetch_file(
            reqwest::Client::new(),
            TelegramApiOptions {
                api_base_url: Some(server.uri()),
                file_base_url: None,
            },
            TelegramCredentials {
                bot_token: Some("123456:PRIVATE".into()),
            },
            UploadPolicy::Config(UploadPolicyConfig {
                max_bytes: 1024,
                allowed_media_types: AllowedMediaTypes::Any,
            }),
        );

        let url = create_telegram_file_url("PRIVATE_FILE_ID", Some("report.pdf"), None);
        let error = fetch_file(url.to_string(), None).await.unwrap_err();
        let message = error.to_string();
        assert!(message.contains("HTTP 403"));
        assert!(!message.contains("PRIVATE_FILE_ID"));
        assert!(!message.contains("123456:PRIVATE"));
        let error = error
            .downcast_ref::<EveAttachmentError>()
            .expect("telegram resolver failures are EveAttachmentErrors");
        assert_eq!(error.adapter_kind.as_deref(), Some("telegram"));
        assert_eq!(error.message, "Telegram file fetch returned HTTP 403.");
    }
}
