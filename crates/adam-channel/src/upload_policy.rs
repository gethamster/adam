//! Upload-policy authoring helpers for channel routes (`public/channels/upload-policy.ts`,
//! `internal/attachments/data.ts` `getKnownByteLength`).

use adam_protocol::attachments::{is_attachment_ref_url, parse_attachment_ref};
use adam_protocol::{FileData, TaggedFileData, UserContent, UserContentPart};

use crate::BoxError;

/// Media types accepted by a policy: `"*"` or exact / `type/*` wildcard patterns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AllowedMediaTypes {
    Any,
    List(Vec<String>),
}

/// Structural upload policy. `max_bytes` caps the decoded payload size; zero rejects every
/// attachment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadPolicyConfig {
    pub max_bytes: u64,
    pub allowed_media_types: AllowedMediaTypes,
}

/// Framework policy for inbound attachments: `Disabled` rejects every attachment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadPolicy {
    Disabled,
    Config(UploadPolicyConfig),
}

/// Author-facing input accepted by channel factories.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum UploadPolicyInput {
    #[default]
    Default,
    Disabled,
    Partial {
        max_bytes: Option<u64>,
        allowed_media_types: Option<AllowedMediaTypes>,
    },
}

/// Framework default: 25 MB cap, unrestricted media types.
pub fn default_upload_policy() -> UploadPolicyConfig {
    UploadPolicyConfig {
        allowed_media_types: AllowedMediaTypes::Any,
        max_bytes: 25 * 1024 * 1024,
    }
}

/// Reason one inbound file part failed the policy check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadPolicyViolation {
    TooLarge {
        media_type: String,
        filename: Option<String>,
        byte_length: u64,
        limit: u64,
    },
    DisallowedMediaType {
        media_type: String,
        filename: Option<String>,
        allowed_media_types: Vec<String>,
    },
}

/// Produces a final [`UploadPolicy`] by merging an optional partial override on top of `base`.
pub fn merge_upload_policy(
    input: UploadPolicyInput,
    base: Option<UploadPolicyConfig>,
) -> Result<UploadPolicy, BoxError> {
    let base = base.unwrap_or_else(default_upload_policy);
    match input {
        UploadPolicyInput::Disabled => Ok(UploadPolicy::Disabled),
        UploadPolicyInput::Default => Ok(UploadPolicy::Config(base)),
        UploadPolicyInput::Partial {
            max_bytes,
            allowed_media_types,
        } => Ok(UploadPolicy::Config(UploadPolicyConfig {
            max_bytes: max_bytes.unwrap_or(base.max_bytes),
            allowed_media_types: allowed_media_types.unwrap_or(base.allowed_media_types),
        })),
    }
}

/// `true` when `policy` rejects every attachment.
pub fn is_uploads_disabled(policy: &UploadPolicy) -> bool {
    match policy {
        UploadPolicy::Disabled => true,
        UploadPolicy::Config(config) => {
            config.max_bytes == 0
                || matches!(&config.allowed_media_types, AllowedMediaTypes::List(list) if list.is_empty())
        }
    }
}

/// `true` if `media_type` is accepted under `policy`.
pub fn is_media_type_allowed(media_type: &str, policy: &UploadPolicy) -> bool {
    let UploadPolicy::Config(config) = policy else {
        return false;
    };
    let AllowedMediaTypes::List(patterns) = &config.allowed_media_types else {
        return true;
    };
    let normalized = media_type.to_lowercase();
    patterns.iter().any(|pattern| {
        let pattern = pattern.to_lowercase();
        pattern == normalized
            || pattern
                .strip_suffix('*')
                .is_some_and(|prefix| pattern.ends_with("/*") && normalized.starts_with(prefix))
    })
}

fn estimate_base64_byte_length(base64: &str) -> u64 {
    let trimmed = base64.trim_end();
    if trimmed.is_empty() {
        return 0;
    }
    let padding = if trimmed.ends_with("==") {
        2
    } else if trimmed.ends_with('=') {
        1
    } else {
        0
    };
    ((trimmed.len() as u64 * 3) / 4).saturating_sub(padding)
}

fn compute_string_byte_length(value: &str) -> Option<u64> {
    if let Some(rest) = value.strip_prefix("data:") {
        let comma = rest.find(',')?;
        let header = &rest[..comma];
        let body = &rest[comma + 1..];
        if header.ends_with(";base64") {
            return Some(estimate_base64_byte_length(body));
        }
        return Some(
            percent_decode(body)
                .map(|decoded| decoded.len() as u64)
                .unwrap_or(body.len() as u64),
        );
    }
    if value.starts_with("http://") || value.starts_with("https://") {
        return None;
    }
    Some(estimate_base64_byte_length(value))
}

fn percent_decode(value: &str) -> Option<Vec<u8>> {
    let raw = value.as_bytes();
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%' {
            let hex = raw.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
            i += 3;
        } else {
            out.push(raw[i]);
            i += 1;
        }
    }
    Some(out)
}

/// Byte length of a file part's data without performing any IO (`getKnownByteLength`).
pub fn known_byte_length(data: &FileData) -> Option<u64> {
    match data {
        FileData::Bytes(bytes) => Some(bytes.len() as u64),
        FileData::Text(text) => compute_string_byte_length(text),
        FileData::Url(url) => {
            if url.scheme() == "data" {
                return compute_string_byte_length(url.as_str());
            }
            if is_attachment_ref_url(url) {
                return parse_attachment_ref(url)
                    .ok()
                    .and_then(|reference| reference.size);
            }
            None
        }
        FileData::Tagged(tagged) => match tagged {
            TaggedFileData::Data { data } => known_byte_length(data),
            TaggedFileData::Text { text } => compute_string_byte_length(text),
            TaggedFileData::Url { url } => url::Url::parse(url)
                .ok()
                .and_then(|url| known_byte_length(&FileData::Url(url))),
            TaggedFileData::Reference { .. } => None,
        },
    }
}

/// Evaluates a single file part against a policy: media type first, size second.
pub fn evaluate_file_part(
    data: &FileData,
    media_type: &str,
    filename: Option<&str>,
    policy: &UploadPolicy,
) -> Option<UploadPolicyViolation> {
    evaluate_file_properties(|| known_byte_length(data), media_type, filename, policy)
}

/// Applies upload limits to the final byte count without copying the resolved payload.
pub fn evaluate_file_bytes(
    bytes: &[u8],
    media_type: &str,
    filename: Option<&str>,
    policy: &UploadPolicy,
) -> Option<UploadPolicyViolation> {
    evaluate_file_properties(|| Some(bytes.len() as u64), media_type, filename, policy)
}

fn evaluate_file_properties(
    byte_length: impl FnOnce() -> Option<u64>,
    media_type: &str,
    filename: Option<&str>,
    policy: &UploadPolicy,
) -> Option<UploadPolicyViolation> {
    if !is_media_type_allowed(media_type, policy) {
        let allowed = match policy {
            UploadPolicy::Config(UploadPolicyConfig {
                allowed_media_types: AllowedMediaTypes::List(list),
                ..
            }) => list.clone(),
            _ => Vec::new(),
        };
        return Some(UploadPolicyViolation::DisallowedMediaType {
            media_type: media_type.to_string(),
            filename: filename.map(str::to_string),
            allowed_media_types: allowed,
        });
    }
    let UploadPolicy::Config(config) = policy else {
        return None;
    };
    let byte_length = byte_length()?;
    if byte_length > config.max_bytes {
        return Some(UploadPolicyViolation::TooLarge {
            media_type: media_type.to_string(),
            filename: filename.map(str::to_string),
            byte_length,
            limit: config.max_bytes,
        });
    }
    None
}

/// Checks the image/PDF signatures supported by attachment hydration against their label.
/// Other media families keep their declared type, matching the native supported-format scope.
pub fn verify_media_type<'a>(bytes: &[u8], declared: &'a str) -> &'a str {
    let normalized = declared.to_ascii_lowercase();
    if !normalized.starts_with("image/")
        && normalized != "application/pdf"
        && normalized != "application/octet-stream"
    {
        return declared;
    }
    let detected = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else if bytes.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else {
        None
    };
    detected.unwrap_or(match normalized.as_str() {
        "image/png" | "image/jpeg" | "image/jpg" | "image/gif" | "image/webp"
        | "application/pdf" => "application/octet-stream",
        _ => declared,
    })
}

/// Every policy violation in a message, in iteration order. Non-file parts are skipped.
pub fn collect_upload_policy_violations(
    content: &UserContent,
    policy: &UploadPolicy,
) -> Vec<UploadPolicyViolation> {
    let UserContent::Parts(parts) = content else {
        return Vec::new();
    };
    parts
        .iter()
        .filter_map(|part| match part {
            UserContentPart::File {
                data,
                filename,
                media_type,
                ..
            } => evaluate_file_part(data, media_type, filename.as_deref(), policy),
            _ => None,
        })
        .collect()
}

/// A copy of `content` with every file part that violates `policy` removed.
pub fn strip_disallowed_file_parts(content: UserContent, policy: &UploadPolicy) -> UserContent {
    match content {
        UserContent::Text(text) => UserContent::Text(text),
        UserContent::Parts(parts) => UserContent::Parts(
            parts
                .into_iter()
                .filter(|part| match part {
                    UserContentPart::File {
                        data,
                        filename,
                        media_type,
                        ..
                    } => {
                        evaluate_file_part(data, media_type, filename.as_deref(), policy).is_none()
                    }
                    _ => true,
                })
                .collect(),
        ),
    }
}

/// Renders a violation as a short human-readable string.
pub fn format_upload_policy_violation(violation: &UploadPolicyViolation) -> String {
    match violation {
        UploadPolicyViolation::TooLarge {
            media_type,
            filename,
            byte_length,
            limit,
        } => format!(
            "{} ({byte_length} bytes) exceeds the {limit}-byte upload limit.",
            filename.as_deref().unwrap_or(media_type)
        ),
        UploadPolicyViolation::DisallowedMediaType {
            media_type,
            filename,
            allowed_media_types,
        } => {
            let allowed = if allowed_media_types.is_empty() {
                String::new()
            } else {
                format!(" Allowed: {}.", allowed_media_types.join(", "))
            };
            format!(
                "{} has media type \"{media_type}\" which is not allowed by this route.{allowed}",
                filename.as_deref().unwrap_or(media_type)
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(data: FileData, media_type: &str) -> UserContentPart {
        UserContentPart::File {
            data,
            filename: Some("f.bin".into()),
            media_type: media_type.into(),
            provider_options: None,
        }
    }

    #[test]
    fn merges_and_evaluates_policies() {
        let policy = merge_upload_policy(
            UploadPolicyInput::Partial {
                max_bytes: Some(4),
                allowed_media_types: Some(AllowedMediaTypes::List(vec![
                    "image/*".into(),
                    "TEXT/plain".into(),
                ])),
            },
            None,
        )
        .unwrap();
        assert!(!is_uploads_disabled(&policy));
        assert!(is_media_type_allowed("image/png", &policy));
        assert!(is_media_type_allowed("text/plain", &policy));
        assert!(!is_media_type_allowed("application/pdf", &policy));

        let content = UserContent::Parts(vec![
            file(FileData::Bytes(vec![1, 2, 3]), "image/png"),
            file(FileData::Bytes(vec![1, 2, 3, 4, 5]), "image/png"),
            file(
                FileData::Text("data:text/plain;base64,aGVsbG8=".into()),
                "text/plain",
            ),
            file(
                FileData::Text("https://example.com/x.pdf".into()),
                "application/pdf",
            ),
            file(
                FileData::Url(url::Url::parse("https://example.com/big.png").unwrap()),
                "image/png",
            ),
        ]);
        let violations = collect_upload_policy_violations(&content, &policy);
        assert_eq!(violations.len(), 3);
        assert!(matches!(
            violations[0],
            UploadPolicyViolation::TooLarge {
                byte_length: 5,
                limit: 4,
                ..
            }
        ));
        assert!(matches!(
            violations[1],
            UploadPolicyViolation::TooLarge { byte_length: 5, .. }
        ));
        assert!(matches!(
            violations[2],
            UploadPolicyViolation::DisallowedMediaType { .. }
        ));
        assert_eq!(
            format_upload_policy_violation(&violations[2]),
            "f.bin has media type \"application/pdf\" which is not allowed by this route. Allowed: image/*, TEXT/plain."
        );
        let UserContent::Parts(kept) = strip_disallowed_file_parts(content, &policy) else {
            panic!("parts");
        };
        assert_eq!(kept.len(), 2);

        assert!(is_uploads_disabled(&UploadPolicy::Disabled));
        assert!(is_uploads_disabled(
            &merge_upload_policy(
                UploadPolicyInput::Partial {
                    max_bytes: Some(0),
                    allowed_media_types: None
                },
                None
            )
            .unwrap()
        ));
        assert_eq!(
            known_byte_length(&FileData::Text("aGVsbG8=".into())),
            Some(5)
        );
        assert_eq!(
            known_byte_length(&FileData::Text("data:text/plain,hi%20there".into())),
            Some(8)
        );
    }

    // Ported 1:1 from eve `public/channels/upload-policy.test.ts`. Three eve cases are
    // unrepresentable here: "rejects non-finite maxBytes" / "rejects negative maxBytes" (`max_bytes`
    // is a `u64`), and "is frozen so consumers cannot mutate the shared default" (the default is a
    // fresh value per call, so there is no shared state to mutate).

    const KILOBYTE: u64 = 1024;

    fn bytes(n: usize) -> FileData {
        FileData::Bytes(vec![0x61; n])
    }

    fn part(data: FileData, filename: Option<&str>, media_type: &str) -> UserContentPart {
        UserContentPart::File {
            data,
            filename: filename.map(str::to_string),
            media_type: media_type.into(),
            provider_options: None,
        }
    }

    fn config(allowed: Option<&[&str]>, max_bytes: u64) -> UploadPolicy {
        UploadPolicy::Config(UploadPolicyConfig {
            max_bytes,
            allowed_media_types: match allowed {
                None => AllowedMediaTypes::Any,
                Some(list) => AllowedMediaTypes::List(list.iter().map(|s| s.to_string()).collect()),
            },
        })
    }

    fn default_policy() -> UploadPolicy {
        UploadPolicy::Config(default_upload_policy())
    }

    fn text(t: &str) -> UserContentPart {
        UserContentPart::Text {
            text: t.into(),
            provider_options: None,
        }
    }

    #[test]
    fn caps_uploads_at_25_mb_with_no_media_type_restriction() {
        let policy = default_upload_policy();
        assert_eq!(policy.max_bytes, 25 * 1024 * 1024);
        assert_eq!(policy.allowed_media_types, AllowedMediaTypes::Any);
    }

    #[test]
    fn returns_the_base_policy_when_no_override_is_provided() {
        assert_eq!(
            merge_upload_policy(UploadPolicyInput::Default, None).unwrap(),
            default_policy()
        );
    }

    #[test]
    fn merges_field_by_field_with_the_framework_default() {
        let merged = merge_upload_policy(
            UploadPolicyInput::Partial {
                max_bytes: Some(4 * KILOBYTE),
                allowed_media_types: None,
            },
            None,
        )
        .unwrap();
        assert_eq!(merged, config(None, 4 * KILOBYTE));
    }

    #[test]
    fn preserves_explicit_allowlist_arrays() {
        let merged = merge_upload_policy(
            UploadPolicyInput::Partial {
                max_bytes: None,
                allowed_media_types: Some(AllowedMediaTypes::List(vec![
                    "image/png".into(),
                    "text/*".into(),
                ])),
            },
            None,
        )
        .unwrap();
        assert_eq!(
            merged,
            config(
                Some(&["image/png", "text/*"]),
                default_upload_policy().max_bytes
            )
        );
    }

    #[test]
    fn accepts_a_custom_base_policy() {
        let base = UploadPolicyConfig {
            allowed_media_types: AllowedMediaTypes::List(vec!["text/plain".into()]),
            max_bytes: KILOBYTE,
        };
        let merged = merge_upload_policy(
            UploadPolicyInput::Partial {
                max_bytes: Some(2 * KILOBYTE),
                allowed_media_types: None,
            },
            Some(base),
        )
        .unwrap();
        assert_eq!(merged, config(Some(&["text/plain"]), 2 * KILOBYTE));
    }

    #[test]
    fn passes_the_disabled_literal_through() {
        assert_eq!(
            merge_upload_policy(UploadPolicyInput::Disabled, None).unwrap(),
            UploadPolicy::Disabled
        );
    }

    #[test]
    fn returns_true_for_s() {
        assert!(is_uploads_disabled(&UploadPolicy::Disabled));
        assert!(is_uploads_disabled(&config(None, 0)));
        assert!(is_uploads_disabled(&config(Some(&[]), 1)));
    }

    #[test]
    fn returns_false_for_the_framework_default() {
        assert!(!is_uploads_disabled(&default_policy()));
    }

    #[test]
    fn returns_false_for_a_non_empty_allowlist_with_a_positive_cap() {
        assert!(!is_uploads_disabled(&config(Some(&["image/*"]), 1024)));
    }

    #[test]
    fn accepts_anything_when_the_allowlist_is() {
        let policy = config(None, 1);
        assert!(is_media_type_allowed("image/png", &policy));
        assert!(is_media_type_allowed("application/x-tar", &policy));
    }

    #[test]
    fn matches_exact_entries_case_insensitively() {
        let policy = config(Some(&["text/csv", "application/pdf"]), 1);
        assert!(is_media_type_allowed("text/csv", &policy));
        assert!(is_media_type_allowed("TEXT/CSV", &policy));
        assert!(is_media_type_allowed("application/pdf", &policy));
    }

    #[test]
    fn rejects_types_outside_the_exact_allowlist() {
        let policy = config(Some(&["text/csv", "application/pdf"]), 1);
        assert!(!is_media_type_allowed("image/png", &policy));
    }

    #[test]
    fn matches_trailing_wildcard_patterns() {
        let policy = config(Some(&["image/*"]), 1);
        assert!(is_media_type_allowed("image/png", &policy));
        assert!(is_media_type_allowed("image/jpeg", &policy));
        assert!(!is_media_type_allowed("video/mp4", &policy));
    }

    #[test]
    fn rejects_everything_when_the_policy_is_disabled() {
        assert!(!is_media_type_allowed("image/png", &UploadPolicy::Disabled));
        assert!(!is_media_type_allowed(
            "text/plain",
            &UploadPolicy::Disabled
        ));
    }

    #[test]
    fn returns_null_when_the_part_is_within_policy() {
        assert_eq!(
            evaluate_file_part(
                &bytes(32),
                "text/csv",
                Some("report.csv"),
                &default_policy()
            ),
            None
        );
    }

    #[test]
    fn reports_disallowed_media_types_before_size() {
        let result = evaluate_file_part(
            &bytes(10),
            "image/gif",
            Some("report.csv"),
            &config(Some(&["text/csv"]), 1),
        );
        let Some(UploadPolicyViolation::DisallowedMediaType {
            media_type,
            allowed_media_types,
            ..
        }) = result
        else {
            panic!("expected disallowed-media-type, got {result:?}");
        };
        assert_eq!(media_type, "image/gif");
        assert_eq!(allowed_media_types, vec!["text/csv".to_string()]);
    }

    #[test]
    fn reports_size_violations_with_byte_length_and_limit() {
        let result =
            evaluate_file_part(&bytes(16), "text/csv", Some("report.csv"), &config(None, 4));
        assert_eq!(
            result,
            Some(UploadPolicyViolation::TooLarge {
                media_type: "text/csv".into(),
                filename: Some("report.csv".into()),
                byte_length: 16,
                limit: 4,
            })
        );
    }

    #[test]
    fn omits_filename_from_the_violation_when_the_part_has_none() {
        let result = evaluate_file_part(
            &bytes(16),
            "application/octet-stream",
            None,
            &config(None, 4),
        );
        assert!(matches!(
            result,
            Some(UploadPolicyViolation::TooLarge { filename: None, .. })
        ));
    }

    #[test]
    fn defers_remote_url_parts_to_the_provider_no_size_check_possible() {
        let data = FileData::Url(url::Url::parse("https://example.com/huge.bin").unwrap());
        assert_eq!(
            evaluate_file_part(
                &data,
                "application/octet-stream",
                Some("report.csv"),
                &config(None, 1)
            ),
            None
        );
    }

    #[test]
    fn decodes_base64_payloads_to_compute_byte_length() {
        // base64("hello world")
        let data = FileData::Text("aGVsbG8gd29ybGQ=".into());
        let result = evaluate_file_part(&data, "text/plain", Some("report.csv"), &config(None, 4));
        assert!(matches!(
            result,
            Some(UploadPolicyViolation::TooLarge {
                byte_length: 11,
                ..
            })
        ));
    }

    #[test]
    fn decodes_data_url_base64_payloads_to_compute_byte_length() {
        let data = FileData::Text("data:text/plain;base64,aGVsbG8=".into());
        let result = evaluate_file_part(&data, "text/plain", Some("report.csv"), &config(None, 1));
        assert!(matches!(
            result,
            Some(UploadPolicyViolation::TooLarge { byte_length: 5, .. })
        ));
    }

    #[test]
    fn rejects_every_part_as_disallowed_media_type_under_disabled() {
        let data = FileData::Url(url::Url::parse("https://example.com/x").unwrap());
        let result = evaluate_file_part(
            &data,
            "image/png",
            Some("report.csv"),
            &UploadPolicy::Disabled,
        );
        let Some(UploadPolicyViolation::DisallowedMediaType {
            media_type,
            allowed_media_types,
            ..
        }) = result
        else {
            panic!("expected disallowed-media-type, got {result:?}");
        };
        assert!(allowed_media_types.is_empty());
        assert_eq!(media_type, "image/png");
    }

    #[test]
    fn returns_an_empty_array_for_plain_text_messages() {
        assert!(
            collect_upload_policy_violations(&UserContent::Text("hi".into()), &default_policy())
                .is_empty()
        );
    }

    #[test]
    fn returns_every_violation_in_iteration_order() {
        let content = UserContent::Parts(vec![
            text("summarize"),
            part(bytes(64), Some("too-big.csv"), "text/csv"),
            part(bytes(32), Some("nope.png"), "image/png"),
            part(bytes(1), Some("ok.csv"), "text/csv"),
        ]);
        let violations =
            collect_upload_policy_violations(&content, &config(Some(&["text/csv"]), 4));
        assert_eq!(violations.len(), 2);
        assert!(matches!(
            &violations[0],
            UploadPolicyViolation::TooLarge { filename: Some(f), .. } if f == "too-big.csv"
        ));
        assert!(matches!(
            &violations[1],
            UploadPolicyViolation::DisallowedMediaType { filename: Some(f), .. } if f == "nope.png"
        ));
    }

    #[test]
    fn skips_non_file_parts() {
        let content = UserContent::Parts(vec![
            text("hello"),
            UserContentPart::Image {
                image: bytes(8),
                media_type: Some("image/png".into()),
                provider_options: None,
            },
        ]);
        assert!(collect_upload_policy_violations(&content, &config(Some(&[]), 1)).is_empty());
    }

    #[test]
    fn removes_violating_file_parts_and_keeps_text_image_parts() {
        let content = UserContent::Parts(vec![
            text("hi"),
            part(bytes(1), Some("keep.csv"), "text/csv"),
            part(bytes(64), Some("drop-size.csv"), "text/csv"),
            part(bytes(32), Some("drop-type.png"), "image/png"),
        ]);
        let UserContent::Parts(parts) =
            strip_disallowed_file_parts(content, &config(Some(&["text/csv"]), 4))
        else {
            panic!("expected parts");
        };
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], text("hi"));
        assert!(matches!(
            &parts[1],
            UserContentPart::File { filename: Some(f), .. } if f == "keep.csv"
        ));
    }

    #[test]
    fn returns_the_input_unchanged_for_plain_strings() {
        assert_eq!(
            strip_disallowed_file_parts(UserContent::Text("untouched".into()), &default_policy()),
            UserContent::Text("untouched".into())
        );
    }

    #[test]
    fn renders_too_large_violations_with_byte_count_and_limit() {
        let message = format_upload_policy_violation(&UploadPolicyViolation::TooLarge {
            byte_length: 100,
            filename: Some("big.csv".into()),
            limit: 10,
            media_type: "text/csv".into(),
        });
        assert!(message.contains("big.csv"));
        assert!(message.contains("100"));
        assert!(message.contains("10"));
    }

    #[test]
    fn renders_disallowed_type_violations_with_the_allowed_list() {
        let message = format_upload_policy_violation(&UploadPolicyViolation::DisallowedMediaType {
            allowed_media_types: vec!["text/csv".into()],
            filename: Some("photo.png".into()),
            media_type: "image/png".into(),
        });
        assert!(message.contains("photo.png"));
        assert!(message.contains("image/png"));
        assert!(message.contains("text/csv"));
    }

    #[test]
    fn falls_back_to_media_type_when_filename_is_absent() {
        let message = format_upload_policy_violation(&UploadPolicyViolation::DisallowedMediaType {
            allowed_media_types: vec![],
            filename: None,
            media_type: "application/x-blob".into(),
        });
        assert!(message.contains("application/x-blob"));
    }
}

#[cfg(test)]
#[path = "upload_policy_data_tests.rs"]
mod upload_policy_data_tests;
