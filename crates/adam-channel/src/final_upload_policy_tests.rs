//! Native policy-only adapters survive definition fast paths and registry restoration.
use super::*;
use adam_protocol::FileData;
use serde_json::json;

fn policy() -> UploadPolicyInput {
    UploadPolicyInput::Partial {
        max_bytes: Some(4),
        allowed_media_types: Some(AllowedMediaTypes::List(vec!["image/*".into()])),
    }
}

#[test]
fn policy_only_definitions_keep_a_merged_policy_and_registry_rebinds_it() {
    let default = define_channel(ChannelDefinition::<()>::new(Vec::new()));
    assert_eq!(default.adapter.kind, "http");
    assert!(default.adapter.upload_policy.is_none());
    let channel = define_channel(ChannelDefinition::<()>::new(Vec::new()).upload_policy(policy()));
    assert_eq!(channel.adapter.kind, "defineChannel");
    assert!(channel.adapter.carries_behavior());
    assert!(channel.adapter.fetch_file().is_none());
    assert!(channel.adapter.behavior.event_types().is_empty());
    let expected = merge_upload_policy(policy(), None).unwrap();
    assert_eq!(channel.adapter.upload_policy, Some(expected.clone()));
    let registry = RuntimeAdapterRegistry {
        adapters_by_kind: [(channel.adapter.kind.clone(), channel.adapter.clone())].into(),
    };
    let restored = deserialize_runtime_adapter(
        &registry,
        &json!({"kind":"defineChannel","state":{"uploadPolicy":{"maxBytes":99999}}}),
    )
    .unwrap();
    assert_eq!(restored.upload_policy, Some(expected));
}

#[test]
fn a_behaviorless_native_policy_is_behavior_for_reserved_framework_registration() {
    let adapter = ChannelAdapter::bare("http").with_upload_policy(UploadPolicy::Disabled);
    assert!(!adapter.behavior.has_deliver());
    assert!(adapter.carries_behavior());
    let channel = resolved::framework_channel_definition(
        "custom",
        ChannelRouteMethod::Post,
        "/custom",
        routes::route_handler(|_, _| async {
            Ok(http::ChannelResponse::new(::http::StatusCode::OK))
        }),
        "channels/custom",
        "source",
    );
    let channel = ResolvedChannelDefinition {
        adapter: Some(adapter),
        ..channel
    };
    let error =
        create_runtime_adapter_registry(&default_framework_adapters(), &[channel]).unwrap_err();
    assert!(error.message.contains("reserved"));
}

#[test]
fn final_byte_size_and_supported_mime_signatures_are_checked_without_trusting_labels() {
    let samples: &[(&[u8], &str)] = &[
        (b"\x89PNG\r\n\x1a\n", "image/png"),
        (b"\xff\xd8\xff", "image/jpeg"),
        (b"GIF87a", "image/gif"),
        (b"GIF89a", "image/gif"),
        (b"RIFFxxxxWEBP", "image/webp"),
        (b"%PDF-1.7", "application/pdf"),
    ];
    for (bytes, detected) in samples {
        assert_eq!(
            verify_media_type(bytes, "application/octet-stream"),
            *detected
        );
        assert_eq!(verify_media_type(bytes, "image/png"), *detected);
    }
    for declared in [
        "image/png",
        "image/jpeg",
        "image/jpg",
        "image/gif",
        "image/webp",
        "application/pdf",
    ] {
        assert_eq!(
            verify_media_type(b"not an image", declared),
            "application/octet-stream"
        );
    }
    assert_eq!(
        verify_media_type(b"<svg>", "image/svg+xml"),
        "image/svg+xml"
    );
    assert_eq!(verify_media_type(b"%PDF-1.7", "text/plain"), "text/plain");
    let policy = merge_upload_policy(policy(), None).unwrap();
    assert!(matches!(
        evaluate_file_bytes(b"123456789", "image/png", None, &policy),
        Some(UploadPolicyViolation::TooLarge {
            byte_length: 9,
            limit: 4,
            ..
        })
    ));
    assert!(matches!(
        evaluate_file_bytes(b"PDF", "application/pdf", None, &policy),
        Some(UploadPolicyViolation::DisallowedMediaType { .. })
    ));
    // The legacy declared-size path remains a preflight, not the final resolved size check.
    let reference = adam_protocol::attachments::encode_attachment_ref(
        &adam_protocol::attachments::AttachmentRef {
            params: json!({"id":"file"}),
            size: Some(1),
        },
    );
    assert!(evaluate_file_part(&FileData::Url(reference), "image/png", None, &policy).is_none());
}
