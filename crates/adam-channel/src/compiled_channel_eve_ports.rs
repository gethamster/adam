//! 1:1 ports of eve's `public/instrumentation/index.test.ts` (`describe("isChannel")`).
//!
//! eve's `isChannel` lives in `public/channels/index.ts` and is re-exported by
//! `public/instrumentation/index.ts` for `agent/instrumentation/` authors; this file's cases
//! exercise it through that re-export, so adam ports them onto [`is_channel`] here rather than a
//! separate `adam-instrumentation` module (that crate must not depend on the channel tier — see
//! `channel_delivery.rs`'s module doc). The two runtime type-narrowing assertions (`queueId`,
//! `priority` read back through the narrowed type, and a `@ts-expect-error` on an unknown key) are
//! compile-time only in eve; adam's `InstrumentationChannelInput` carries a plain `JsonObject`; the
//! test below reads the same two keys back to keep the case's intent.

use http::StatusCode;
use serde_json::json;

use super::*;
use crate::define_channel::{ChannelDefinition, define_channel};
use crate::http::ChannelResponse;
use crate::routes::post;

fn routes() -> Vec<RouteDefinition> {
    vec![post("/support", |_, _| async {
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    })]
}

fn create_support_channel() -> Channel {
    define_channel(
        ChannelDefinition::<()>::new(routes())
            .metadata(|_state| Ok(json!({ "priority": "high", "queueId": null }))),
    )
}

fn stamp_support_channel(channel: &CompiledChannel) {
    set_channel_instrumentation_kind(channel, "channel:is-channel-test");
}

/// "compares instrumentation input to the compiler-stamped channel identity"
#[test]
fn compares_instrumentation_input_to_the_compiler_stamped_channel_identity() {
    let support_channel = create_support_channel();
    stamp_support_channel(&support_channel);

    let input = InstrumentationChannelInput {
        kind: Some("channel:is-channel-test".to_string()),
        metadata: json!({ "priority": "high", "queueId": null })
            .as_object()
            .unwrap()
            .clone(),
    };

    assert!(is_channel(&input, &support_channel));
    assert!(input.metadata.get("queueId").unwrap().is_null());
    assert_eq!(input.metadata.get("priority").unwrap(), "high");
}

/// "returns false when the instrumentation channel kind does not match"
#[test]
fn returns_false_when_the_instrumentation_channel_kind_does_not_match() {
    let support_channel = create_support_channel();
    stamp_support_channel(&support_channel);

    let input = InstrumentationChannelInput {
        kind: Some("unknown".to_string()),
        metadata: JsonObject::new(),
    };

    assert!(!is_channel(&input, &support_channel));
}

/// "accepts the DynamicResolveContext.channel shape (optional kind)"
#[test]
fn accepts_the_dynamic_resolve_context_channel_shape_optional_kind() {
    let support_channel = create_support_channel();
    stamp_support_channel(&support_channel);

    let resolve_ctx_channel = InstrumentationChannelInput {
        kind: Some("channel:is-channel-test".to_string()),
        metadata: json!({ "priority": "high", "queueId": null })
            .as_object()
            .unwrap()
            .clone(),
    };

    assert!(is_channel(&resolve_ctx_channel, &support_channel));
}

/// "recognizes a separately evaluated copy of the authored channel"
///
/// eve stamps only the module-level `supportChannel` singleton; `importedCopy` is a fresh,
/// never-directly-stamped channel with the same route signature that resolves through the
/// process-wide route-signature fallback [`get_channel_instrumentation_kind`] also implements, not
/// through a second direct stamp.
#[test]
fn recognizes_a_separately_evaluated_copy_of_the_authored_channel() {
    let support_channel = create_support_channel();
    stamp_support_channel(&support_channel);
    let imported_copy = create_support_channel();

    let input = InstrumentationChannelInput {
        kind: Some("channel:is-channel-test".to_string()),
        metadata: json!({ "priority": "high", "queueId": null })
            .as_object()
            .unwrap()
            .clone(),
    };

    assert!(is_channel(&input, &imported_copy));
}

/// "returns false for DynamicResolveContext.channel with undefined kind"
#[test]
fn returns_false_for_dynamic_resolve_context_channel_with_undefined_kind() {
    let support_channel = create_support_channel();
    stamp_support_channel(&support_channel);

    let no_kind = InstrumentationChannelInput {
        kind: None,
        metadata: JsonObject::new(),
    };

    assert!(!is_channel(&no_kind, &support_channel));
}
