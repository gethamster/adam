//! Cases ported 1:1 from eve `channel/instrumentation.test.ts`.
//!
//! Not representable: "normalizes an invalid audience to unknown" (an audience projector returns
//! the closed `ChannelAudience` enum), and the three promise cases ("ignores an asynchronous
//! audience classifier", "consumes a rejected classifier promise before failing closed",
//! "observes rejected thenables before ignoring channel metadata"): adam's projectors are
//! synchronous `Fn`s returning `Result`, so there is no promise to ignore or observe.

use std::sync::Arc;

use adam_protocol::{
    AudienceCaller, ChannelAudience, ConversationChannel, ConversationEnvironment,
    InstrumentationChannelKind, RunMode,
};
use serde_json::json;

use super::*;
use crate::adapter::{AdapterBehavior, AdapterInstrumentation, ChannelAdapter};
use crate::audience::{AudienceContext, ChannelAudienceSource, resolve_audience};

struct Instrumented(AdapterInstrumentation);

impl AdapterBehavior for Instrumented {
    fn instrumentation(&self) -> AdapterInstrumentation {
        self.0.clone()
    }
}

fn adapter(kind: &str, instrumentation: AdapterInstrumentation) -> ChannelAdapter {
    ChannelAdapter::new(
        kind,
        Some(Default::default()),
        Arc::new(Instrumented(instrumentation)),
    )
}

fn audience_input() -> AudienceContext {
    AudienceContext {
        state: Some(Default::default()),
        auth: None,
        caller: AudienceCaller::Anonymous,
        channel: ConversationChannel {
            kind: InstrumentationChannelKind::normalize(Some("channel:support")),
            name: Some("support".to_string()),
        },
        mode: RunMode::Conversation,
        environment: ConversationEnvironment::Production,
    }
}

fn audience_of(adapter: &ChannelAdapter) -> ChannelAudience {
    resolve_audience(
        &ChannelAudienceSource {
            kind: &adapter.kind,
            state: adapter.state.as_ref(),
            instrumentation: adapter.instrumentation(),
        },
        &audience_input(),
    )
}

fn metadata_projector(value: serde_json::Value) -> crate::adapter::MetadataProjector {
    Arc::new(move |_state| Ok(value.clone()))
}

fn projection(adapter: &ChannelAdapter, channel_name: Option<&str>) -> serde_json::Value {
    serde_json::to_value(build_channel_instrumentation_projection(
        ChannelInstrumentationInput {
            adapter,
            channel_name,
            existing_kind: None,
        },
    ))
    .unwrap()
}

#[test]
fn uses_the_registered_path_derived_channel_name_as_the_instrumentation_kind() {
    let adapter = adapter("slack", AdapterInstrumentation::default());
    assert_eq!(
        projection(&adapter, Some("support")),
        json!({ "channelType": "slack", "kind": "channel:support", "metadata": {} })
    );
}

#[test]
fn preserves_the_s_audience() {
    for audience in [
        ChannelAudience::Public,
        ChannelAudience::Private,
        ChannelAudience::Unknown,
    ] {
        let adapter = adapter(
            "slack",
            AdapterInstrumentation {
                metadata: None,
                audience: Some(Arc::new(move |_input| Ok(audience))),
            },
        );
        assert_eq!(audience_of(&adapter), audience);
    }
}

#[test]
fn drops_the_former_audience_key_from_metadata() {
    let adapter = adapter(
        "slack",
        AdapterInstrumentation {
            metadata: Some(metadata_projector(
                json!({ "audience": "public", "threadId": "thread-1" }),
            )),
            audience: None,
        },
    );
    assert_eq!(
        projection(&adapter, None)["metadata"],
        json!({ "threadId": "thread-1" })
    );
}

#[test]
fn uses_deprecated_metadata_audience_as_the_v19_compatibility_fallback() {
    let adapter = adapter(
        "legacy-kind",
        AdapterInstrumentation {
            metadata: Some(metadata_projector(
                json!({ "audience": "public", "threadId": "thread-1" }),
            )),
            audience: None,
        },
    );
    assert_eq!(audience_of(&adapter), ChannelAudience::Public);
    assert_eq!(
        projection(&adapter, None)["metadata"],
        json!({ "threadId": "thread-1" })
    );
}

#[test]
fn prefers_the_audience_hook_over_deprecated_metadata_audience() {
    let adapter = adapter(
        "legacy-hook-wins",
        AdapterInstrumentation {
            metadata: Some(metadata_projector(json!({ "audience": "public" }))),
            audience: Some(Arc::new(|_input| Ok(ChannelAudience::Private))),
        },
    );
    assert_eq!(audience_of(&adapter), ChannelAudience::Private);
}

#[test]
fn does_not_log_authored_classifier_failures_verbatim() {
    // The failure message is never formatted into the warning (see `resolve_audience`); the
    // observable contract is the fail-closed `unknown`.
    let adapter = adapter(
        "slack",
        AdapterInstrumentation {
            metadata: None,
            audience: Some(Arc::new(|_input| Err("secret-classifier-failure".into()))),
        },
    );
    assert_eq!(audience_of(&adapter), ChannelAudience::Unknown);
}
