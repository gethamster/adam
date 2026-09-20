//! Audience classification (`channel/audience.ts`).

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use adam_protocol::{
    AudienceCaller, AudiencePrincipal, ChannelAudience, ConversationChannel,
    ConversationEnvironment, JsonObject, JsonValue, RunMode, normalize_channel_audience,
};
use parking_lot::Mutex;

use crate::adapter::{AdapterInstrumentation, AudienceProjector, MetadataProjector};

/// Input handed to an audience classifier (`AudienceContext`).
#[derive(Clone, Debug, PartialEq)]
pub struct AudienceContext {
    pub state: Option<JsonObject>,
    /// Deprecated in eve; use `caller`.
    pub auth: Option<AudiencePrincipal>,
    pub caller: AudienceCaller,
    pub channel: ConversationChannel,
    pub mode: RunMode,
    pub environment: ConversationEnvironment,
}

/// Minimal adapter view the classifier needs.
pub struct ChannelAudienceSource<'a> {
    pub kind: &'a str,
    pub state: Option<&'a JsonObject>,
    pub instrumentation: AdapterInstrumentation,
}

static DEPRECATED_AUDIENCE_CHANNELS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

fn warn_deprecated_metadata_audience(kind: &str) {
    let mut seen = DEPRECATED_AUDIENCE_CHANNELS.lock();
    if seen.contains(kind) {
        return;
    }
    seen.insert(kind.to_string());
    tracing::warn!(
        "channel {kind} uses deprecated metadata audience; move it to the audience() hook"
    );
}

/// Resolves the audience of a conversation through the adapter's classifier, falling back to
/// the deprecated `metadata().audience` projection, then `unknown`.
pub fn resolve_audience(
    adapter: &ChannelAudienceSource<'_>,
    input: &AudienceContext,
) -> ChannelAudience {
    let instrumentation = &adapter.instrumentation;
    let Some(project) = &instrumentation.audience else {
        let Some(project_metadata) = &instrumentation.metadata else {
            return ChannelAudience::Unknown;
        };
        let projection = match project_metadata(adapter.state) {
            Ok(projection) => projection,
            Err(_) => {
                tracing::warn!(
                    "ignoring deprecated channel audience metadata for channel {}",
                    adapter.kind
                );
                return ChannelAudience::Unknown;
            }
        };
        let JsonValue::Object(object) = projection else {
            return ChannelAudience::Unknown;
        };
        let Some(audience) = object.get("audience") else {
            return ChannelAudience::Unknown;
        };
        warn_deprecated_metadata_audience(adapter.kind);
        return normalize_channel_audience(Some(audience));
    };
    match project(input) {
        Ok(audience) => audience,
        Err(_) => {
            tracing::warn!("ignoring channel audience classifier after failure");
            ChannelAudience::Unknown
        }
    }
}

/// Builds an audience projector from a legacy metadata projector
/// (`createMetadataAudienceProjector`).
pub fn create_metadata_audience_projector(
    kind: String,
    metadata: MetadataProjector,
) -> AudienceProjector {
    Arc::new(move |input: &AudienceContext| {
        Ok(resolve_audience(
            &ChannelAudienceSource {
                kind: &kind,
                state: input.state.as_ref(),
                instrumentation: AdapterInstrumentation {
                    metadata: Some(metadata.clone()),
                    audience: None,
                },
            },
            input,
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::InstrumentationChannelKind;

    fn input() -> AudienceContext {
        AudienceContext {
            state: None,
            auth: None,
            caller: AudienceCaller::Anonymous,
            channel: ConversationChannel {
                kind: InstrumentationChannelKind::normalize(Some("http")),
                name: None,
            },
            mode: RunMode::Conversation,
            environment: ConversationEnvironment::Development,
        }
    }

    #[test]
    fn resolves_through_projector_metadata_or_unknown() {
        let none = ChannelAudienceSource {
            kind: "x",
            state: None,
            instrumentation: AdapterInstrumentation::default(),
        };
        assert_eq!(resolve_audience(&none, &input()), ChannelAudience::Unknown);

        let metadata = ChannelAudienceSource {
            kind: "x",
            state: None,
            instrumentation: AdapterInstrumentation {
                metadata: Some(Arc::new(|_| {
                    Ok(serde_json::json!({ "audience": "public" }))
                })),
                audience: None,
            },
        };
        assert_eq!(
            resolve_audience(&metadata, &input()),
            ChannelAudience::Public
        );

        let failing = ChannelAudienceSource {
            kind: "x",
            state: None,
            instrumentation: AdapterInstrumentation {
                metadata: None,
                audience: Some(Arc::new(|_| Err("boom".into()))),
            },
        };
        assert_eq!(
            resolve_audience(&failing, &input()),
            ChannelAudience::Unknown
        );

        let projector = create_metadata_audience_projector(
            "legacy".into(),
            Arc::new(|_| Ok(serde_json::json!({ "audience": "private" }))),
        );
        assert_eq!(projector(&input()).unwrap(), ChannelAudience::Private);
    }
}
