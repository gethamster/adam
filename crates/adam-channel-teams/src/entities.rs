//! Typed Teams mention and AI-generated message entities.
use crate::api::TeamsMention;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Supported root-level Teams message entities. Mention wire shapes remain unchanged.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TeamsMessageEntity {
    Mention(TeamsMention),
    AiGenerated(TeamsAiGeneratedEntity),
}

impl From<TeamsMention> for TeamsMessageEntity {
    fn from(mention: TeamsMention) -> Self {
        Self::Mention(mention)
    }
}

/// Canonical Teams AI-generated-content label. This is display metadata, not identity evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TeamsAiGeneratedEntity;

fn canonical_label() -> serde_json::Value {
    serde_json::json!({
        "type": "https://schema.org/Message", "@type": "Message",
        "@context": "https://schema.org", "additionalType": ["AIGeneratedContent"]
    })
}

impl Serialize for TeamsAiGeneratedEntity {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        canonical_label().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TeamsAiGeneratedEntity {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        if value == canonical_label() {
            Ok(Self)
        } else {
            Err(serde::de::Error::custom(
                "invalid Teams AI-generated entity",
            ))
        }
    }
}
