//! Skills (`shared/skill-definition.ts`, `shared/skill-types.ts`, `public/definitions/skill.ts`).

use std::collections::BTreeMap;

use indexmap::IndexMap;

use serde::{Deserialize, Serialize};

use crate::BoxFuture;

/// File payload for skill package siblings. Strings are written as UTF-8; bytes are preserved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SkillFileContent {
    Text(String),
    Bytes(Vec<u8>),
}

impl SkillFileContent {
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            SkillFileContent::Text(t) => t.as_bytes(),
            SkillFileContent::Bytes(b) => b,
        }
    }
}

impl Serialize for SkillFileContent {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            SkillFileContent::Text(t) => s.serialize_str(t),
            SkillFileContent::Bytes(b) => {
                use base64::Engine;
                #[derive(Serialize)]
                struct Wire<'a> {
                    #[serde(rename = "$bytes")]
                    bytes: &'a str,
                }
                let encoded = base64::engine::general_purpose::STANDARD.encode(b);
                Wire { bytes: &encoded }.serialize(s)
            }
        }
    }
}

impl<'de> Deserialize<'de> for SkillFileContent {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use base64::Engine;
        let value = serde_json::Value::deserialize(d)?;
        match value {
            serde_json::Value::String(s) => Ok(SkillFileContent::Text(s)),
            serde_json::Value::Object(o) => {
                let encoded = o
                    .get("$bytes")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| serde::de::Error::custom("expected $bytes"))?;
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map(SkillFileContent::Bytes)
                    .map_err(serde::de::Error::custom)
            }
            other => Err(serde::de::Error::custom(format!(
                "unsupported skill file content: {other}"
            ))),
        }
    }
}

/// Public skill package content for authored skills and dynamic skill resolvers.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillDefinition {
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    pub markdown: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<IndexMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<BTreeMap<String, SkillFileContent>>,
}

/// Skill package with an explicit name (compiled entries and dynamic resolver output).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedSkillDefinition {
    pub name: String,
    #[serde(flatten)]
    pub skill: SkillDefinition,
}

/// Return value of a dynamic skill resolver: a single skill (named after the file slug), a map
/// (named by key), or nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DynamicSkillResult {
    Single(SkillDefinition),
    Map(BTreeMap<String, SkillDefinition>),
    None,
}

/// A reference to one file inside a sandbox-backed skill directory.
pub trait SkillFile: Send + Sync {
    fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, crate::BoxError>>;
    fn text(&self) -> BoxFuture<'_, Result<String, crate::BoxError>>;
}

/// Public handle to one authored skill, returned by `ctx.get_skill()`.
pub trait SkillHandle: Send + Sync {
    fn name(&self) -> &str;
    fn file(&self, relative_path: &str) -> Box<dyn SkillFile>;
}

#[cfg(test)]
mod eve_port_tests {
    //! Port of `public/definitions/skill.test.ts`.

    use super::*;

    #[test]
    fn accepts_typescript_authored_skill_packages_with_sibling_files() {
        let skill = SkillDefinition {
            description: "Research unfamiliar topics.".into(),
            license: None,
            markdown: "Use primary sources.".into(),
            metadata: None,
            files: Some(BTreeMap::from([
                (
                    "assets/query.bin".to_string(),
                    SkillFileContent::Bytes(vec![1, 2, 3]),
                ),
                (
                    "references/checklist.md".to_string(),
                    SkillFileContent::Text("# Checklist\n".into()),
                ),
            ])),
        };

        assert_eq!(
            skill.files.as_ref().unwrap()["references/checklist.md"],
            SkillFileContent::Text("# Checklist\n".into())
        );
    }
}
