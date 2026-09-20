//! YAML dataset loader (`evals/loaders/yaml.ts`).

use adam_protocol::{JsonObject, JsonValue};

use crate::loaders::json::resolve;

/// Loads a YAML file and returns its top-level mapping as a plain object.
///
/// Paths resolve relative to the application root directory; an absolute path loads directly.
/// The file is parsed as a YAML mapping, so the result is always an object (never a scalar or
/// array). If the file begins with a `---` frontmatter delimiter, only the frontmatter mapping
/// is returned and any content after the closing `---` is ignored.
///
/// ```ignore
/// let doc = adam_evals::loaders::load_yaml("evals/data/cases.yaml").await?;
/// let rows = &doc["evals"];
/// ```
pub async fn load_yaml(file_path: &str) -> Result<JsonObject, String> {
    let resolved = resolve(file_path)?;
    let raw = tokio::fs::read_to_string(&resolved)
        .await
        .map_err(|error| format!("cannot read {}: {error}", resolved.display()))?;
    parse_yaml_mapping(&raw)
        .map_err(|error| format!("cannot parse {}: {error}", resolved.display()))
}

/// Parses a YAML document (or the frontmatter block of one) into a JSON object.
pub fn parse_yaml_mapping(raw: &str) -> Result<JsonObject, String> {
    let body = extract_frontmatter(raw).unwrap_or(raw);
    let value: serde_yaml::Value = serde_yaml::from_str(body).map_err(|error| error.to_string())?;
    let json: JsonValue = serde_json::to_value(value).map_err(|error| error.to_string())?;
    match json {
        JsonValue::Object(map) => Ok(map),
        JsonValue::Null => Ok(JsonObject::new()),
        _ => Err("expected a YAML mapping at the top level".to_string()),
    }
}

/// Returns the frontmatter block of a document that opens with `---`.
fn extract_frontmatter(raw: &str) -> Option<&str> {
    let trimmed = raw.trim_start();
    let rest = trimmed.strip_prefix("---")?;
    let rest = rest
        .strip_prefix('\n')
        .or_else(|| rest.strip_prefix("\r\n"))?;
    let end = rest
        .match_indices("\n---")
        .find(|(index, _)| {
            let after = &rest[index + 4..];
            after.is_empty() || after.starts_with('\n') || after.starts_with("\r\n")
        })
        .map(|(index, _)| index)?;
    Some(&rest[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_plain_yaml_mapping() {
        let doc = parse_yaml_mapping("evals:\n  - a\n  - b\ncount: 2\n").unwrap();
        assert_eq!(doc["evals"], serde_json::json!(["a", "b"]));
        assert_eq!(doc["count"], serde_json::json!(2));
    }

    #[test]
    fn returns_only_the_frontmatter_when_the_file_has_one() {
        let doc = parse_yaml_mapping("---\ntitle: hi\n---\n\n# body text\n").unwrap();
        assert_eq!(doc["title"], serde_json::json!("hi"));
        assert_eq!(doc.len(), 1);
    }

    #[test]
    fn an_empty_document_is_an_empty_mapping() {
        assert!(parse_yaml_mapping("").unwrap().is_empty());
    }

    #[test]
    fn a_top_level_sequence_is_rejected() {
        assert_eq!(
            parse_yaml_mapping("- a\n- b\n").unwrap_err(),
            "expected a YAML mapping at the top level"
        );
    }

    #[tokio::test]
    async fn loads_an_absolute_yaml_file() {
        let dir = std::env::temp_dir().join("adam-evals-yaml");
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let path = dir.join("cases.yaml");
        tokio::fs::write(&path, "evals:\n  - one\n").await.unwrap();
        let doc = load_yaml(path.to_str().unwrap()).await.unwrap();
        assert_eq!(doc["evals"], serde_json::json!(["one"]));
    }

    #[tokio::test]
    async fn reports_a_missing_file() {
        assert!(
            load_yaml("/definitely/missing.yaml")
                .await
                .unwrap_err()
                .starts_with("cannot read")
        );
    }
}
