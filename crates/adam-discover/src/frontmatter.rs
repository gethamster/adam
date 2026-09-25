//! A faithful port of the subset of `gray-matter` eve relies on (`internal/helpers/gray-matter.ts`)
//! with the code-capable engines disabled: `---js` / `---javascript` fences are rejected instead
//! of evaluated, and the default engine is YAML.

use serde_json::{Map, Value};

use crate::error::{DiscoverError, DiscoverResult};

const OPEN_DELIMITER: &str = "---";
const CLOSE_DELIMITER: &str = "\n---";

/// The parsed document: frontmatter data plus the body content.
#[derive(Clone, Debug, PartialEq)]
pub struct GrayMatterFile {
    pub content: String,
    pub data: Value,
    pub matter: String,
    pub language: String,
    pub is_empty: bool,
}

/// `matter.test(source)`: whether a document opens with the frontmatter delimiter.
pub fn has_frontmatter(source: &str) -> bool {
    strip_bom(source).starts_with(OPEN_DELIMITER)
}

/// `parseFrontmatter(source)` with the safe engine table.
pub fn parse_frontmatter(source: &str) -> DiscoverResult<GrayMatterFile> {
    let input = strip_bom(source);
    let mut file = GrayMatterFile {
        content: input.to_string(),
        data: Value::Object(Map::new()),
        matter: String::new(),
        language: "yaml".to_string(),
        is_empty: false,
    };

    if !input.starts_with(OPEN_DELIMITER) {
        return Ok(file);
    }

    // If the next character after the opening delimiter is a character from the delimiter, then
    // it's not a front-matter delimiter.
    let open_len = OPEN_DELIMITER.len();
    if input[open_len..].starts_with('-') {
        return Ok(file);
    }

    let mut str = &input[open_len..];
    let len = str.len();

    let language = matter_language(str);
    if !language.name.is_empty() {
        file.language = language.name.clone();
        str = &str[language.raw.len()..];
    }

    let close_index = str.find(CLOSE_DELIMITER).unwrap_or(len);
    file.matter = str[..close_index].to_string();

    let block = strip_comment_lines(&file.matter);
    if block.trim().is_empty() {
        file.is_empty = true;
        file.data = Value::Object(Map::new());
    } else {
        file.data = parse_matter(&file.language, &file.matter)?;
    }

    if close_index == len {
        file.content = String::new();
    } else {
        let mut content = &str[close_index + CLOSE_DELIMITER.len()..];
        if let Some(rest) = content.strip_prefix('\r') {
            content = rest;
        }
        if let Some(rest) = content.strip_prefix('\n') {
            content = rest;
        }
        file.content = content.to_string();
    }

    Ok(file)
}

struct MatterLanguage {
    raw: String,
    name: String,
}

fn matter_language(str: &str) -> MatterLanguage {
    let end = str.find(['\r', '\n']).unwrap_or(str.len());
    let raw = &str[..end];
    // Node: `str.slice(0, str.search(/\r?\n/))` — a CRLF search lands on the `\r`.
    MatterLanguage {
        raw: raw.to_string(),
        name: raw.trim().to_string(),
    }
}

fn strip_comment_lines(matter: &str) -> String {
    matter
        .lines()
        .map(|line| {
            let trimmed = line.trim_start();
            if trimmed.starts_with('#') { "" } else { line }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn parse_matter(language: &str, matter: &str) -> DiscoverResult<Value> {
    match language {
        "yaml" | "yml" => {
            let value: serde_yaml::Value = serde_yaml::from_str(matter)
                .map_err(|error| DiscoverError::Markdown(error.to_string()))?;
            Ok(yaml_to_json(value))
        }
        "json" => serde_json::from_str::<Value>(matter)
            .map_err(|error| DiscoverError::Markdown(error.to_string())),
        "javascript" | "js" => Err(DiscoverError::Markdown(
            "JavaScript frontmatter is not supported.".to_string(),
        )),
        other => Err(DiscoverError::Markdown(format!(
            "gray-matter engine \"{other}\" is not registered"
        ))),
    }
}

fn yaml_to_json(value: serde_yaml::Value) -> Value {
    match value {
        serde_yaml::Value::Null => Value::Null,
        serde_yaml::Value::Bool(b) => Value::Bool(b),
        serde_yaml::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::from(i)
            } else if let Some(u) = n.as_u64() {
                Value::from(u)
            } else {
                n.as_f64().map(Value::from).unwrap_or(Value::Null)
            }
        }
        serde_yaml::Value::String(s) => Value::String(s),
        serde_yaml::Value::Sequence(items) => {
            Value::Array(items.into_iter().map(yaml_to_json).collect())
        }
        serde_yaml::Value::Mapping(mapping) => {
            let mut map = Map::new();
            for (key, value) in mapping {
                let key = match key {
                    serde_yaml::Value::String(s) => s,
                    serde_yaml::Value::Null => "null".to_string(),
                    serde_yaml::Value::Bool(b) => b.to_string(),
                    serde_yaml::Value::Number(n) => n.to_string(),
                    other => serde_yaml::to_string(&other)
                        .unwrap_or_default()
                        .trim()
                        .to_string(),
                };
                map.insert(key, yaml_to_json(value));
            }
            Value::Object(map)
        }
        serde_yaml::Value::Tagged(tagged) => yaml_to_json(tagged.value),
    }
}

fn strip_bom(source: &str) -> &str {
    source.strip_prefix('\u{feff}').unwrap_or(source)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_yaml_frontmatter_and_body() {
        let file =
            parse_frontmatter("---\ndescription: Hi\nlicense: MIT\n---\n\n# Body\n").unwrap();
        assert_eq!(file.data, json!({"description": "Hi", "license": "MIT"}));
        assert_eq!(file.content, "\n# Body\n");
        assert!(!file.is_empty);
    }

    #[test]
    fn treats_four_dashes_as_content() {
        let file = parse_frontmatter("----\nnope").unwrap();
        assert_eq!(file.content, "----\nnope");
        assert_eq!(file.data, json!({}));
    }

    #[test]
    fn empty_block_is_empty_data() {
        let file = parse_frontmatter("---\n# only a comment\n---\nbody").unwrap();
        assert!(file.is_empty);
        assert_eq!(file.data, json!({}));
        assert_eq!(file.content, "body");
    }

    #[test]
    fn unclosed_fence_consumes_everything() {
        let file = parse_frontmatter("---\ndescription: x\n").unwrap();
        assert_eq!(file.data, json!({"description": "x"}));
        assert_eq!(file.content, "");
    }

    #[test]
    fn rejects_javascript_engines() {
        let error = parse_frontmatter("---js\n{ a: 1 }\n---\n")
            .unwrap_err()
            .to_string();
        assert_eq!(error, "JavaScript frontmatter is not supported.");
    }

    /// `internal/helpers/gray-matter.test.ts`: "detects a leading frontmatter delimiter".
    #[test]
    fn detects_a_leading_frontmatter_delimiter() {
        assert!(has_frontmatter("---\ntitle: T\n---\n"));
        assert!(!has_frontmatter("no frontmatter"));
    }

    #[test]
    fn handles_crlf() {
        let file = parse_frontmatter("---\r\ncron: \"* * * * *\"\r\n---\r\nBody").unwrap();
        assert_eq!(file.data, json!({"cron": "* * * * *"}));
        assert_eq!(file.content, "Body");
    }
}
