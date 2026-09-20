//! Safely applies one literal string leaf below `adam::agent! { .. }`
//! (`source-change/agent-config-string-path.ts`).

use crate::agent_config_ast::{
    ConfigEntry, ConfigObject, ConfigValue, line_at, parse_agent_config,
};

#[derive(Clone)]
pub enum AgentConfigStringPathPatch {
    Set {
        value: String,
    },
    Remove {
        /// Only remove when the current value satisfies the predicate.
        removable: Option<fn(&str) -> bool>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentConfigStringPathEdit {
    Applied { next_source: String },
    Bail { reason: String, line: usize },
}

fn bail(reason: impl Into<String>, line: usize) -> AgentConfigStringPathEdit {
    AgentConfigStringPathEdit::Bail {
        reason: reason.into(),
        line,
    }
}

fn escape(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

fn quoted(value: &str) -> String {
    format!("\"{}\"", escape(value))
}

fn nested_object_source(path: &[&str], value: &str) -> String {
    let mut result = quoted(value);
    for key in path.iter().rev() {
        result = format!("{{ {key}: {result} }}");
    }
    result
}

/// Inserts `key: value_source` as the last entry of `object`, matching the object's layout.
pub(crate) fn insert_property(
    source: &str,
    object: &ConfigObject,
    key: &str,
    value_source: &str,
) -> String {
    let close_brace = object.range.end - 1;
    let Some(last) = object.entries.last() else {
        return format!(
            "{} {key}: {value_source} {}",
            &source[..close_brace],
            &source[close_brace..]
        );
    };
    let closing_line_start = source[..close_brace]
        .rfind('\n')
        .map(|i| i + 1)
        .unwrap_or(0);
    if closing_line_start > object.range.start {
        let close_indent = &source[closing_line_start..close_brace];
        let property_indent = format!("{close_indent}    ");
        let gap = &source[last.range.end..closing_line_start];
        let has_comma = gap.contains(',');
        let mut next = source.to_string();
        if !has_comma {
            next.insert(last.range.end, ',');
        }
        let adjusted_line_start = closing_line_start + usize::from(!has_comma);
        return format!(
            "{}{property_indent}{key}: {value_source},\n{}",
            &next[..adjusted_line_start],
            &next[adjusted_line_start..]
        );
    }
    let gap = &source[last.range.end..close_brace];
    let separator = if gap.contains(',') { " " } else { ", " };
    format!(
        "{}{separator}{key}: {value_source}{}",
        &source[..close_brace],
        &source[close_brace..]
    )
}

/// Removes `property` from `object`, keeping the surrounding layout valid.
pub(crate) fn remove_property(
    source: &str,
    object: &ConfigObject,
    property: &ConfigEntry,
) -> String {
    let index = object
        .entries
        .iter()
        .position(|entry| entry.range == property.range)
        .unwrap_or(0);
    let previous = index.checked_sub(1).and_then(|i| object.entries.get(i));
    let next = object.entries.get(index + 1);
    if let Some(next) = next {
        return format!(
            "{}{}",
            &source[..property.range.start],
            &source[next.range.start..]
        );
    }
    if let Some(previous) = previous {
        return format!(
            "{}{}",
            &source[..previous.range.end],
            &source[property.range.end..]
        );
    }
    format!(
        "{}{}",
        &source[..object.range.start + 1],
        &source[object.range.end - 1..]
    )
}

fn find_property<'a>(
    object: &'a ConfigObject,
    key: &str,
) -> Result<Option<&'a ConfigEntry>, String> {
    object.find(key)
}

/// Safely applies one literal string leaf below `adam::agent! { .. }`.
pub fn apply_agent_config_string_path(
    source: &str,
    path: &[&str],
    patch: &AgentConfigStringPathPatch,
) -> AgentConfigStringPathEdit {
    assert!(!path.is_empty(), "path must have at least one key");
    let parsed = match parse_agent_config(source) {
        Ok(parsed) => parsed,
        Err(error) => return bail(error.reason, error.line),
    };
    let mut objects: Vec<&ConfigObject> = vec![&parsed.object];
    let mut path_properties: Vec<&ConfigEntry> = Vec::new();
    let mut object = &parsed.object;
    for (index, key) in path[..path.len() - 1].iter().enumerate() {
        let found = match find_property(object, key) {
            Ok(found) => found,
            Err(reason) => return bail(reason, line_at(source, object.range.start)),
        };
        let Some(property) = found else {
            return match patch {
                AgentConfigStringPathPatch::Remove { .. } => AgentConfigStringPathEdit::Applied {
                    next_source: source.to_string(),
                },
                AgentConfigStringPathPatch::Set { value } => AgentConfigStringPathEdit::Applied {
                    next_source: insert_property(
                        source,
                        object,
                        key,
                        &nested_object_source(&path[index + 1..], value),
                    ),
                },
            };
        };
        let ConfigValue::Object(inner) = &property.value else {
            return bail(
                format!("`{key}` is not an object literal that adam can edit safely"),
                line_at(source, property.range.start),
            );
        };
        path_properties.push(property);
        objects.push(inner);
        object = inner;
    }
    let leaf = path[path.len() - 1];
    let found = match find_property(object, leaf) {
        Ok(found) => found,
        Err(reason) => return bail(reason, line_at(source, object.range.start)),
    };
    let Some(property) = found else {
        return match patch {
            AgentConfigStringPathPatch::Remove { .. } => AgentConfigStringPathEdit::Applied {
                next_source: source.to_string(),
            },
            AgentConfigStringPathPatch::Set { value } => AgentConfigStringPathEdit::Applied {
                next_source: insert_property(source, object, leaf, &quoted(value)),
            },
        };
    };
    let ConfigValue::Str {
        value: current,
        range,
    } = &property.value
    else {
        return bail(
            format!(
                "`{}` is not a string literal that adam can edit safely",
                path.join(".")
            ),
            line_at(source, property.range.start),
        );
    };
    match patch {
        AgentConfigStringPathPatch::Set { value } => {
            if current == value {
                return AgentConfigStringPathEdit::Applied {
                    next_source: source.to_string(),
                };
            }
            AgentConfigStringPathEdit::Applied {
                next_source: format!(
                    "{}{}{}",
                    &source[..range.start],
                    quoted(value),
                    &source[range.end..]
                ),
            }
        }
        AgentConfigStringPathPatch::Remove { removable } => {
            if let Some(removable) = removable
                && !removable(current)
            {
                return bail(
                    format!(
                        "`{}` has the custom value {}",
                        path.join("."),
                        quoted(current)
                    ),
                    line_at(source, property.range.start),
                );
            }
            let mut removal_property = property;
            let mut containing = object;
            for index in (1..objects.len()).rev() {
                if containing.entries.len() != 1 {
                    break;
                }
                removal_property = path_properties[index - 1];
                containing = objects[index - 1];
            }
            AgentConfigStringPathEdit::Applied {
                next_source: remove_property(source, containing, removal_property),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n    reasoning: \"medium\",\n}\n";

    fn set(value: &str) -> AgentConfigStringPathPatch {
        AgentConfigStringPathPatch::Set {
            value: value.to_string(),
        }
    }

    #[test]
    fn sets_existing_leaf() {
        let edit = apply_agent_config_string_path(SOURCE, &["reasoning"], &set("high"));
        assert_eq!(
            edit,
            AgentConfigStringPathEdit::Applied {
                next_source: SOURCE.replace("\"medium\"", "\"high\"")
            }
        );
    }

    #[test]
    fn inserts_missing_leaf_and_nested_objects() {
        let source = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";
        let edit = apply_agent_config_string_path(source, &["reasoning"], &set("low"));
        assert_eq!(
            edit,
            AgentConfigStringPathEdit::Applied {
                next_source: "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n    reasoning: \"low\",\n}\n".into()
            }
        );
        let edit = apply_agent_config_string_path(
            source,
            &[
                "model_options",
                "provider_options",
                "gateway",
                "service_tier",
            ],
            &set("priority"),
        );
        let AgentConfigStringPathEdit::Applied { next_source } = edit else {
            panic!()
        };
        assert!(next_source.contains(
            "    model_options: { provider_options: { gateway: { service_tier: \"priority\" } } },\n"
        ));
        assert!(check_source(&next_source));
    }

    fn check_source(source: &str) -> bool {
        crate::check_agent_config_source(source).is_none()
    }

    #[test]
    fn removes_leaf_and_collapses_empty_parents() {
        let source = "adam::agent! {\n    model: \"x\",\n    model_options: { provider_options: { gateway: { service_tier: \"priority\" } } },\n}\n";
        let edit = apply_agent_config_string_path(
            source,
            &[
                "model_options",
                "provider_options",
                "gateway",
                "service_tier",
            ],
            &AgentConfigStringPathPatch::Remove {
                removable: Some(|value| value == "priority"),
            },
        );
        assert_eq!(
            edit,
            AgentConfigStringPathEdit::Applied {
                next_source: "adam::agent! {\n    model: \"x\",\n}\n".into()
            }
        );
        let custom = source.replace("priority", "flex");
        let edit = apply_agent_config_string_path(
            &custom,
            &[
                "model_options",
                "provider_options",
                "gateway",
                "service_tier",
            ],
            &AgentConfigStringPathPatch::Remove {
                removable: Some(|value| value == "priority"),
            },
        );
        assert!(
            matches!(edit, AgentConfigStringPathEdit::Bail { reason, .. } if reason.contains("custom value"))
        );
    }

    #[test]
    fn removes_sole_and_middle_properties() {
        let source = "adam::agent! { model: \"x\", reasoning: \"low\", tool: false }\n";
        let edit = apply_agent_config_string_path(
            source,
            &["reasoning"],
            &AgentConfigStringPathPatch::Remove { removable: None },
        );
        assert_eq!(
            edit,
            AgentConfigStringPathEdit::Applied {
                next_source: "adam::agent! { model: \"x\", tool: false }\n".into()
            }
        );
        let sole = "adam::agent! { reasoning: \"low\" }\n";
        let edit = apply_agent_config_string_path(
            sole,
            &["reasoning"],
            &AgentConfigStringPathPatch::Remove { removable: None },
        );
        assert_eq!(
            edit,
            AgentConfigStringPathEdit::Applied {
                next_source: "adam::agent! {}\n".into()
            }
        );
    }

    #[test]
    fn bails_on_non_literals() {
        let source = "adam::agent! { model: \"x\", reasoning: effort() }\n";
        let edit = apply_agent_config_string_path(source, &["reasoning"], &set("low"));
        assert!(matches!(
            edit,
            AgentConfigStringPathEdit::Bail { line: 1, .. }
        ));
    }
}
