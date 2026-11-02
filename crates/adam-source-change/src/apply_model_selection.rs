//! Rewrites between a gateway string model and an adam-owned model helper
//! (`source-change/apply-model-selection.ts`).

use adam_definitions::agent::{ModelHelper, parse_model_helper};
use syn::{Expr, Item, UseTree};

use crate::agent_config_ast::{ConfigValue, ParsedAgentConfig, line_at, parse_agent_config};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceEdit {
    Applied {
        from: String,
        to: String,
        next_source: String,
    },
    Bail {
        reason: String,
        line: usize,
    },
}

fn helper_by_name(name: &str) -> Option<ModelHelper> {
    ModelHelper::ALL
        .into_iter()
        .find(|helper| helper.name() == name)
}

/// The helper a `use adam::models::…` import binds to `local`, if any.
fn imported_helper(file: &syn::File, local: &str) -> Option<ModelHelper> {
    fn walk(tree: &UseTree, path: &mut Vec<String>, local: &str, found: &mut Option<ModelHelper>) {
        match tree {
            UseTree::Path(use_path) => {
                path.push(use_path.ident.to_string());
                walk(&use_path.tree, path, local, found);
                path.pop();
            }
            UseTree::Name(name) => {
                if name.ident == local && is_models_path(path) {
                    *found = helper_by_name(local);
                }
            }
            UseTree::Rename(rename) => {
                if rename.rename == local && is_models_path(path) {
                    *found = helper_by_name(&rename.ident.to_string());
                }
            }
            UseTree::Group(group) => {
                for item in &group.items {
                    walk(item, path, local, found);
                }
            }
            UseTree::Glob(_) => {}
        }
    }
    fn is_models_path(path: &[String]) -> bool {
        let joined = path.join("::");
        joined == "adam::models"
            || joined.ends_with("::adam::models")
            || joined == "adam::models::anthropic"
            || joined == "adam::models::openai"
            || joined == "adam::models::openrouter"
            || joined == "adam::models::tuara"
    }
    let mut found = None;
    for item in &file.items {
        if let Item::Use(item) = item {
            let mut path = Vec::new();
            walk(&item.tree, &mut path, local, &mut found);
            if found.is_some() {
                break;
            }
        }
    }
    found
}

/// The helper named by a callee path: bare `anthropic` (imported) or `adam::models::anthropic`.
fn callee_helper(file: &syn::File, callee: &Expr) -> Option<ModelHelper> {
    let Expr::Path(path) = callee else {
        return None;
    };
    let segments: Vec<String> = path
        .path
        .segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect();
    match segments.as_slice() {
        [single] => imported_helper(file, single),
        [.., models, name]
            if models == "models"
                || models == "openai"
                || models == "anthropic"
                || models == "openrouter"
                || models == "tuara" =>
        {
            let joined = segments.join("::");
            if joined.contains("adam::models") {
                helper_by_name(name)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// The selection string for a parsed model value, when it is one the editor can rewrite.
fn current_selection(parsed: &ParsedAgentConfig, value: &ConfigValue) -> Option<String> {
    match value {
        ConfigValue::Str { value, .. } => Some(value.clone()),
        ConfigValue::Expr { expr, .. } => {
            let Expr::Call(call) = &**expr else {
                return None;
            };
            let helper = callee_helper(&parsed.file, &call.func)?;
            let spec = helper.info();
            if call.args.len() > 1 {
                return None;
            }
            let Some(argument) = call.args.first() else {
                return Some(format!("{}{}", spec.prefix, spec.default_model));
            };
            let Expr::Lit(lit) = argument else {
                return None;
            };
            let syn::Lit::Str(text) = &lit.lit else {
                return None;
            };
            let strip = match helper {
                ModelHelper::Chatgpt => "openai/",
                ModelHelper::Openai => "openai/",
                ModelHelper::Anthropic => "anthropic/",
                ModelHelper::Openrouter | ModelHelper::Tuara => "",
            };
            let id = text.value();
            let id = id.trim();
            let id = id.strip_prefix(strip).unwrap_or(id);
            if id.is_empty()
                || id.chars().any(char::is_whitespace)
                || id.split('/').any(str::is_empty)
                || (id.contains('/')
                    && !matches!(helper, ModelHelper::Openrouter | ModelHelper::Tuara))
            {
                return None;
            }
            Some(format!("{}{id}", spec.prefix))
        }
        ConfigValue::Object(_) => None,
    }
}

/// Reads only model expressions the source editor can safely rewrite.
pub fn read_model_selection_from_source(source: &str) -> Option<String> {
    let parsed = parse_agent_config(source).ok()?;
    let entry = parsed.object.find("model").ok()??;
    current_selection(&parsed, &entry.value)
}

fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

/// True when `name` appears as an identifier anywhere outside `use` items.
fn identifier_used(file: &syn::File, name: &str) -> bool {
    struct Finder<'a> {
        name: &'a str,
        found: bool,
    }
    impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
        fn visit_item_use(&mut self, _item: &'ast syn::ItemUse) {}
        fn visit_ident(&mut self, ident: &'ast syn::Ident) {
            if ident == self.name {
                self.found = true;
            }
        }
    }
    let mut finder = Finder { name, found: false };
    syn::visit::Visit::visit_file(&mut finder, file);
    finder.found
}

/// Removes `helper` from a `use adam::models::{..}` import, dropping the item when empty.
fn remove_helper_import(source: &str, file: &syn::File, helper: ModelHelper) -> Option<String> {
    let name = helper.name();
    for item in &file.items {
        let Item::Use(item) = item else {
            continue;
        };
        let range = syn::spanned::Spanned::span(item).byte_range();
        let text = &source[range.clone()];
        if !text.contains("adam::models") || !text.contains(name) {
            continue;
        }
        // `use adam::models::anthropic;` → drop the whole item (plus its trailing newline).
        let single = format!("use adam::models::{name};");
        if text.trim() == single {
            let mut end = range.end;
            if source[end..].starts_with('\n') {
                end += 1;
            }
            return Some(format!("{}{}", &source[..range.start], &source[end..]));
        }
        // `use adam::models::{anthropic, openai};` → drop one name.
        if let (Some(open), Some(close)) = (text.find('{'), text.rfind('}')) {
            let names: Vec<&str> = text[open + 1..close]
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .collect();
            let remaining: Vec<&str> = names.iter().copied().filter(|item| *item != name).collect();
            if remaining.len() == names.len() {
                continue;
            }
            let replacement = if remaining.is_empty() {
                String::new()
            } else if remaining.len() == 1 {
                format!("use adam::models::{};", remaining[0])
            } else {
                format!("use adam::models::{{{}}};", remaining.join(", "))
            };
            let mut end = range.end;
            if replacement.is_empty() && source[end..].starts_with('\n') {
                end += 1;
            }
            return Some(format!(
                "{}{replacement}{}",
                &source[..range.start],
                &source[end..]
            ));
        }
    }
    None
}

/// Rewrites between a gateway string model and an adam-owned model helper.
pub fn apply_model_selection_to_source(source: &str, selection: &str) -> SourceEdit {
    let parsed = match parse_agent_config(source) {
        Ok(parsed) => parsed,
        Err(error) => {
            return SourceEdit::Bail {
                reason: error.reason,
                line: error.line,
            };
        }
    };
    let entry = match parsed.object.find("model") {
        Ok(Some(entry)) => entry,
        Ok(None) => {
            return SourceEdit::Bail {
                reason: "`model` is absent or cannot be edited safely".into(),
                line: line_at(source, parsed.object.range.start),
            };
        }
        Err(reason) => {
            return SourceEdit::Bail {
                reason,
                line: line_at(source, parsed.object.range.start),
            };
        }
    };
    let value_range = entry.value.range();
    let Some(current) = current_selection(&parsed, &entry.value) else {
        return SourceEdit::Bail {
            reason: "`model` is neither a string literal nor an adam model helper".into(),
            line: line_at(source, value_range.start),
        };
    };
    let helper_selection = parse_model_helper(selection);
    let previous_helper = parse_model_helper(&current).map(|(helper, _)| helper);
    let replacement = match helper_selection {
        Some((helper, id)) => {
            let name = helper.name();
            let imported = imported_helper(&parsed.file, name).is_some();
            if imported {
                format!("{name}(\"{}\")", escape(id))
            } else {
                format!("adam::models::{name}(\"{}\")", escape(id))
            }
        }
        None => format!("\"{}\"", escape(selection)),
    };
    let mut next_source = format!(
        "{}{replacement}{}",
        &source[..value_range.start],
        &source[value_range.end..]
    );
    if let Some(previous) = previous_helper
        && helper_selection.map(|(helper, _)| helper) != Some(previous)
        && let Ok(next_file) = syn::parse_file(&next_source)
        && !identifier_used(&next_file, previous.name())
        && let Some(without_import) = remove_helper_import(&next_source, &next_file, previous)
        && syn::parse_file(&without_import).is_ok()
    {
        next_source = without_import;
    }
    SourceEdit::Applied {
        from: current,
        to: selection.to_string(),
        next_source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn router_selections_preserve_namespaced_model_ids() {
        for provider in ["openrouter", "tuara"] {
            let selection = format!("{provider}/openai/gpt-oss-120b");
            let source = "adam::agent! { model: \"openai/gpt-5.5\" }";
            let SourceEdit::Applied { next_source, .. } =
                apply_model_selection_to_source(source, &selection)
            else {
                panic!("router selection should be editable");
            };
            assert!(next_source.contains(&format!(
                "adam::models::{provider}(\"openai/gpt-oss-120b\")"
            )));
            assert_eq!(
                read_model_selection_from_source(&next_source),
                Some(selection.clone())
            );
            let imported = format!(
                "use adam::models::{provider}::{provider};\nadam::agent! {{ model: {provider}(\"openai/gpt-oss-120b\") }}"
            );
            assert_eq!(read_model_selection_from_source(&imported), Some(selection));
        }
    }

    #[test]
    fn reads_selections() {
        assert_eq!(
            read_model_selection_from_source(
                "adam::agent! { model: \"anthropic/claude-sonnet-5\" }"
            )
            .as_deref(),
            Some("anthropic/claude-sonnet-5")
        );
        assert_eq!(
            read_model_selection_from_source("use adam::models::anthropic;\nadam::agent! { model: anthropic(\"claude-opus-4.7\") }").as_deref(),
            Some("anthropic-api/claude-opus-4.7")
        );
        assert_eq!(
            read_model_selection_from_source(
                "adam::agent! { model: adam::models::chatgpt(\"gpt-5.6\") }"
            )
            .as_deref(),
            Some("chatgpt/gpt-5.6")
        );
        assert_eq!(
            read_model_selection_from_source(
                "adam::agent! { model: adam::models::openai(\"openai/gpt-5.6\") }"
            )
            .as_deref(),
            Some("openai-api/gpt-5.6")
        );
        // A bare call without an import is not an adam helper.
        assert_eq!(
            read_model_selection_from_source("adam::agent! { model: anthropic(\"x\") }"),
            None
        );
        assert_eq!(
            read_model_selection_from_source("adam::agent! { model: pick() }"),
            None
        );
    }

    #[test]
    fn rewrites_string_to_helper_and_back() {
        let source = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";
        let edit = apply_model_selection_to_source(source, "anthropic-api/claude-sonnet-5");
        let SourceEdit::Applied {
            from,
            to,
            next_source,
        } = edit
        else {
            panic!()
        };
        assert_eq!(from, "anthropic/claude-sonnet-5");
        assert_eq!(to, "anthropic-api/claude-sonnet-5");
        assert_eq!(
            next_source,
            "adam::agent! {\n    model: adam::models::anthropic(\"claude-sonnet-5\"),\n}\n"
        );
        let edit = apply_model_selection_to_source(&next_source, "openai/gpt-5.6");
        let SourceEdit::Applied { next_source, .. } = edit else {
            panic!()
        };
        assert_eq!(
            next_source,
            "adam::agent! {\n    model: \"openai/gpt-5.6\",\n}\n"
        );
    }

    #[test]
    fn keeps_imports_when_bound_and_removes_stale_ones() {
        let source = "use adam::models::anthropic;\n\nadam::agent! {\n    model: anthropic(\"claude-sonnet-5\"),\n}\n";
        let edit = apply_model_selection_to_source(source, "anthropic-api/claude-opus-4.7");
        let SourceEdit::Applied { next_source, .. } = edit else {
            panic!()
        };
        assert_eq!(
            next_source,
            "use adam::models::anthropic;\n\nadam::agent! {\n    model: anthropic(\"claude-opus-4.7\"),\n}\n"
        );
        let edit = apply_model_selection_to_source(source, "chatgpt/gpt-5.6");
        let SourceEdit::Applied { next_source, .. } = edit else {
            panic!()
        };
        assert_eq!(
            next_source,
            "\nadam::agent! {\n    model: adam::models::chatgpt(\"gpt-5.6\"),\n}\n"
        );
    }

    #[test]
    fn bails_on_computed_models() {
        let edit =
            apply_model_selection_to_source("adam::agent! { model: pick() }", "openai/gpt-5.6");
        assert!(matches!(edit, SourceEdit::Bail { reason, .. } if reason.contains("neither")));
        let edit =
            apply_model_selection_to_source("adam::agent! { tool: false }", "openai/gpt-5.6");
        assert!(matches!(edit, SourceEdit::Bail { reason, .. } if reason.contains("absent")));
    }
}
