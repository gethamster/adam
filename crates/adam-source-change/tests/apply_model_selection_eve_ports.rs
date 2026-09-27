//! Ports of eve's `source-change/apply-model-selection.test.ts` (13 of the file's 15 cases; the
//! other 2 are eve-only, see below).
//!
//! eve edits `agent.ts` (`defineAgent({ model: … })`); adam edits `agent.rs`
//! (`adam::agent! { model: … }`). Where eve adds `import { chatgpt } from "eve/models/openai"`,
//! adam writes the fully-qualified `adam::models::chatgpt(..)` call (no import to add, and no
//! chance of shadowing a foreign binding); an existing `use adam::models::…` import is reused and
//! removed once the helper is no longer referenced.
//!
//! eve-only (no Rust equivalent): "preserves single-quote style" (Rust string literals have no
//! single-quote form to preserve) and "unwraps satisfies while leaving the annotation" (Rust has no
//! `satisfies` operator).

use adam_source_change::{
    SourceEdit, apply_model_selection_to_source, read_model_selection_from_source,
};

const SCAFFOLD: &str =
    "use adam::prelude::*;\n\nadam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n";

fn applied(edit: SourceEdit) -> (String, String) {
    match edit {
        SourceEdit::Applied {
            from, next_source, ..
        } => (from, next_source),
        SourceEdit::Bail { reason, .. } => panic!("expected applied, got bail: {reason}"),
    }
}

// "switches a Gateway string to chatgpt() and adds its import"
#[test]
fn switches_a_gateway_string_to_chatgpt_and_adds_its_import() {
    let source = "use adam::prelude::*;\n\nadam::agent! {\n    model: \"openai/gpt-5.5\",\n}\n";
    let (_, next) = applied(apply_model_selection_to_source(
        source,
        "chatgpt/gpt-5.6-sol",
    ));
    assert!(
        next.contains("model: adam::models::chatgpt(\"gpt-5.6-sol\")"),
        "{next}"
    );
    assert_eq!(
        read_model_selection_from_source(&next).as_deref(),
        Some("chatgpt/gpt-5.6-sol")
    );
}

// "switches chatgpt() back to a Gateway string and removes its sole import"
#[test]
fn switches_chatgpt_back_to_a_gateway_string_and_removes_its_sole_import() {
    let source = "use adam::prelude::*;\nuse adam::models::chatgpt;\n\nadam::agent! {\n    model: chatgpt(\"gpt-5.6-sol\"),\n}\n";
    let (_, next) = applied(apply_model_selection_to_source(
        source,
        "anthropic/claude-sonnet-5",
    ));
    assert!(!next.contains("adam::models"), "{next}");
    assert!(
        next.contains("model: \"anthropic/claude-sonnet-5\""),
        "{next}"
    );
}

// "switches the documented no-argument chatgpt() call back to Gateway"
#[test]
fn switches_the_documented_no_argument_chatgpt_call_back_to_gateway() {
    let source =
        "use adam::prelude::*;\nuse adam::models::chatgpt;\n\nadam::agent! { model: chatgpt() }\n";
    let (from, next) = applied(apply_model_selection_to_source(source, "openai/gpt-5.5"));
    assert_eq!(from, "chatgpt/gpt-5.6-luna-fast");
    assert!(!next.contains("adam::models"), "{next}");
    assert!(next.contains("model: \"openai/gpt-5.5\""), "{next}");
}

// "normalizes an openai-prefixed chatgpt() argument when changing models"
#[test]
fn normalizes_an_openai_prefixed_chatgpt_argument_when_changing_models() {
    let source =
        "use adam::models::chatgpt;\nadam::agent! { model: chatgpt(\"openai/gpt-5.5\") }\n";
    let (from, next) = applied(apply_model_selection_to_source(
        source,
        "chatgpt/gpt-5.6-sol",
    ));
    assert_eq!(from, "chatgpt/gpt-5.5");
    assert!(next.contains("model: chatgpt(\"gpt-5.6-sol\")"), "{next}");
}

// "preserves other imports from eve/models/openai"
#[test]
fn preserves_other_imports_from_eve_models_openai() {
    let source = "use adam::prelude::*;\nuse adam::models::{chatgpt, other};\nadam::agent! { model: chatgpt(\"gpt-5.6-sol\") }\n";
    let (_, next) = applied(apply_model_selection_to_source(source, "openai/gpt-5.5"));
    assert!(next.contains("use adam::models::other;"), "{next}");
    assert!(!next.contains("chatgpt"), "{next}");
}

// "keeps the chatgpt import when another call still uses it"
#[test]
fn keeps_the_chatgpt_import_when_another_call_still_uses_it() {
    let source = "use adam::models::chatgpt;\nfn fallback() -> adam::Model { chatgpt(\"gpt-5.5\") }\nadam::agent! { model: chatgpt() }\n";
    let (_, next) = applied(apply_model_selection_to_source(source, "openai/gpt-5.5"));
    assert!(next.contains("use adam::models::chatgpt;"), "{next}");
    assert!(next.contains("model: \"openai/gpt-5.5\""), "{next}");
}

// "rewrites Gateway strings without changing surrounding source"
#[test]
fn rewrites_gateway_strings_without_changing_surrounding_source() {
    let (_, next) = applied(apply_model_selection_to_source(
        SCAFFOLD,
        "anthropic/claude-opus-4.6",
    ));
    assert_eq!(
        next,
        SCAFFOLD.replace("anthropic/claude-sonnet-5", "anthropic/claude-opus-4.6")
    );
}

// "is a no-op when the Gateway value is unchanged"
#[test]
fn is_a_no_op_when_the_gateway_value_is_unchanged() {
    let (_, next) = applied(apply_model_selection_to_source(
        SCAFFOLD,
        "anthropic/claude-sonnet-5",
    ));
    assert_eq!(next, SCAFFOLD);
}

// "bails rather than rewriting a non-static model"
#[test]
fn bails_rather_than_rewriting_a_non_static_model() {
    for source in [
        "adam::agent! { model: std::env::var(\"MODEL\").unwrap_or(\"a/b\".into()) }\n",
        "adam::agent! { model: format!(\"a/{}\", x) }\n",
        "adam::agent! { model: define_dynamic(events) }\n",
        "adam::agent! { instructions: \"hello\" }\n",
        "pub const X: u32 = 1;\n",
    ] {
        assert!(
            matches!(
                apply_model_selection_to_source(source, "c/d"),
                SourceEdit::Bail { .. }
            ),
            "{source}"
        );
    }
}

// "switches a Gateway string to %s and back safely"
#[test]
fn switches_a_gateway_string_to_a_provider_helper_and_back_safely() {
    for (selection, helper) in [
        ("openai-api/gpt-5.6-luna-fast", "openai"),
        ("anthropic-api/claude-sonnet-5", "anthropic"),
    ] {
        let source =
            "use adam::prelude::*;\nadam::agent! { model: \"openai/gpt-5.6-luna-fast\" }\n";
        let (_, next) = applied(apply_model_selection_to_source(source, selection));
        assert!(next.contains(&format!("adam::models::{helper}(")), "{next}");
        let (_, back) = applied(apply_model_selection_to_source(
            &next,
            "anthropic/claude-sonnet-5",
        ));
        assert!(!back.contains(&format!("adam::models::{helper}")), "{back}");
        assert!(
            back.contains("model: \"anthropic/claude-sonnet-5\""),
            "{back}"
        );
    }
}

// "refuses to shadow a custom provider import": adam never introduces a bare binding, so the
// foreign `openai` import is left alone and the helper is called by its qualified path.
#[test]
fn refuses_to_shadow_a_custom_provider_import() {
    let source = "use ai_sdk::openai;\nadam::agent! { model: \"anthropic/claude-sonnet-5\" }\n";
    let (_, next) = applied(apply_model_selection_to_source(
        source,
        "openai-api/gpt-5.6-luna-fast",
    ));
    assert!(next.starts_with("use ai_sdk::openai;\n"), "{next}");
    assert!(
        next.contains("model: adam::models::openai(\"gpt-5.6-luna-fast\")"),
        "{next}"
    );
}

// "does not recognize a commented import as an eve helper"
#[test]
fn does_not_recognize_a_commented_import_as_an_eve_helper() {
    let source = "// use adam::models::openai;\nuse custom::openai;\nadam::agent! { model: openai(\"example\") }\n";
    assert!(matches!(
        apply_model_selection_to_source(source, "anthropic/claude-sonnet-5"),
        SourceEdit::Bail { .. }
    ));
}

// "distinguishes eve's %s helper from a foreign provider import"
#[test]
fn distinguishes_eves_helper_from_a_foreign_provider_import() {
    for helper in ["openai", "anthropic"] {
        let config = format!("adam::agent! {{ model: {helper}(\"custom-model\") }}");
        assert_eq!(
            read_model_selection_from_source(&format!("use adam::models::{helper}; {config}")),
            Some(format!("{helper}-api/custom-model"))
        );
        assert_eq!(
            read_model_selection_from_source(&format!("use ai_sdk::{helper}; {config}")),
            None
        );
    }
}
