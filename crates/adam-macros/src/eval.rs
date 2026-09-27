//! The eval-authoring macros: `#[adam::eval]` and `adam::eval_config!`.
//!
//! eve authors an eval file as `export default defineEval({ tags, description, test(t) })`.
//! Rust has no default export, so the eval is an `async fn` carrying the same options as
//! attribute arguments; the expansion builds an `adam_evals::EvalInput` from them and submits
//! it into the `inventory` registry that `adam_build::evals()` links (`evals/define-eval.ts`,
//! `define-eval-config.ts`).

use proc_macro2::TokenStream;
use quote::quote;
use syn::{Expr, ItemFn, ReturnType};

use crate::config::{ConfigObject, ConfigValue, parse_config};

/// The keys `#[adam::eval(..)]` accepts, mirroring eve's `EveEvalInputFields`.
const EVAL_KEYS: &[&str] = &[
    "description",
    "tags",
    "timeout_ms",
    "metadata",
    "judge",
    "reporters",
];

/// The keys `adam::eval_config!` accepts, mirroring eve's `EveEvalConfigInput`.
const EVAL_CONFIG_KEYS: &[&str] = &[
    "judge",
    "reporters",
    "max_concurrency",
    "timeout_ms",
    "setup",
    "teardown",
];

/// The keys a `judge = { .. }` block accepts.
const JUDGE_KEYS: &[&str] = &["model", "model_options"];

/// Keys eve removed from `defineEval`, with the guidance it prints.
const LEGACY_KEYS: &[(&str, &str)] = &[
    (
        "id",
        "eval identity is derived from the file path under evals/",
    ),
    (
        "name",
        "eval identity is derived from the file path under evals/",
    ),
    (
        "input",
        "send the prompt inside the function body: `t.send(..).await?`",
    ),
    (
        "run",
        "the annotated function is the test; there is no `run`",
    ),
    (
        "checks",
        "assert inline in the body (e.g. `t.succeeded()`, `t.called_tool(..)`)",
    ),
    (
        "scores",
        "use soft assertions in the body: `t.check(..).at_least(n)` or `t.judge(..)`",
    ),
    (
        "expected",
        "pass the reference value to the assertion (e.g. `t.check(turn.message, includes(value))`)",
    ),
    (
        "thresholds",
        "put the threshold on the assertion: `.at_least(n)`",
    ),
    (
        "parse_output",
        "read the value you want in the body and assert on it directly",
    ),
    ("model", "rename `model` to `judge = { model }`"),
    (
        "model_options",
        "move it under `judge = { model, model_options }`",
    ),
    (
        "cases",
        "each `#[adam::eval]` function is one case; declare several in a file for datasets",
    ),
    (
        "requires",
        "point real-model evals at credentialed targets directly; dev-only routes are enforced from the live target",
    ),
];

pub fn expand_eval(attr: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let function: ItemFn = syn::parse2(item)?;
    let config = parse_config(attr)?;
    reject_legacy_keys(&config)?;
    config.reject_unknown(EVAL_KEYS, "eval")?;

    let name = &function.sig.ident;
    let name_text = name.to_string();
    if function.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &function.sig,
            "an eval function must be `async fn`; it receives the eval context and drives the agent",
        ));
    }
    if function.sig.inputs.len() != 1 {
        return Err(syn::Error::new_spanned(
            &function.sig,
            "an eval function takes exactly one argument: the `adam_evals::EvalContext`",
        ));
    }
    if matches!(function.sig.output, ReturnType::Default) {
        return Err(syn::Error::new_spanned(
            &function.sig,
            "an eval function returns `Result<(), adam_evals::EvalAbort>` so `?` can abort it",
        ));
    }

    let description = match config.get("description") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(::std::string::String::from(#expr)))
        }
    };
    let tags = match config.get("tags") {
        None => quote!(::std::vec::Vec::new()),
        Some(value) => {
            let entries = array_entries(value)?;
            quote!(::std::vec![#(::std::string::String::from(#entries)),*])
        }
    };
    let timeout_ms = match config.get("timeout_ms") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    let metadata = match config.get("metadata") {
        None => quote!(::std::default::Default::default()),
        Some(value) => {
            let expr = value.expr()?;
            quote!(#expr)
        }
    };
    let judge = judge_tokens(config.get("judge"))?;
    let reporters = match config.get("reporters") {
        None => quote!(::std::vec::Vec::new()),
        Some(value) => {
            let entries = array_entries(value)?;
            quote!(::std::vec![#(#entries),*])
        }
    };

    // The registration lives in an anonymous const so several evals can share one file without
    // their generated items colliding.
    Ok(quote! {
        #function

        const _: () = {
            fn __adam_eval_input() -> ::adam_evals::EvalInput {
                let mut input = ::adam_evals::EvalInput::new(::std::sync::Arc::new(
                    |__adam_eval_context| ::std::boxed::Box::pin(#name(__adam_eval_context)),
                ));
                input.description = #description;
                input.tags = #tags;
                input.timeout_ms = #timeout_ms;
                input.metadata = #metadata;
                input.judge = #judge;
                input.reporters = #reporters;
                input
            }

            ::adam_evals::inventory::submit! {
                ::adam_evals::RegisteredEval {
                    file: ::std::file!(),
                    name: #name_text,
                    build: __adam_eval_input,
                }
            }
        };
    })
}

pub fn expand_eval_config(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    config.reject_unknown(EVAL_CONFIG_KEYS, "eval config")?;

    let judge = judge_tokens(config.get("judge"))?;
    let reporters = match config.get("reporters") {
        None => quote!(::std::vec::Vec::new()),
        Some(value) => {
            let entries = array_entries(value)?;
            quote!(::std::vec![#(#entries),*])
        }
    };
    let max_concurrency = match config.get("max_concurrency") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    let timeout_ms = match config.get("timeout_ms") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    let setup = match config.get("setup") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(::adam_evals::eval_setup(#expr)))
        }
    };
    let teardown = match config.get("teardown") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(::adam_evals::eval_teardown(#expr)))
        }
    };

    Ok(quote! {
        /// The run-wide eval configuration, linked by `adam_build::evals()`.
        pub fn __adam_eval_config() -> ::adam_evals::EvalConfig {
            let input = ::adam_evals::EvalConfigInput {
                judge: #judge,
                reporters: #reporters,
                max_concurrency: #max_concurrency,
                timeout_ms: #timeout_ms,
                setup: #setup,
                teardown: #teardown,
            };
            ::adam_evals::define_eval_config(input)
                .unwrap_or_else(|error| ::std::panic!("{}", error))
        }
    })
}

fn judge_tokens(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    let Some(value) = value else {
        return Ok(quote!(::std::option::Option::None));
    };
    let object = match value {
        ConfigValue::Object(object) => object,
        ConfigValue::Expr(expr) => {
            // `judge: <expr>` passes an `EvalJudgeConfig` through verbatim.
            return Ok(quote!(::std::option::Option::Some(#expr)));
        }
    };
    object.reject_unknown(JUDGE_KEYS, "eval judge")?;
    let model = match object.get("model") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    let model_options = match object.get("model_options") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    Ok(quote! {
        ::std::option::Option::Some(::adam_evals::EvalJudgeConfig {
            model: #model,
            model_options: #model_options,
        })
    })
}

/// Reads `[a, b, c]` as its element expressions.
fn array_entries(value: &ConfigValue) -> syn::Result<Vec<Expr>> {
    match value.expr()? {
        Expr::Array(array) => Ok(array.elems.iter().cloned().collect()),
        other => Err(syn::Error::new_spanned(
            other,
            "expected an array literal here, e.g. `[\"smoke\", \"weather\"]`",
        )),
    }
}

fn reject_legacy_keys(config: &ConfigObject) -> syn::Result<()> {
    for entry in &config.entries {
        if let Some((_, guidance)) = LEGACY_KEYS
            .iter()
            .find(|(key, _)| *key == entry.key.as_str())
        {
            return Err(syn::Error::new(
                entry.key_span,
                format!("eval `{}` is no longer supported; {guidance}", entry.key),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::quote;

    fn eval_fn() -> TokenStream {
        quote! {
            async fn weather(t: ::adam_evals::EvalContext) -> Result<(), ::adam_evals::EvalAbort> {
                Ok(())
            }
        }
    }

    #[test]
    fn expands_a_minimal_eval() {
        let expanded = expand_eval(quote!(), eval_fn()).unwrap().to_string();
        assert!(expanded.contains("async fn weather"));
        assert!(expanded.contains("RegisteredEval"));
        assert!(expanded.contains("name : \"weather\""));
    }

    #[test]
    fn carries_tags_and_description() {
        let expanded = expand_eval(
            quote!(tags: ["smoke", "weather"], description: "checks the weather"),
            eval_fn(),
        )
        .unwrap()
        .to_string();
        assert!(expanded.contains("\"smoke\""));
        assert!(expanded.contains("checks the weather"));
    }

    #[test]
    fn rejects_an_unknown_key() {
        let error = expand_eval(quote!(nope: 1), eval_fn()).unwrap_err();
        assert!(error.to_string().starts_with("unknown eval option `nope`"));
    }

    #[test]
    fn rejects_every_removed_legacy_key() {
        for (key, _) in LEGACY_KEYS {
            if *key == "name" {
                // `name` is rejected by the shared config grammar with its own message.
                continue;
            }
            let ident = syn::Ident::new(key, proc_macro2::Span::call_site());
            let error = expand_eval(quote!(#ident: 1), eval_fn()).unwrap_err();
            assert!(
                error.to_string().contains("no longer supported"),
                "{key}: {error}"
            );
        }
    }

    #[test]
    fn rejects_a_synchronous_function() {
        let item = quote! {
            fn weather(t: ::adam_evals::EvalContext) -> Result<(), ::adam_evals::EvalAbort> {
                Ok(())
            }
        };
        let error = expand_eval(quote!(), item).unwrap_err();
        assert!(error.to_string().contains("must be `async fn`"));
    }

    #[test]
    fn rejects_a_function_without_a_result() {
        let item = quote! {
            async fn weather(t: ::adam_evals::EvalContext) {}
        };
        let error = expand_eval(quote!(), item).unwrap_err();
        assert!(error.to_string().contains("returns `Result<()"));
    }

    #[test]
    fn rejects_the_wrong_arity() {
        let item = quote! {
            async fn weather() -> Result<(), ::adam_evals::EvalAbort> { Ok(()) }
        };
        let error = expand_eval(quote!(), item).unwrap_err();
        assert!(error.to_string().contains("exactly one argument"));
    }

    #[test]
    fn expands_the_config_macro() {
        let expanded = expand_eval_config(quote!(max_concurrency: 4, timeout_ms: 60_000))
            .unwrap()
            .to_string();
        assert!(expanded.contains("__adam_eval_config"));
        assert!(expanded.contains("max_concurrency"));
    }

    #[test]
    fn the_config_macro_rejects_unknown_keys() {
        let error = expand_eval_config(quote!(nope: 1)).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("unknown eval config option `nope`")
        );
    }

    #[test]
    fn a_judge_block_becomes_an_eval_judge_config() {
        let expanded = expand_eval_config(quote!(judge: { model: my_model() }))
            .unwrap()
            .to_string();
        assert!(expanded.contains("EvalJudgeConfig"));
        assert!(expanded.contains("my_model"));
    }

    #[test]
    fn a_judge_block_rejects_unknown_keys() {
        let error = expand_eval_config(quote!(judge: { nope: 1 })).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("unknown eval judge option `nope`")
        );
    }

    #[test]
    fn tags_must_be_an_array_literal() {
        let error = expand_eval(quote!(tags: "smoke"), eval_fn()).unwrap_err();
        assert!(error.to_string().contains("expected an array literal"));
    }

    #[test]
    fn the_config_macro_wraps_a_setup_callback() {
        let expanded = expand_eval_config(quote!(setup: make_database))
            .unwrap()
            .to_string();
        assert!(expanded.contains("eval_setup"));
        assert!(expanded.contains("make_database"));
    }

    #[test]
    fn the_config_macro_wraps_a_teardown_callback() {
        let expanded = expand_eval_config(quote!(teardown: close_database))
            .unwrap()
            .to_string();
        assert!(expanded.contains("eval_teardown"));
        assert!(expanded.contains("close_database"));
    }

    #[test]
    fn setup_and_teardown_default_to_none() {
        let expanded = expand_eval_config(quote!()).unwrap().to_string();
        assert!(expanded.contains("setup : :: std :: option :: Option :: None"));
        assert!(expanded.contains("teardown : :: std :: option :: Option :: None"));
    }
}
