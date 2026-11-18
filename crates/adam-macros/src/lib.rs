//! Authoring macros for adam agent crates.
//!
//! Every slot file under `agent/` (`agent.rs`, `tools/*.rs`, `skills/*.rs`, ...) exposes exactly
//! one export: `pub fn __adam_default() -> adam::Export`. These macros produce that function from
//! eve-shaped configuration, so authors write `adam::agent! { model: "...", ... }` instead of the
//! constructor by hand. Macros only validate item shape; the compile step (`<bin> adam-compile`)
//! calls the generated constructor to freeze the compiled manifest.
//!
//! Field names mirror eve's `define*` options in snake_case; a `name` key is a compile error
//! because identity is path-derived.

mod agent;
mod config;
mod eval;
mod simple;
mod tool;

use proc_macro::TokenStream;

/// Defines a tool from an `async fn(input, ctx) -> Result<Output, E>`.
///
/// ```ignore
/// /// Look up the current weather for a city.
/// #[adam::tool(approval = "once", label = "Weather {city}")]
/// pub async fn get_weather(input: Input, ctx: &dyn adam::ToolContext) -> Result<Output, anyhow::Error> { .. }
/// ```
///
/// Options: `approval = "always" | "never" | "once" | "auto" | path`, `approval_key = path`,
/// `label = "Verb {field}" | path`, `available_in_subagents = false`, `output_schema = false`,
/// `to_model_output = path`, `streaming`.
#[proc_macro_attribute]
pub fn tool(attr: TokenStream, item: TokenStream) -> TokenStream {
    tool::expand_tool(attr.into(), item.into(), tool::ToolKind::Inline)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines a durable workflow tool from an `async fn(input, ctx: Arc<dyn WorkflowToolContext>)`.
/// Pass `background` to run it as a background task that returns a task receipt immediately.
#[proc_macro_attribute]
pub fn workflow_tool(attr: TokenStream, item: TokenStream) -> TokenStream {
    tool::expand_tool(attr.into(), item.into(), tool::ToolKind::Workflow)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines the agent config (`agent/agent.rs`).
#[proc_macro]
pub fn agent(input: TokenStream) -> TokenStream {
    agent::expand_agent(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines a skill (`agent/skills/<name>.rs`).
#[proc_macro]
pub fn skill(input: TokenStream) -> TokenStream {
    simple::expand_skill(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines instructions (`agent/instructions.rs`): `instructions!("text")` or
/// `instructions! { content: "text", role: "user" }`.
#[proc_macro]
pub fn instructions(input: TokenStream) -> TokenStream {
    simple::expand_instructions(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines a schedule (`agent/schedules/<name>.rs`): `{ cron, markdown }` or `{ cron, run }`.
#[proc_macro]
pub fn schedule(input: TokenStream) -> TokenStream {
    simple::expand_schedule(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines an observe-only hook (`agent/hooks/<name>.rs`): `hook! { "turn.started": handler }`.
#[proc_macro]
pub fn hook(input: TokenStream) -> TokenStream {
    simple::expand_hook(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Exports a memory definition expression (`agent/memory.rs`).
#[proc_macro]
pub fn memory(input: TokenStream) -> TokenStream {
    simple::expand_wrapped(input.into(), "Memory", true)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Exports a sandbox definition expression (`agent/sandbox.rs`).
#[proc_macro]
pub fn sandbox(input: TokenStream) -> TokenStream {
    simple::expand_wrapped(input.into(), "Sandbox", true)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Exports a connection definition expression (`agent/connections/<name>.rs`).
#[proc_macro]
pub fn connection(input: TokenStream) -> TokenStream {
    simple::expand_wrapped(input.into(), "Connection", true)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Exports an instrumentation provider expression (`agent/instrumentation/<name>.rs`).
#[proc_macro]
pub fn instrumentation(input: TokenStream) -> TokenStream {
    simple::expand_wrapped(input.into(), "Instrumentation", true)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Exports any value convertible into `adam::Export`.
#[proc_macro]
pub fn export(input: TokenStream) -> TokenStream {
    simple::expand_export(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines a dynamic resolver: `dynamic!(tools |ctx| async move { ... })`.
///
/// Kinds: `tools`, `skills`, `instructions`, `connections`, `subagent` (slot exports) and
/// `model` (an expression for `agent! { model: adam::dynamic!(model |ctx| async move { .. }) }`).
#[proc_macro]
pub fn dynamic(input: TokenStream) -> TokenStream {
    simple::expand_dynamic(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Mounts an extension crate (`agent/extensions/<ns>.rs`): `mount!(crm_extension)` or
/// `mount!(crm_extension, Config { .. })`.
#[proc_macro]
pub fn mount(input: TokenStream) -> TokenStream {
    simple::expand_mount(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Removes a framework or extension tool slot (`tools/bash.rs` → `adam::disable_tool!();`).
#[proc_macro]
pub fn disable_tool(input: TokenStream) -> TokenStream {
    simple::expand_sentinel(input.into(), "DisabledTool")
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Removes a framework or extension channel slot.
#[proc_macro]
pub fn disable_route(input: TokenStream) -> TokenStream {
    simple::expand_sentinel(input.into(), "DisabledRoute")
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Turns an instrumentation slot off.
#[proc_macro]
pub fn disable_instrumentation(input: TokenStream) -> TokenStream {
    simple::expand_sentinel(input.into(), "DisabledInstrumentation")
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines a remote subagent (`agent/subagents/<id>.rs`).
#[proc_macro]
pub fn subagent_remote(input: TokenStream) -> TokenStream {
    simple::expand_subagent_remote(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines a workspace subagent (`agent/subagents/<id>.rs`).
#[proc_macro]
pub fn subagent_workspace(input: TokenStream) -> TokenStream {
    simple::expand_subagent_workspace(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// The agent binary entry point (`src/main.rs`): links the build script output and runs adam.
#[proc_macro]
pub fn main(input: TokenStream) -> TokenStream {
    simple::expand_main(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// The extension crate entry point (`src/lib.rs`): links the build script output as `PACKAGE`.
#[proc_macro]
pub fn extension(input: TokenStream) -> TokenStream {
    simple::expand_extension(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines one eval (`evals/<path>.eval.rs`).
///
/// ```ignore
/// #[adam::eval(tags = ["smoke"], description = "answers a weather question")]
/// async fn weather(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
///     let turn = t.send_text("What is the weather in Paris?").await?;
///     turn.expect_ok()?;
///     t.called_tool("get_weather", Default::default());
///     Ok(())
/// }
/// ```
///
/// Options: `description`, `tags = [..]`, `timeout_ms`, `metadata`, `judge = { model,
/// model_options }`, `reporters = [..]`. Eval identity is derived from the file path, so `id`
/// and `name` are compile errors, as are eve's removed `defineEval` keys.
#[proc_macro_attribute]
pub fn eval(attr: TokenStream, item: TokenStream) -> TokenStream {
    eval::expand_eval(attr.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Defines the run-wide eval configuration (`evals/evals.config.rs`).
///
/// ```ignore
/// adam::eval_config! {
///     max_concurrency: 4,
///     timeout_ms: 120_000,
/// }
/// ```
#[proc_macro]
pub fn eval_config(input: TokenStream) -> TokenStream {
    eval::expand_eval_config(input.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

#[cfg(test)]
#[path = "authored_definition_tests.rs"]
mod authored_definition_tests;
