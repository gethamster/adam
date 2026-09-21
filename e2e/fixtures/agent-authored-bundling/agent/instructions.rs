//! Static, module-authored instructions slot (eve's `agent/instructions.ts`). Ports two of eve's
//! pinned bundling behaviours:
//!
//! - a raw-text authored asset (`authored-assets/prompt.md`, eve: `?raw` import) folded into the
//!   instructions content — `include_str!` resolves relative to *this file's* real disk location
//!   (Rust's `#[path]`-included modules keep their original path for macro purposes), exactly
//!   like eve's bundler resolves a relative `?raw` import from `instructions.ts`'s own location;
//! - the shared `lib/` module marker (`crate::__adam_modules::lib::shared`), proving one shared
//!   module's content reaches two different authored module kinds (here and `tools/bundle_probe.rs`)
//!   identically.
//!
//! eve's `instructions.ts` also does a *third* thing this port intentionally does not carry over:
//! a `readFileSync` of `authored-assets/compile-only.txt` at module-evaluation time, called out in
//! eve's own comment as "a cold-start tripwire: static instructions may run during compilation,
//! but a deployed runtime entry could not resolve this file." That distinction is specific to
//! eve's bundler, which re-executes authored TypeScript at deploy time against a filesystem that
//! may not include source files outside the bundle. adam has no such split: `adam-build` embeds
//! every asset an authored module references via `include_str!`/`include_bytes!` at `cargo build`
//! time, baking the bytes into the compiled binary itself, so instructions (compile-time authored)
//! and tools (runtime-executed) resolve embedded assets identically and permanently — there is no
//! "compile-only" resolution mode to distinguish. The asset is still embedded here (proving
//! adam-build's asset pipeline handles the instructions slot, not just tools), just not to model a
//! distinction that doesn't exist in this architecture.

const PROMPT: &str = include_str!("../authored-assets/prompt.md");
const COMPILE_ONLY_MARKER: &str = include_str!("../authored-assets/compile-only.txt");

adam::export!(adam::InstructionsDefinition::system(format!(
    "{}\n{}\n{}",
    PROMPT.trim(),
    crate::__adam_modules::lib::shared::SHARED_MODULE_MARKER,
    COMPILE_ONLY_MARKER.trim(),
)));
