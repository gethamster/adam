//! Shared helper module under `lib/`, exercising `adam-build`'s `lib/**` discovery slot: a
//! plain, non-`__adam_default`-exporting module other authored modules `use` directly through
//! the generated `__adam_modules` tree (`crate::__adam_modules::lib::shared::SHARED_MODULE_MARKER`).
//! Mirrors eve's `authored-assets/shared.ts`, a plain sibling module both `instructions.ts` and
//! `tools/bundle_probe.ts` import — adam's equivalent is a genuine framework-discovered `lib/`
//! module rather than an arbitrary co-located file, since Rust's module system (unlike ESM) has
//! no way to `use` an arbitrary sibling file outside the crate's declared module tree.
pub const SHARED_MODULE_MARKER: &str = "shared-authored-lib-module";
