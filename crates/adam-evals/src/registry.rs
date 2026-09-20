//! Links compiled-in evals to their path-derived ids.
//!
//! eve discovers evals by importing `evals/**/*.eval.ts` at runtime and reading each module's
//! default export. Rust has no runtime import, so the two halves are split:
//!
//! - `#[adam::eval]` submits a [`RegisteredEval`] into `inventory`, carrying the `file!()` of
//!   the source it was written in;
//! - `adam_build::evals()` scans `evals/**/*.eval.rs` at build time and emits the
//!   [`LinkedEvalFile`] table plus the `#[path]` modules that make those submissions link.
//!
//! [`resolve_registered_evals`] joins the two and stamps eve's ids: one eval in a file takes the
//! file's id, several take `<file-id>/<function name>` (eve's array export derives
//! `<file-id>/0000`; a named function is the Rust equivalent and reads better in a report).

use std::collections::BTreeMap;

use crate::types::{Eval, EvalDefinition, EvalInput};

/// One `#[adam::eval]` function, submitted through `inventory`.
pub struct RegisteredEval {
    /// `file!()` at the macro's expansion site.
    pub file: &'static str,
    /// The annotated function's name.
    pub name: &'static str,
    /// Builds the eval's input. Called once per run.
    pub build: fn() -> EvalInput,
}

impl std::fmt::Debug for RegisteredEval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredEval")
            .field("file", &self.file)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

inventory::collect!(RegisteredEval);

/// One `evals/**/*.eval.rs` file, emitted by `adam_build::evals()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkedEvalFile {
    /// The path-derived eval id (`evals/runtime/multi-turn.eval.rs` → `"runtime/multi-turn"`).
    pub id: &'static str,
    /// The absolute source path, matching the submissions' `file!()`.
    pub path: &'static str,
}

/// Every `#[adam::eval]` function linked into this binary.
pub fn registered_evals() -> Vec<&'static RegisteredEval> {
    inventory::iter::<RegisteredEval>.into_iter().collect()
}

/// Joins the linked file table with the registered evals and stamps their ids.
///
/// Registrations whose source file is not in `files` are skipped: `adam_build::evals()` only
/// links `evals/**/*.eval.rs`, so a `#[adam::eval]` written anywhere else is a file eve's
/// discovery would never have imported either. [`unlinked_registrations`] reports them so a
/// caller can warn.
///
/// Returns the evals sorted by id, which is the order eve's alphabetical file walk produces.
pub fn resolve_registered_evals(files: &[LinkedEvalFile]) -> Result<Vec<Eval>, String> {
    resolve_from(files, &registered_evals())
}

/// [`resolve_registered_evals`] over an explicit registration list, for tests.
pub fn resolve_from(
    files: &[LinkedEvalFile],
    registered: &[&'static RegisteredEval],
) -> Result<Vec<Eval>, String> {
    let by_path: BTreeMap<&str, &LinkedEvalFile> =
        files.iter().map(|file| (file.path, file)).collect();

    // Group the submissions by their source file, keeping declaration order within a file.
    let mut grouped: BTreeMap<&str, Vec<&RegisteredEval>> = BTreeMap::new();
    for entry in registered {
        grouped.entry(entry.file).or_default().push(entry);
    }

    let mut evals: Vec<Eval> = Vec::new();
    let mut sources: BTreeMap<String, &str> = BTreeMap::new();
    for (path, entries) in &grouped {
        let Some(file) = by_path.get(path) else {
            continue;
        };
        for entry in entries {
            let id = if entries.len() == 1 {
                file.id.to_string()
            } else {
                format!("{}/{}", file.id, entry.name)
            };
            if let Some(existing) = sources.get(&id) {
                return Err(format!(
                    "Duplicate eval id \"{id}\" derived from both \"{existing}\" and \"{path}\"."
                ));
            }
            sources.insert(id.clone(), path);
            evals.push(Eval {
                id,
                definition: EvalDefinition {
                    input: (entry.build)(),
                },
            });
        }
    }

    evals.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(evals)
}

/// Registrations whose source file is not in the linked table, so a caller can warn that they
/// will never run.
pub fn unlinked_registrations(files: &[LinkedEvalFile]) -> Vec<&'static RegisteredEval> {
    unlinked_from(files, &registered_evals())
}

/// [`unlinked_registrations`] over an explicit registration list, for tests.
pub fn unlinked_from(
    files: &[LinkedEvalFile],
    registered: &[&'static RegisteredEval],
) -> Vec<&'static RegisteredEval> {
    registered
        .iter()
        .filter(|entry| !files.iter().any(|file| file.path == entry.file))
        .copied()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn build() -> EvalInput {
        EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })))
    }

    static WEATHER: RegisteredEval = RegisteredEval {
        file: "/app/evals/weather.eval.rs",
        name: "sunny",
        build,
    };
    static WEATHER_RAIN: RegisteredEval = RegisteredEval {
        file: "/app/evals/weather.eval.rs",
        name: "rainy",
        build,
    };
    static NESTED: RegisteredEval = RegisteredEval {
        file: "/app/evals/runtime/multi-turn.eval.rs",
        name: "multi_turn",
        build,
    };
    static ORPHAN: RegisteredEval = RegisteredEval {
        file: "/app/src/lib.rs",
        name: "stray",
        build,
    };

    const FILES: &[LinkedEvalFile] = &[
        LinkedEvalFile {
            id: "weather",
            path: "/app/evals/weather.eval.rs",
        },
        LinkedEvalFile {
            id: "runtime/multi-turn",
            path: "/app/evals/runtime/multi-turn.eval.rs",
        },
    ];

    #[test]
    fn a_single_eval_in_a_file_takes_the_file_id() {
        let evals = resolve_from(FILES, &[&NESTED]).unwrap();
        assert_eq!(evals.len(), 1);
        assert_eq!(evals[0].id, "runtime/multi-turn");
    }

    #[test]
    fn several_evals_in_a_file_take_function_scoped_ids() {
        let evals = resolve_from(FILES, &[&WEATHER, &WEATHER_RAIN]).unwrap();
        assert_eq!(
            evals.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            ["weather/rainy", "weather/sunny"]
        );
    }

    #[test]
    fn evals_are_returned_sorted_by_id() {
        let evals = resolve_from(FILES, &[&NESTED, &WEATHER]).unwrap();
        assert_eq!(
            evals.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            ["runtime/multi-turn", "weather"]
        );
    }

    #[test]
    fn an_eval_outside_the_scanned_tree_is_skipped_and_reported() {
        assert!(resolve_from(FILES, &[&ORPHAN]).unwrap().is_empty());
        assert_eq!(
            unlinked_from(FILES, &[&ORPHAN, &WEATHER])
                .iter()
                .map(|entry| entry.name)
                .collect::<Vec<_>>(),
            ["stray"]
        );
    }

    #[test]
    fn a_duplicate_id_names_both_sources() {
        static COLLIDING: RegisteredEval = RegisteredEval {
            file: "/app/evals/runtime/multi-turn.eval.rs",
            name: "multi_turn",
            build,
        };
        const SAME_ID: &[LinkedEvalFile] = &[
            LinkedEvalFile {
                id: "weather",
                path: "/app/evals/weather.eval.rs",
            },
            LinkedEvalFile {
                id: "weather",
                path: "/app/evals/runtime/multi-turn.eval.rs",
            },
        ];
        let error = resolve_from(SAME_ID, &[&WEATHER, &COLLIDING]).unwrap_err();
        assert!(
            error.starts_with("Duplicate eval id \"weather\""),
            "{error}"
        );
    }

    #[test]
    fn no_registrations_resolve_to_no_evals() {
        assert!(resolve_from(FILES, &[]).unwrap().is_empty());
    }
}

/// Exercises the `#[adam::eval]` expansion against this crate, so the macro, the `inventory`
/// registration and the id derivation are checked together.
#[cfg(test)]
mod macro_expansion {
    use crate::EvalContext;
    use crate::types::{EvalAbort, EvalInput};

    #[adam_macros::eval(
        tags: ["smoke", "weather"],
        description: "answers a weather question",
        timeout_ms: 30_000
    )]
    async fn sample_eval(_t: EvalContext) -> Result<(), EvalAbort> {
        Ok(())
    }

    #[adam_macros::eval]
    async fn bare_eval(_t: EvalContext) -> Result<(), EvalAbort> {
        Ok(())
    }

    fn registered(name: &str) -> EvalInput {
        let entry = super::registered_evals()
            .into_iter()
            .find(|entry| entry.name == name)
            .unwrap_or_else(|| panic!("`{name}` was not registered"));
        assert!(
            entry.file.ends_with("registry.rs"),
            "the registration carries its source file: {}",
            entry.file
        );
        (entry.build)()
    }

    #[test]
    fn the_attribute_carries_its_options() {
        let input = registered("sample_eval");
        assert_eq!(input.tags, ["smoke", "weather"]);
        assert_eq!(
            input.description.as_deref(),
            Some("answers a weather question")
        );
        assert_eq!(input.timeout_ms, Some(30_000));
        assert!(input.judge.is_none());
        assert!(input.reporters.is_empty());
    }

    #[test]
    fn a_bare_attribute_registers_the_defaults() {
        let input = registered("bare_eval");
        assert!(input.tags.is_empty());
        assert!(input.description.is_none());
        assert!(input.timeout_ms.is_none());
    }

    #[tokio::test]
    async fn the_registered_body_is_the_annotated_function() {
        let input = registered("bare_eval");
        let context = crate::testing::eval_context_for_tests();
        assert!((input.test)(context).await.is_ok());
    }

    #[test]
    fn several_evals_in_one_file_derive_function_scoped_ids() {
        // Both registrations above share this file, so their ids are `<file-id>/<fn name>`.
        let entries: Vec<&'static super::RegisteredEval> = super::registered_evals()
            .into_iter()
            .filter(|entry| entry.file.ends_with("registry.rs"))
            .collect();
        let files = [super::LinkedEvalFile {
            id: "self",
            path: entries[0].file,
        }];
        let evals = super::resolve_from(&files, &entries).expect("resolves");
        let mut ids: Vec<&str> = evals.iter().map(|eval| eval.id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(ids, ["self/bare_eval", "self/sample_eval"]);
    }
}
