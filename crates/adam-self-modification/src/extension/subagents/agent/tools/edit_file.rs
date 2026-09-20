//! `edit_file` (`extension/subagents/agent/tools/edit_file.ts`).

use std::sync::Arc;

use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_protocol::JsonObject;
use adam_tools::schema::{
    array_min, described, integer_min, required, schema_object, strict_object, string, string_min,
};
use serde::{Deserialize, Serialize};

use crate::filesystem::{SOURCE_MOUNT, SourceFileSandbox};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExactEdit {
    pub old_text: String,
    pub new_text: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditFileInput {
    pub path: String,
    pub edits: Vec<ExactEdit>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditFileResult {
    pub path: String,
    pub replacements: usize,
}

/// Applies unique, non-overlapping replacements matched against the original content.
pub fn apply_exact_edits(content: &str, edits: &[ExactEdit]) -> Result<String, String> {
    if edits.is_empty() {
        return Err("edits must contain at least one replacement.".to_string());
    }

    struct Match {
        start: usize,
        end: usize,
        index: usize,
        new_text: String,
    }
    let mut matches: Vec<Match> = Vec::with_capacity(edits.len());
    for (index, edit) in edits.iter().enumerate() {
        if edit.old_text.is_empty() {
            return Err(format!("edits[{index}].oldText must not be empty."));
        }
        let Some(start) = content.find(&edit.old_text) else {
            return Err(format!(
                "edits[{index}].oldText was not found in the current file. Read the file and try again."
            ));
        };
        if content[start + 1..].contains(&edit.old_text) {
            return Err(format!(
                "edits[{index}].oldText occurs more than once. Include more surrounding text to make it unique."
            ));
        }
        matches.push(Match {
            start,
            end: start + edit.old_text.len(),
            index,
            new_text: edit.new_text.clone(),
        });
    }

    matches.sort_by_key(|value| value.start);
    for window in matches.windows(2) {
        let (previous, current) = (&window[0], &window[1]);
        if current.start < previous.end {
            return Err(format!(
                "edits[{}] and edits[{}] overlap. Merge them into one edit.",
                previous.index, current.index
            ));
        }
    }

    let mut result = content.to_string();
    for edit in matches.iter().rev() {
        result.replace_range(edit.start..edit.end, &edit.new_text);
    }
    Ok(result)
}

pub const EDIT_FILE_DESCRIPTION: &str = "Edit a single file using exact text replacement. Every edits[].oldText must match a unique, non-overlapping region of the original file. If two changes affect the same block or nearby lines, merge them into one edit instead of emitting overlapping edits. Do not include large unchanged regions just to connect distant changes.";

fn replacement_schema() -> adam_protocol::JsonValue {
    strict_object(&[
        required(
            "oldText",
            described(
                string_min(1),
                "Unique exact text from the current file. Encode control characters, quotes, and backslashes as JSON escapes.",
            ),
        ),
        required(
            "newText",
            described(
                string(),
                "Exact replacement text. Encode control characters, quotes, and backslashes as JSON escapes.",
            ),
        ),
    ])
}

pub fn edit_file_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        required(
            "path",
            described(string_min(1), "Absolute path below /source to edit."),
        ),
        required(
            "edits",
            described(
                array_min(replacement_schema(), 1),
                "One or more targeted replacements. Each edit is matched against the original file, not incrementally. Do not include overlapping or nested edits. If two changes touch the same block or nearby lines, merge them into one edit instead.",
            ),
        ),
    ]))
}

pub fn edit_file_output_schema() -> JsonObject {
    schema_object(strict_object(&[
        required("path", string()),
        required("replacements", integer_min(1)),
    ]))
}

/// Edits one file below `/source`. Exposed for tests; the tool's executor delegates here.
pub async fn execute_edit_file(
    sandbox: &dyn SourceFileSandbox,
    input: &EditFileInput,
) -> Result<EditFileResult, ToolError> {
    if input.edits.is_empty() {
        return Err(ToolError::message(
            "path must be a string and edits must contain oldText and newText strings.",
        ));
    }
    let resolved = sandbox.resolve_path(&input.path);
    if !resolved.starts_with(&format!("{SOURCE_MOUNT}/"))
        || resolved.split('/').any(|part| part == "..")
    {
        return Err(ToolError::message(
            "Self-modification file edits must stay below /source.",
        ));
    }
    let content = sandbox
        .read_text_file(&resolved)
        .await
        .map_err(ToolError::Other)?;
    let Some(content) = content else {
        return Err(ToolError::message(format!(
            "File not found: {}.",
            input.path
        )));
    };
    if content.contains('\0') {
        return Err(ToolError::message(format!(
            "File \"{}\" contains NUL bytes and appears to be binary.",
            input.path
        )));
    }
    let updated = apply_exact_edits(&content, &input.edits).map_err(ToolError::message)?;
    sandbox
        .write_text_file(&resolved, updated)
        .await
        .map_err(ToolError::Other)?;
    Ok(EditFileResult {
        path: resolved,
        replacements: input.edits.len(),
    })
}

/// The `edit_file` tool definition.
pub fn edit_file() -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        EDIT_FILE_DESCRIPTION,
        edit_file_input_schema(),
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let input: EditFileInput = adam_tools::parse_input(input)?;
                let session = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let sandbox = crate::git::SandboxSessionSurface::new(session);
                let result = execute_edit_file(&sandbox, &input).await?;
                Ok(ToolOutcome::Value(adam_tools::to_output(&result)?))
            })
        }),
    );
    definition.output_schema = Some(edit_file_output_schema());
    definition
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::{BoxError, BoxFuture};
    use parking_lot::Mutex;

    fn edit(old_text: &str, new_text: &str) -> ExactEdit {
        ExactEdit {
            old_text: old_text.to_string(),
            new_text: new_text.to_string(),
        }
    }

    /// A single-file source mount that records writes.
    struct FileSandbox {
        content: Mutex<String>,
        writes: Mutex<usize>,
    }

    impl FileSandbox {
        fn new(content: &str) -> Self {
            Self {
                content: Mutex::new(content.to_string()),
                writes: Mutex::new(0),
            }
        }
    }

    impl SourceFileSandbox for FileSandbox {
        fn resolve_path(&self, path: &str) -> String {
            path.to_string()
        }
        fn read_text_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
            let content = self.content.lock().clone();
            Box::pin(async move { Ok(Some(content)) })
        }
        fn write_text_file(
            &self,
            _path: &str,
            content: String,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            *self.content.lock() = content;
            *self.writes.lock() += 1;
            Box::pin(async move { Ok(()) })
        }
    }

    #[test]
    fn describes_exact_matching_and_json_safe_encoding() {
        let schema = serde_json::to_string(&edit_file_input_schema()).unwrap();
        assert!(schema.contains("Unique exact text from the current file"));
        assert!(schema.contains("Encode control characters, quotes, and backslashes"));
    }

    #[test]
    fn replaces_one_exact_match() {
        assert_eq!(
            apply_exact_edits("before old after", &[edit("old", "new")]).unwrap(),
            "before new after"
        );
    }

    #[test]
    fn applies_multiple_disjoint_edits_against_the_original_content() {
        assert_eq!(
            apply_exact_edits("a b", &[edit("a", "b"), edit("b", "c")]).unwrap(),
            "b c"
        );
    }

    #[test]
    fn supports_deletion() {
        assert_eq!(
            apply_exact_edits("before old after", &[edit("old ", "")]).unwrap(),
            "before after"
        );
    }

    #[test]
    fn rejects_a_missing_match() {
        let error = apply_exact_edits("current", &[edit("stale", "new")]).unwrap_err();
        assert!(
            error.contains("oldText was not found in the current file"),
            "{error}"
        );
    }

    #[test]
    fn rejects_a_non_unique_match() {
        let error = apply_exact_edits("same same", &[edit("same", "new")]).unwrap_err();
        assert!(error.contains("oldText occurs more than once"), "{error}");
    }

    #[test]
    fn rejects_overlapping_edits() {
        let error = apply_exact_edits(
            "before old after",
            &[edit("old", "new"), edit("before old", "before new")],
        )
        .unwrap_err();
        assert!(error.contains("overlap"), "{error}");
    }

    #[test]
    fn rejects_an_empty_edit_list() {
        let error = apply_exact_edits("current", &[]).unwrap_err();
        assert!(
            error.contains("edits must contain at least one replacement"),
            "{error}"
        );
    }

    #[test]
    fn rejects_an_empty_match() {
        let error = apply_exact_edits("current", &[edit("", "new")]).unwrap_err();
        assert!(error.contains("oldText must not be empty"), "{error}");
    }

    #[tokio::test]
    async fn applies_one_multiline_exact_edit_from_json_encoded_arguments() {
        let sandbox = FileSandbox::new("before\nold first\nold second\nafter");
        let input: EditFileInput = serde_json::from_str(
            r#"{"path":"/source/file.rs","edits":[{"oldText":"old first\nold second","newText":"new first\nnew second"}]}"#,
        )
        .unwrap();
        assert_eq!(
            execute_edit_file(&sandbox, &input).await.unwrap(),
            EditFileResult {
                path: "/source/file.rs".into(),
                replacements: 1
            }
        );
        assert_eq!(
            *sandbox.content.lock(),
            "before\nnew first\nnew second\nafter"
        );
        assert_eq!(*sandbox.writes.lock(), 1);
    }

    #[tokio::test]
    async fn edits_the_current_sandbox_file() {
        let sandbox = FileSandbox::new("before old after");
        let result = execute_edit_file(
            &sandbox,
            &EditFileInput {
                path: "/source/file.rs".into(),
                edits: vec![edit("old", "new")],
            },
        )
        .await
        .unwrap();
        assert_eq!(result.replacements, 1);
        assert_eq!(*sandbox.content.lock(), "before new after");
    }

    #[tokio::test]
    async fn refuses_to_edit_outside_source() {
        let sandbox = FileSandbox::new("content");
        for path in ["/workspace/file.rs", "/source/../etc/passwd", "/source"] {
            let error = execute_edit_file(
                &sandbox,
                &EditFileInput {
                    path: path.into(),
                    edits: vec![edit("content", "other")],
                },
            )
            .await
            .unwrap_err();
            assert!(
                error.to_string().contains("must stay below /source"),
                "{path}: {error}"
            );
        }
    }

    #[tokio::test]
    async fn refuses_a_binary_file() {
        let sandbox = FileSandbox::new("binary\0content");
        let error = execute_edit_file(
            &sandbox,
            &EditFileInput {
                path: "/source/file.bin".into(),
                edits: vec![edit("binary", "text")],
            },
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("appears to be binary"),
            "{error}"
        );
    }
}
