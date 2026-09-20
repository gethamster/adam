//! Reading one markdown-authored source into a typed source ref (`discover/markdown.ts`).

use adam_definitions::source_ref::MarkdownSourceRef;

use crate::context::DiscoverContext;
use crate::error::DiscoverResult;
use crate::filesystem::{normalize_logical_path, strip_logical_path_extension};
use crate::manifest::create_path_derived_source_id;

/// A lowering function: `(source text, slot name) -> definition`.
pub type MarkdownLowerer<'a, T> = &'a dyn Fn(&str, &str) -> DiscoverResult<T>;

/// Reads one markdown-authored source from the project source and lowers it into the shared
/// manifest shape.
pub fn discover_markdown_source<T>(
    cx: DiscoverContext<'_>,
    logical_path: &str,
    lower: MarkdownLowerer<'_, T>,
    source_path: &str,
) -> DiscoverResult<MarkdownSourceRef<T>> {
    let logical_path = normalize_logical_path(logical_path);
    let text = cx.source.read_text_file(source_path)?;
    Ok(MarkdownSourceRef {
        definition: lower(&text, &strip_logical_path_extension(&logical_path))?,
        source_kind: Default::default(),
        source_id: create_path_derived_source_id(&logical_path),
        logical_path,
    })
}
