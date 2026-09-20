//! Rust identifier derivation for module paths.

const KEYWORDS: &[&str] = &[
    "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn", "for",
    "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return",
    "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe", "use", "where",
    "while", "async", "await", "dyn", "abstract", "become", "box", "do", "final", "macro",
    "override", "priv", "typeof", "unsized", "virtual", "yield", "try", "gen",
];

/// A module identifier for one logical path segment (`billing-refund` → `billing_refund`).
pub fn segment_ident(segment: &str) -> String {
    let mut ident: String = segment
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if ident.is_empty() || ident.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        ident.insert(0, '_');
    }
    if KEYWORDS.contains(&ident.as_str()) {
        ident = format!("r#{ident}");
    }
    ident
}

/// The identifier of a module file segment without its extension.
pub fn file_ident(file_name: &str) -> String {
    let stem = file_name
        .rsplit_once('.')
        .map(|(stem, _)| stem)
        .unwrap_or(file_name);
    segment_ident(stem)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_idents() {
        assert_eq!(segment_ident("billing-refund"), "billing_refund");
        assert_eq!(segment_ident("type"), "r#type");
        assert_eq!(segment_ident("1st"), "_1st");
        assert_eq!(file_ident("get_weather.rs"), "get_weather");
    }
}
