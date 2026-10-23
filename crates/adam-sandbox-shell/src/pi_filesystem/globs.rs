//! Named native glob qualification with conservative, explicit resource admission.
//! This is not an assertion of complete Node/minimatch language compatibility.
use adam_definitions::BoxError;
use ferralk_glob::{Pattern, PatternOptions};

pub(super) struct FileGlob {
    pattern: Pattern,
    expanded_upper_bound: usize,
    negative: bool,
    utf16_units: bool,
    posix_class: bool,
}

impl FileGlob {
    pub(super) fn find(pattern: &str) -> Result<Self, BoxError> {
        Self::compile(pattern, true)
    }
    pub(super) fn include(pattern: &str) -> Result<Self, BoxError> {
        Self::compile(pattern, false)
    }

    fn compile(source: &str, find: bool) -> Result<Self, BoxError> {
        if source.len() > 1024 {
            return Err("native glob pattern exceeds the 1024-byte admission limit".into());
        }
        if find && (source.starts_with("./") || source.contains('\\')) {
            return Err(
                "leading ./ and backslash glob forms are not supported by the native Node adapter"
                    .into(),
            );
        }
        if !source.is_ascii() && (source.contains('?') || source.contains('[')) {
            return Err("non-ASCII literal/class mixtures with unit wildcards are not supported by the native Node adapter".into());
        }
        // The library expands braces before parsing classes/extglobs. Reject combinations
        // which could synthesize syntax invisible to this conservative raw-pattern guard.
        if find && source.contains('{') && (source.contains('(') || source.contains(')')) {
            return Err("combined brace/parenthesis glob syntax remains unsupported by the native Node adapter".into());
        }
        let (factor, negative) = structure(source, find)?;
        let expanded_upper_bound = source
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(factor))
            .ok_or("native glob work budget exceeded")?;
        let options = PatternOptions::walker()
            .braces(find)
            .extglob(find)
            .recursive_double_star(find)
            .match_hidden(!find)
            .escape(!find);
        let pattern = Pattern::compile(source, options)
            .map_err(|error| format!("invalid native file glob: {error}"))?;
        Ok(Self {
            pattern,
            expanded_upper_bound,
            negative,
            utf16_units: find
                && source.is_ascii()
                && (source.contains('?') || source.contains('[')),
            posix_class: source.contains("[:"),
        })
    }

    pub(super) fn matches(&self, candidate: &str) -> Result<bool, BoxError> {
        if candidate.len() > 4096 {
            return Err("native glob candidate exceeds the 4096-byte admission limit".into());
        }
        let width = candidate
            .len()
            .checked_add(1)
            .ok_or("native glob work budget exceeded")?;
        let cost = self
            .expanded_upper_bound
            .checked_mul(width)
            .and_then(|cost| {
                if self.negative {
                    cost.checked_mul(width)
                } else {
                    Some(cost)
                }
            })
            .ok_or("native glob work budget exceeded")?;
        if cost > 1_048_576 {
            return Err("native glob expanded matching work budget exceeded".into());
        }
        if self.utf16_units && !candidate.is_ascii() {
            if self.posix_class {
                return Err(
                    "Unicode POSIX glob classes are not supported by the native Node adapter"
                        .into(),
                );
            }
            // Node's ASCII wildcard syntax counts UTF-16 units, not UTF-8 bytes/scalars.
            // A non-ASCII unit cannot equal an ASCII literal/range; map it to one sentinel.
            // Only the matcher sees this projection; actual I/O/returned names stay lossless.
            let units: Vec<u8> = candidate
                .encode_utf16()
                .map(|unit| if unit < 128 { unit as u8 } else { 0x80 })
                .collect();
            Ok(self.pattern.is_match_glob_path(units))
        } else {
            Ok(self.pattern.is_match_glob_path(candidate))
        }
    }
}

// A conservative upper bound, not a second glob parser. Unsupported constructs are rejected
// instead of handed to a library whose published semantics differ from Node in those cases.
fn structure(source: &str, find: bool) -> Result<(usize, bool), BoxError> {
    let chars: Vec<char> = source.chars().collect();
    let mut braces = Vec::new();
    let mut paren_depth = 0usize;
    let mut extglob_at = None;
    let mut negative = false;
    let mut class = false;
    let mut factor = 1usize;
    for (index, character) in chars.iter().copied().enumerate() {
        if character == '[' {
            class = true;
        }
        if class {
            if find && matches!(character, '{' | '}') {
                return Err(
                    "brace expansion inside classes remains unsupported by the native Node adapter"
                        .into(),
                );
            }
            if character == ']' {
                class = false;
            }
            continue;
        }
        match character {
            '{' if find => {
                braces.push(false);
                if braces.len() > 8 {
                    return Err("native glob brace nesting exceeds eight".into());
                }
            }
            '}' if find => {
                if braces.pop() == Some(false) {
                    return Err(
                        "singleton braces remain unsupported by the native Node adapter".into(),
                    );
                }
            }
            '.' if find && !braces.is_empty() && chars.get(index + 1) == Some(&'.') => {
                return Err(
                    "numeric brace ranges remain unsupported by the native Node adapter".into(),
                );
            }
            '(' if find => {
                paren_depth += 1;
                if index > 0 && matches!(chars[index - 1], '@' | '+' | '*' | '?' | '!') {
                    if extglob_at.is_some() {
                        return Err(
                            "nested extglob remains unsupported by the native Node adapter".into(),
                        );
                    }
                    extglob_at = Some(paren_depth);
                    negative |= chars[index - 1] == '!';
                }
            }
            ')' if find => {
                if extglob_at == Some(paren_depth) {
                    extglob_at = None;
                }
                paren_depth = paren_depth.saturating_sub(1);
            }
            ',' | '|' => {
                if character == ','
                    && let Some(alternative) = braces.last_mut()
                {
                    *alternative = true;
                }
                factor = factor
                    .checked_mul(2)
                    .ok_or("native glob branch budget exceeded")?;
                if factor > 32 {
                    return Err("native glob conservative branch budget exceeds 32".into());
                }
            }
            _ => {}
        }
    }
    Ok((factor, negative))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_utf16_and_include_controls_keep_native_names_outside_the_matcher() {
        for (pattern, candidate, expected) in [
            ("?.ts", "é.ts", true),
            ("?.ts", "😀.ts", false),
            ("??.ts", "😀.ts", true),
            ("[!a].ts", "é.ts", true),
            ("[!a].ts", "😀.ts", false),
            ("?x.ts", "éx.ts", true),
            ("?x.ts", "😀x.ts", false),
        ] {
            assert_eq!(
                FileGlob::find(pattern).unwrap().matches(candidate).unwrap(),
                expected,
                "{pattern} {candidate}"
            );
        }
        assert!(
            FileGlob::include(r"a\?.ts")
                .unwrap()
                .matches("a?.ts")
                .unwrap()
        );
        assert!(
            FileGlob::include("*.ts")
                .unwrap()
                .matches(".hidden.ts")
                .unwrap()
        );
        assert!(
            !FileGlob::find("*.ts")
                .unwrap()
                .matches(".hidden.ts")
                .unwrap()
        );
        assert!(
            FileGlob::find("[[:alpha:]].ts")
                .unwrap()
                .matches("é.ts")
                .is_err()
        );
    }

    #[test]
    fn adversarial_glob_corpus_is_admitted_conservatively_or_rejected_explicitly() {
        assert!(FileGlob::find(&format!("{}a{}", "{".repeat(9), "}".repeat(9))).is_err());
        assert!(FileGlob::find("é?.ts").is_err());
        assert!(
            FileGlob::find("*")
                .unwrap()
                .matches(&"a".repeat(4097))
                .is_err()
        );
        assert!(
            FileGlob::find("!(aaaaaaaaaaaaaaaaaaaab).ts")
                .unwrap()
                .matches(&format!("{}.ts", "a".repeat(300)))
                .is_err()
        );
        for width in [16, 32, 64, 128] {
            let text = format!("{}b.ts", "a".repeat(width));
            let positive = FileGlob::find(&format!("{}b.ts", "*a".repeat(32))).unwrap();
            assert_eq!(positive.matches(&text).unwrap(), width >= 32);
        }
        let negative = FileGlob::find("!(aaaaaaaaaaaaaaaaaaaab).ts").unwrap();
        for width in [16, 32, 64, 128] {
            let text = format!("{}c.ts", "a".repeat(width));
            assert!(negative.matches(&text).unwrap());
        }
    }
}
