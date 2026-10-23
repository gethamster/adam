//! Bounded native matching for Pi's shell-compatible search inputs.
use adam_definitions::BoxError;
use fancy_regex::{Regex, RegexBuilder};

pub(super) struct Matcher(Vec<Regex>);
impl Matcher {
    pub(super) fn new(pattern: &str, literal: bool, ignore_case: bool) -> Result<Self, BoxError> {
        if pattern.len() > 4096 || pattern.split('\n').count() > 128 {
            return Err(
                "grep: native pattern exceeds the 4096-byte/128-alternative admission limit".into(),
            );
        }
        let expressions = pattern
            .split('\n')
            .map(|pattern| {
                let expression = if literal {
                    regex::escape(pattern)
                } else {
                    basic_expression(pattern)?
                };
                RegexBuilder::new(&expression)
                    .case_insensitive(ignore_case)
                    .backtrack_limit(100_000)
                    .delegate_size_limit(1_048_576)
                    .delegate_dfa_size_limit(1_048_576)
                    .build()
                    .map_err(|error| -> BoxError {
                        format!("grep: invalid regular expression: {error}").into()
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self(expressions))
    }
    pub(super) fn matches(&self, text: &str) -> Result<bool, BoxError> {
        for expression in &self.0 {
            if expression
                .is_match(text)
                .map_err(|error| format!("grep: regular expression execution failed: {error}"))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

// GNU/POSIX basic expressions invert the escaped status of grouping, alternation,
// repetition and intervals relative to Rust regex. Bracket context and branch-anchor
// positions must be tracked; replacing characters globally changes the language.
fn basic_expression(pattern: &str) -> Result<String, BoxError> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut output = String::new();
    let mut at = 0;
    let mut atom = false;
    let mut branch_start = true;
    while at < chars.len() {
        let character = chars[at];
        at += 1;
        match character {
            '[' => {
                output.push('[');
                if chars.get(at) == Some(&'^') {
                    output.push('^');
                    at += 1;
                }
                if chars.get(at) == Some(&']') {
                    output.push_str(r"\]");
                    at += 1;
                }
                let mut closed = false;
                while at < chars.len() {
                    let ch = chars[at];
                    at += 1;
                    if ch == '[' && chars.get(at) == Some(&':') {
                        output.push_str("[:");
                        at += 1;
                        let class_start = at;
                        while at < chars.len()
                            && !(chars[at] == ':' && chars.get(at + 1) == Some(&']'))
                        {
                            at += 1;
                        }
                        if at == chars.len() {
                            return Err(
                                "grep: invalid regular expression: unclosed POSIX class".into()
                            );
                        }
                        output.extend(chars[class_start..at].iter());
                        output.push_str(":]");
                        at += 2;
                    } else if ch == '[' && chars.get(at).is_some_and(|c| matches!(c, '.' | '=')) {
                        return Err("grep: collating/equivalence classes are unsupported by the native matcher".into());
                    } else if ch == ']' {
                        output.push(']');
                        closed = true;
                        break;
                    } else if ch == '-' {
                        if chars.get(at) == Some(&'-') {
                            return Err("grep: ambiguous double-hyphen class is unsupported by the native matcher".into());
                        }
                        output.push('-');
                    } else {
                        // BRE class members have no Rust set-intersection/subtraction syntax.
                        // A backslash is a literal member here, not a regex shorthand introducer.
                        output.push_str(&regex::escape(&ch.to_string()));
                    }
                }
                if !closed {
                    return Err("grep: invalid regular expression: unclosed bracket".into());
                }
                atom = true;
                branch_start = false;
            }
            '\\' => {
                let escaped = *chars
                    .get(at)
                    .ok_or("grep: invalid regular expression: trailing escape")?;
                at += 1;
                match escaped {
                    '(' => {
                        output.push('(');
                        branch_start = true;
                        atom = false;
                    }
                    ')' => {
                        output.push(')');
                        branch_start = false;
                        atom = true;
                    }
                    '|' => {
                        output.push('|');
                        branch_start = true;
                        atom = false;
                    }
                    '+' | '?' if atom => output.push(escaped),
                    '{' if atom => {
                        output.push('{');
                        let mut closed = false;
                        while at < chars.len() {
                            if chars[at] == '\\' && chars.get(at + 1) == Some(&'}') {
                                output.push('}');
                                at += 2;
                                closed = true;
                                break;
                            }
                            output.push(chars[at]);
                            at += 1;
                        }
                        if !closed {
                            return Err(
                                "grep: invalid regular expression: unclosed interval".into()
                            );
                        }
                    }
                    '1'..='9' => {
                        output.push('\\');
                        output.push(escaped);
                        atom = true;
                        branch_start = false;
                    }
                    'b' | 'B' | 'w' | 'W' | 's' | 'S' => {
                        output.push('\\');
                        output.push(escaped);
                        atom = true;
                        branch_start = false;
                    }
                    '<' => output.push_str(r"(?<!\w)(?=\w)"),
                    '>' => output.push_str(r"(?<=\w)(?!\w)"),
                    other => {
                        output.push_str(&regex::escape(&other.to_string()));
                        atom = true;
                        branch_start = false;
                    }
                }
            }
            '^' if branch_start => {
                output.push('^');
                branch_start = false;
            }
            '$' if at == chars.len()
                || (chars.get(at) == Some(&'\\')
                    && chars.get(at + 1).is_some_and(|c| matches!(c, ')' | '|'))) =>
            {
                output.push('$');
                atom = false;
            }
            '*' if atom => output.push('*'),
            '.' => {
                output.push('.');
                atom = true;
                branch_start = false;
            }
            other => {
                output.push_str(&regex::escape(&other.to_string()));
                atom = true;
                branch_start = false;
            }
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bre_reference_controls_preserve_literal_class_backslashes_and_empty_alternatives() {
        for (pattern, text, expected) in [
            (r"[\(]", r"\", true),
            (r"[\(]", "(", true),
            (r"[\w]", "w", true),
            (r"[\w]", "a", false),
            (r"[\w]", r"\", true),
            ("^^a", "^a", true),
            ("^^a", "a", false),
            ("[a&&b]", "&", true),
            ("[[]", "[", true),
            ("needle\n", "anything", true),
            ("needle\nother", "other", true),
        ] {
            assert_eq!(
                Matcher::new(pattern, false, false)
                    .unwrap()
                    .matches(text)
                    .unwrap(),
                expected,
                "{pattern:?} {text:?}"
            );
        }
        assert!(Matcher::new("[", false, false).is_err());
        assert!(Matcher::new("[[:alpha:]", false, false).is_err());
        assert!(Matcher::new("a\\{2", false, false).is_err());
        assert!(Matcher::new("[a--b]", false, false).is_err());
        assert!(Matcher::new("[[=a=]]", false, false).is_err());
    }

    #[test]
    fn adversarial_backreference_returns_a_bounded_execution_error() {
        let matcher = Matcher::new(r"^\(a\+\)\+b\1$", false, false).unwrap();
        let error = matcher.matches(&"a".repeat(64)).unwrap_err();
        assert!(error.to_string().contains("execution failed"), "{error}");
    }
}
