//! Bounded Node find-glob adaptation over the existing native byte matcher.
//! Generic grep includes retain their original dialect; Unicode gaps stay explicit.
use adam_definitions::BoxError;
use ferralk_glob::{Pattern, PatternOptions};

const PREFIX: &str = "__adam_find__/";
const MAX_BRANCHES: usize = 32;
const MAX_EXPANDED_BYTES: usize = 1025 * MAX_BRANCHES;

pub struct FileGlob {
    patterns: Vec<Pattern>,
    expanded_upper_bound: usize,
    negative_depth: usize,
    find: bool,
    utf16_units: bool,
    posix_class: bool,
}

impl FileGlob {
    pub fn find(pattern: &str) -> Result<Self, BoxError> {
        Self::compile(pattern, true)
    }
    pub fn include(pattern: &str) -> Result<Self, BoxError> {
        Self::compile(pattern, false)
    }

    fn compile(source: &str, find: bool) -> Result<Self, BoxError> {
        if source.len() > 1024 {
            return Err("native glob pattern exceeds the 1024-byte admission limit".into());
        }
        if find && source.contains('\0') {
            return Err("NUL is not admitted in native find glob syntax".into());
        }
        if !source.is_ascii() && (source.contains('?') || source.contains('[')) {
            return Err("non-ASCII literal/class mixtures with unit wildcards are not supported by the native Node adapter".into());
        }
        // Retain the original raw branch ceiling as well as exact expanded admission.
        structure(source, false)?;
        let alternatives = alternatives(source, find)?;
        let (expanded_upper_bound, negative_depth) = admission(&alternatives, find)?;
        let mut patterns = Vec::new();
        for alternative in alternatives {
            let text = if find {
                format!("{PREFIX}{alternative}")
            } else {
                alternative
            };
            let options = PatternOptions::walker()
                .braces(false)
                .extglob(find)
                .recursive_double_star(find)
                .match_hidden(!find)
                .escape(!find);
            patterns.push(
                Pattern::compile(text, options)
                    .map_err(|e| format!("invalid native file glob: {e}"))?,
            );
        }
        Ok(Self {
            patterns,
            expanded_upper_bound,
            negative_depth,
            find,
            utf16_units: find
                && source.is_ascii()
                && (source.contains('?') || source.contains('[')),
            posix_class: source.contains("[:"),
        })
    }

    pub fn matches(&self, candidate: &str) -> Result<bool, BoxError> {
        if candidate.len() > 4096 {
            return Err("native glob candidate exceeds the 4096-byte admission limit".into());
        }
        let width = candidate
            .len()
            .checked_add(1)
            .ok_or("native glob work budget exceeded")?;
        let mut cost = self.expanded_upper_bound;
        // Synthesized and nested negative extglobs are charged only after brace
        // expansion. Each nested negation conservatively adds another width factor.
        for _ in 0..=self.negative_depth {
            cost = cost
                .checked_mul(width)
                .ok_or("native glob work budget exceeded")?;
            if cost > 1_048_576 {
                return Err("native glob expanded matching work budget exceeded".into());
            }
        }
        if self.utf16_units && !candidate.is_ascii() && self.posix_class {
            return Err(
                "Unicode POSIX glob classes are not supported by the native Node adapter".into(),
            );
        }
        let mut bytes = if self.find {
            PREFIX.as_bytes().to_vec()
        } else {
            Vec::new()
        };
        if self.utf16_units && !candidate.is_ascii() {
            bytes.extend(
                candidate
                    .encode_utf16()
                    .map(|u| if u < 128 { u as u8 } else { 0x80 }),
            );
        } else {
            bytes.extend_from_slice(candidate.as_bytes());
        }
        Ok(self
            .patterns
            .iter()
            .any(|pattern| pattern.is_match_glob_path(&bytes)))
    }
}

fn alternatives(source: &str, find: bool) -> Result<Vec<String>, BoxError> {
    let alternatives = if find {
        // Node's find consumer uses windowsPathsNoEscape even on POSIX hosts.
        // Only pattern syntax changes; actual path bytes remain untouched.
        let mut alternatives = Vec::new();
        for arm in expand(&source.replace('\\', "/"), 0)? {
            let protected = protect_globstars(&literal_classes(&arm)?);
            for normalized in unions(&protected, 0)? {
                let normalized = collapse_stars(&normalized);
                let size = normalized.len() + normalized.bytes().filter(|b| *b == 0).count();
                if size > MAX_EXPANDED_BYTES {
                    return Err("native glob globstar projection exceeds admission".into());
                }
                append(&mut alternatives, vec![normalized.replace('\0', "**")])?;
            }
        }
        alternatives
    } else {
        vec![source.to_owned()]
    };
    Ok(alternatives)
}
fn admission(alternatives: &[String], find: bool) -> Result<(usize, usize), BoxError> {
    let mut expanded_upper_bound = 0usize;
    let mut negative_depth = 0usize;
    let mut branches = 0usize;
    for alternative in alternatives {
        let (factor, depth) = structure(alternative, find)?;
        branches = branches
            .checked_add(factor)
            .ok_or("native glob branch budget exceeded")?;
        if branches > MAX_BRANCHES {
            return Err("native glob conservative branch budget exceeds 32".into());
        }
        negative_depth = negative_depth.max(depth);
        expanded_upper_bound = expanded_upper_bound
            .checked_add(
                (alternative.len() + 1 + if find { PREFIX.len() } else { 0 })
                    .checked_mul(factor)
                    .ok_or("native glob work budget exceeded")?,
            )
            .ok_or("native glob work budget exceeded")?;
        if expanded_upper_bound > MAX_EXPANDED_BYTES {
            return Err("native glob expansion work budget exceeded".into());
        }
    }
    Ok((expanded_upper_bound, negative_depth))
}

// Expand the finite Node brace forms before the library sees any glob syntax.
// Singleton braces remain literal. Counting is applied before every Cartesian
// product/range loop, including braces inside classes and synthesized extglobs.
fn expand(source: &str, depth: usize) -> Result<Vec<String>, BoxError> {
    if depth > 8 {
        return Err("native glob brace nesting exceeds eight".into());
    }
    let Some(open) = source.find('{') else {
        return Ok(vec![source.to_owned()]);
    };
    let Some(close) = brace_close(source, open, depth)? else {
        if source[open + 1..].contains('{') {
            return Err(
                "malformed nested braces remain unsupported by the native Node adapter".into(),
            );
        }
        return Ok(vec![source.to_owned()]);
    };
    let (pre, body, post) = (
        &source[..open],
        &source[open + 1..close],
        &source[close + 1..],
    );
    let suffixes = expand(post, depth)?;
    let arms = if pre.ends_with('$') {
        vec![format!("{{{body}}}")]
    } else if let Some(range) = range(body)? {
        range
    } else {
        brace_arms(body, depth)?
    };
    products(pre, &arms, &suffixes)
}
fn brace_close(source: &str, open: usize, depth: usize) -> Result<Option<usize>, BoxError> {
    let mut nesting = 0usize;
    for (offset, byte) in source.as_bytes()[open..].iter().enumerate() {
        match byte {
            b'{' => {
                nesting += 1;
                if nesting + depth > 8 {
                    return Err("native glob brace nesting exceeds eight".into());
                }
            }
            b'}' => {
                nesting -= 1;
                if nesting == 0 {
                    return Ok(Some(open + offset));
                }
            }
            _ => {}
        }
    }
    Ok(None)
}
fn brace_arms(body: &str, depth: usize) -> Result<Vec<String>, BoxError> {
    let mut arms = Vec::new();
    let mut start = 0usize;
    let mut nesting = 0usize;
    for (index, byte) in body.bytes().enumerate() {
        match byte {
            b'{' => nesting += 1,
            b'}' => nesting -= 1,
            b',' if nesting == 0 => {
                arms.push(&body[start..index]);
                start = index + 1;
                if arms.len() >= MAX_BRANCHES {
                    return Err("native glob brace alternatives exceed 32".into());
                }
            }
            _ => {}
        }
    }
    arms.push(&body[start..]);
    let literal = arms.len() == 1;
    let mut expanded = Vec::new();
    for arm in arms {
        for inner in expand(arm, depth + 1)? {
            if expanded.len() == MAX_BRANCHES {
                return Err("native glob brace alternatives exceed 32".into());
            }
            expanded.push(if literal {
                format!("{{{inner}}}")
            } else {
                inner
            });
        }
    }
    Ok(expanded)
}
fn products(pre: &str, arms: &[String], suffixes: &[String]) -> Result<Vec<String>, BoxError> {
    let count = arms
        .len()
        .checked_mul(suffixes.len())
        .ok_or("native glob expansion budget exceeded")?;
    let bytes = arms.iter().try_fold(0usize, |total, arm| {
        suffixes.iter().try_fold(total, |total, suffix| {
            total
                .checked_add(pre.len() + arm.len() + suffix.len())
                .ok_or("native glob expansion budget exceeded")
        })
    })?;
    if count > MAX_BRANCHES || bytes > MAX_EXPANDED_BYTES {
        return Err("native glob expansion budget exceeded".into());
    }
    let mut result = Vec::with_capacity(count);
    for arm in arms {
        for suffix in suffixes {
            result.push(format!("{pre}{arm}{suffix}"));
        }
    }
    Ok(result)
}

fn range(body: &str) -> Result<Option<Vec<String>>, BoxError> {
    let parts: Vec<_> = body.split("..").collect();
    if !(2..=3).contains(&parts.len()) {
        return Ok(None);
    }
    let integer = |s: &str| {
        let s = s.strip_prefix('-').unwrap_or(s);
        !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())
    };
    let numeric = integer(parts[0]) && integer(parts[1]);
    let alpha = parts[..2]
        .iter()
        .all(|s| s.len() == 1 && s.as_bytes()[0].is_ascii_alphabetic());
    if (!numeric && !alpha) || (parts.len() == 3 && !integer(parts[2])) {
        return Ok(None);
    }
    let number = |s: &str| {
        s.parse::<i64>()
            .ok()
            .filter(|value| value.unsigned_abs() <= 9_007_199_254_740_991)
            .ok_or("native glob numeric range exceeds exact integer admission")
    };
    let (first, last) = if numeric {
        (number(parts[0])?, number(parts[1])?)
    } else {
        (
            i64::from(parts[0].as_bytes()[0]),
            i64::from(parts[1].as_bytes()[0]),
        )
    };
    let step = if parts.len() == 3 {
        number(parts[2])?
            .checked_abs()
            .ok_or("native glob range step overflow")?
    } else {
        1
    };
    if step == 0 {
        return Err("native glob range step must be nonzero".into());
    }
    let width = parts[0].len().max(parts[1].len());
    let padded = numeric
        && parts.iter().any(|s| {
            let s = s.strip_prefix('-').unwrap_or(s);
            s.len() > 1 && s.starts_with('0')
        });
    range_values(first, last, step, numeric, width, padded)
}
fn range_values(
    first: i64,
    last: i64,
    step: i64,
    numeric: bool,
    width: usize,
    padded: bool,
) -> Result<Option<Vec<String>>, BoxError> {
    let distance = first.abs_diff(last);
    let count = distance
        .checked_div(step as u64)
        .and_then(|n| n.checked_add(1))
        .ok_or("native glob numeric range overflow")?;
    if count > MAX_BRANCHES as u64 {
        return Err("native glob range alternatives exceed 32".into());
    }
    if (count as usize)
        .checked_mul(width)
        .is_none_or(|bytes| bytes > MAX_EXPANDED_BYTES)
    {
        return Err("native glob range bytes exceed admission".into());
    }
    let mut result = Vec::with_capacity(count as usize);
    let increment = if first > last { -step } else { step };
    let mut value = first;
    for index in 0..count {
        result.push(range_value(value, numeric, width, padded));
        if index + 1 < count {
            value = value
                .checked_add(increment)
                .ok_or("native glob numeric range overflow")?;
        }
    }
    Ok(Some(result))
}

fn range_value(value: i64, numeric: bool, width: usize, padded: bool) -> String {
    if !numeric {
        if value == i64::from(b'\\') {
            String::new()
        } else {
            char::from(value as u8).to_string()
        }
    } else if padded && value < 0 {
        format!(
            "-{:0width$}",
            value.unsigned_abs(),
            width = width.saturating_sub(1)
        )
    } else if padded {
        format!("{value:0width$}")
    } else {
        value.to_string()
    }
}

// Brace ranges may synthesize an unclosed class opener. Node keeps that '['
// literal; the native library reports a syntax error unless it is quoted.
fn literal_classes(source: &str) -> Result<String, BoxError> {
    let protected = classes(source);
    let literal: Vec<_> = source
        .bytes()
        .enumerate()
        .map(|(i, b)| b == b'[' && !protected[i])
        .collect();
    let size = source.len() + 2 * literal.iter().filter(|value| **value).count();
    if size > MAX_EXPANDED_BYTES {
        return Err("native glob literal projection exceeds admission".into());
    }
    let mut result = Vec::with_capacity(size);
    for (index, byte) in source.bytes().enumerate() {
        if literal[index] {
            result.extend_from_slice(b"[[]");
        } else {
            result.push(byte);
        }
    }
    Ok(String::from_utf8(result).expect("ASCII quoting preserves UTF-8"))
}

// An exact-one union can be distributed through its surrounding sequence.
// The library otherwise reads nested groups as literal text, so never hand it
// unresolved nested syntax and silently claim a successful Node match.
fn unions(source: &str, depth: usize) -> Result<Vec<String>, BoxError> {
    if depth > 8 {
        return Err("native glob extglob nesting exceeds eight".into());
    }
    let Some(open) = first_group(source) else {
        return Ok(vec![source.to_owned()]);
    };
    let Some(close) = group_close(source, open) else {
        return Ok(vec![source.to_owned()]);
    };
    let body = &source[open + 2..close];
    if (source.as_bytes()[open] == b'!' && first_group(body).is_some()) || negative_group(body) {
        return Err(
            "negative nested extglobs remain unsupported by the native Node adapter".into(),
        );
    }
    if body.contains('/') {
        return Err(
            "cross-component extglobs remain unsupported by the native Node adapter".into(),
        );
    }
    let mut arms = union_arms(&component_stars(body)?, depth)?;
    if source.as_bytes()[open] != b'@' {
        if arms.iter().any(|arm| first_group(arm).is_some()) {
            return Err(
                "non-union nested extglobs remain unsupported by the native Node adapter".into(),
            );
        }
        arms = vec![format!(
            "{}({})",
            char::from(source.as_bytes()[open]),
            arms.join("|")
        )];
    }
    let suffixes = unions(&source[close + 1..], depth)?;
    union_products(&source[..open], &arms, &suffixes)
}
fn union_products(
    pre: &str,
    arms: &[String],
    suffixes: &[String],
) -> Result<Vec<String>, BoxError> {
    let joins_group = |left: &str, right: &str| {
        left.as_bytes()
            .last()
            .is_some_and(|b| matches!(b, b'@' | b'+' | b'*' | b'?' | b'!'))
            && right.starts_with('(')
    };
    for arm in arms {
        if joins_group(pre, arm)
            || suffixes
                .iter()
                .any(|suffix| joins_group(if arm.is_empty() { pre } else { arm }, suffix))
        {
            return Err("union boundaries synthesizing extglobs remain unsupported by the native Node adapter".into());
        }
    }
    products(pre, arms, suffixes)
}
fn union_arms(body: &str, depth: usize) -> Result<Vec<String>, BoxError> {
    let mut arms = Vec::new();
    let mut start = 0usize;
    let mut nested = 0usize;
    let protected = classes(body);
    for (index, byte) in body.bytes().enumerate() {
        if protected[index] {
            continue;
        }
        match byte {
            b'(' => nested += 1,
            b')' => nested = nested.saturating_sub(1),
            b'|' if nested == 0 => {
                append(&mut arms, unions(&body[start..index], depth + 1)?)?;
                start = index + 1;
            }
            _ => {}
        }
    }
    append(&mut arms, unions(&body[start..], depth + 1)?)?;
    Ok(arms)
}
fn group_close(source: &str, open: usize) -> Option<usize> {
    let mut nested = 0usize;
    let protected = classes(source);
    for (index, byte) in source.bytes().enumerate().skip(open + 1) {
        if protected[index] {
            continue;
        }
        if byte == b'(' {
            nested += 1;
        }
        if byte == b')' {
            nested -= 1;
            if nested == 0 {
                return Some(index);
            }
        }
    }
    None
}

fn append(target: &mut Vec<String>, values: Vec<String>) -> Result<(), BoxError> {
    if target.len() + values.len() > MAX_BRANCHES
        || target.iter().chain(&values).map(String::len).sum::<usize>() > MAX_EXPANDED_BYTES
    {
        return Err("native glob union expansion exceeds admission".into());
    }
    target.extend(values);
    Ok(())
}

fn negative_group(source: &str) -> bool {
    let protected = classes(source);
    let bytes = source.as_bytes();
    bytes
        .iter()
        .copied()
        .enumerate()
        .any(|(i, b)| !protected[i] && b == b'!' && bytes.get(i + 1) == Some(&b'('))
}
fn first_group(source: &str) -> Option<usize> {
    let protected = classes(source);
    let bytes = source.as_bytes();
    bytes.iter().copied().enumerate().find_map(|(i, b)| {
        (!protected[i]
            && matches!(b, b'@' | b'+' | b'*' | b'?' | b'!')
            && bytes.get(i + 1) == Some(&b'('))
        .then_some(i)
    })
}
fn classes(source: &str) -> Vec<bool> {
    let bytes = source.as_bytes();
    let mut mask = vec![false; bytes.len()];
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'[' {
            i += 1;
            continue;
        }
        if let Some(end) = class_end(bytes, i) {
            mask[i..=end].fill(true);
            i = end + 1;
        } else {
            i += 1;
            while i < bytes.len() && bytes[i] != b'/' {
                i += 1;
            }
        }
    }
    mask
}
fn class_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    if bytes.get(i).is_some_and(|b| matches!(b, b'!' | b'^')) {
        i += 1;
    }
    if bytes.get(i) == Some(&b']') {
        i += 1;
    }
    while let Some(&byte) = bytes.get(i) {
        if byte == b'/' {
            return None;
        }
        if byte == b']' {
            return Some(i);
        }
        if byte == b'[' && bytes.get(i + 1) == Some(&b':') {
            let end = bytes[i + 2..bytes.len().min(i + 10)]
                .iter()
                .position(|b| *b == b':')
                .map(|n| i + 2 + n);
            if let Some(end) = end
                && bytes.get(end + 1) == Some(&b']')
                && [
                    b"alnum".as_slice(),
                    b"alpha",
                    b"ascii",
                    b"blank",
                    b"cntrl",
                    b"digit",
                    b"graph",
                    b"lower",
                    b"print",
                    b"punct",
                    b"space",
                    b"upper",
                    b"word",
                    b"xdigit",
                ]
                .contains(&&bytes[i + 2..end])
            {
                i = end + 2;
                continue;
            }
        }
        i += 1;
    }
    None
}
fn component_stars(source: &str) -> Result<String, BoxError> {
    let protected = classes(source);
    let bytes = source.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    for (i, b) in bytes.iter().copied().enumerate() {
        if !protected[i]
            && b == b'('
            && source.contains('|')
            && (i == 0 || !matches!(bytes[i - 1], b'@' | b'+' | b'*' | b'?' | b'!'))
        {
            return Err("literal parentheses in nested extglobs remain unsupported by the native Node adapter".into());
        }
        output.push(b);
    }
    Ok(collapse_stars(
        &String::from_utf8(output).expect("ASCII normalization preserves UTF-8"),
    ))
}

// NUL is rejected at the caller boundary and used only as internal provenance
// for original whole-component globstars. It never becomes a path/I/O operand.
fn protect_globstars(source: &str) -> String {
    let bytes = source.as_bytes();
    let mask = classes(source);
    let mut output = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if !mask[i]
            && bytes[i..].starts_with(b"**")
            && (i == 0 || bytes[i - 1] == b'/')
            && (i + 2 == bytes.len() || bytes[i + 2] == b'/')
        {
            output.push(0);
            i += 2;
            continue;
        }
        output.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(output).expect("ASCII provenance preserves UTF-8")
}
fn collapse_stars(source: &str) -> String {
    let bytes = source.as_bytes();
    let mask = classes(source);
    let mut output = Vec::with_capacity(bytes.len());
    for (i, b) in bytes.iter().copied().enumerate() {
        if !mask[i] && b == b'*' && i > 0 && bytes[i - 1] == b'*' && bytes.get(i + 1) != Some(&b'(')
        {
            continue;
        }
        output.push(b);
    }
    String::from_utf8(output).expect("ASCII star normalization preserves UTF-8")
}

fn structure(source: &str, find: bool) -> Result<(usize, usize), BoxError> {
    let bytes = source.as_bytes();
    let mut stack = Vec::new();
    let mut negative = 0usize;
    let mut max_negative = 0usize;
    let mut class = false;
    let protected = if find { classes(source) } else { Vec::new() };
    let mut factor = 1usize;
    for (index, byte) in bytes.iter().copied().enumerate() {
        if find && protected[index] {
            continue;
        }
        if !find && byte == b'[' {
            class = true;
        }
        if class {
            if byte == b']' {
                class = false;
            }
            continue;
        }
        match byte {
            b'(' if find => {
                let is_negative = index > 0 && bytes[index - 1] == b'!';
                stack.push(is_negative);
                if stack.len() > 8 {
                    return Err("native glob extglob nesting exceeds eight".into());
                }
                negative += usize::from(is_negative);
                max_negative = max_negative.max(negative);
            }
            b')' if find => {
                negative -= usize::from(stack.pop().unwrap_or(false));
            }
            b',' | b'|' => {
                factor = factor
                    .checked_mul(2)
                    .ok_or("native glob branch budget exceeded")?;
                if factor > MAX_BRANCHES {
                    return Err("native glob conservative branch budget exceeds 32".into());
                }
            }
            _ => {}
        }
    }
    Ok((factor, max_negative))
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
