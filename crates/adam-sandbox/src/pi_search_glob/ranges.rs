//! Numeric and ASCII brace ranges for the bounded native find matcher.
use super::{MAX_BRANCHES, MAX_EXPANDED_BYTES};
use adam_definitions::BoxError;

pub(super) fn range(body: &str) -> Result<Option<Vec<String>>, BoxError> {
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
