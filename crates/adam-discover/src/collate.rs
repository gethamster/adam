//! `String.prototype.localeCompare` as discovery uses it: ICU root collation, default strength.

use std::cmp::Ordering;
use std::sync::LazyLock;

use icu_collator::CollatorBorrowed;
use icu_collator::CollatorPreferences;
use icu_collator::options::CollatorOptions;

static COLLATOR: LazyLock<CollatorBorrowed<'static>> = LazyLock::new(|| {
    CollatorBorrowed::try_new(CollatorPreferences::default(), CollatorOptions::default())
        .expect("compiled collation data")
});

/// Compares two strings the way `left.localeCompare(right)` does under the ICU root locale.
pub fn locale_compare(left: &str, right: &str) -> Ordering {
    COLLATOR.compare(left, right)
}

/// Sorts a slice of strings with [`locale_compare`].
pub fn sort_locale(items: &mut [String]) {
    items.sort_by(|a, b| locale_compare(a, b));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_case_insensitively_first() {
        let mut items = vec!["b.ts".to_string(), "A.ts".to_string(), "a.ts".to_string()];
        sort_locale(&mut items);
        assert_eq!(items, ["a.ts", "A.ts", "b.ts"]);
    }

    #[test]
    fn punctuation_sorts_before_letters() {
        assert_eq!(locale_compare("a-b", "ab"), Ordering::Less);
        assert_eq!(locale_compare("intro.MD", "tools.ts"), Ordering::Less);
    }
}
