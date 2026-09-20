//! Resolving an authored usage cap against an inherited one
//! (`execution/run-session-limits.ts`).
//!
//! `None` is "unset" and `Some(None)` is the authored "uncapped". Uncapped only holds before
//! inheritance: an actual inherited cap still bounds the child.

/// One usage cap: absent, explicitly uncapped, or a value.
pub type UsageLimit<T> = Option<Option<T>>;

/// Resolves `configured` against `inherited`, taking the tighter of the two.
pub fn resolve_inherited_token_limit<T: PartialOrd + Copy>(
    configured: UsageLimit<T>,
    inherited: UsageLimit<T>,
) -> UsageLimit<T> {
    let Some(inherited) = inherited else {
        return configured;
    };
    let Some(inherited) = inherited else {
        // The parent is uncapped: the child's own cap stands, or it is uncapped too.
        return Some(configured.flatten());
    };
    match configured.flatten() {
        None => Some(Some(inherited)),
        Some(configured) if configured < inherited => Some(Some(configured)),
        Some(_) => Some(Some(inherited)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unset_inherited_cap_keeps_the_configured_one() {
        assert_eq!(
            resolve_inherited_token_limit(Some(Some(10u64)), None),
            Some(Some(10))
        );
        assert_eq!(resolve_inherited_token_limit::<u64>(None, None), None);
        assert_eq!(
            resolve_inherited_token_limit::<u64>(Some(None), None),
            Some(None)
        );
    }

    #[test]
    fn an_uncapped_parent_leaves_the_child_to_its_own_cap() {
        assert_eq!(
            resolve_inherited_token_limit(Some(Some(10u64)), Some(None)),
            Some(Some(10))
        );
        assert_eq!(
            resolve_inherited_token_limit::<u64>(None, Some(None)),
            Some(None)
        );
    }

    #[test]
    fn an_inherited_cap_bounds_the_child() {
        assert_eq!(
            resolve_inherited_token_limit(None, Some(Some(10u64))),
            Some(Some(10))
        );
        assert_eq!(
            resolve_inherited_token_limit(Some(None), Some(Some(10u64))),
            Some(Some(10))
        );
        assert_eq!(
            resolve_inherited_token_limit(Some(Some(5u64)), Some(Some(10))),
            Some(Some(5))
        );
        assert_eq!(
            resolve_inherited_token_limit(Some(Some(50u64)), Some(Some(10))),
            Some(Some(10))
        );
    }
}
