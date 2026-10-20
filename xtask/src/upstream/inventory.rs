//! Reconcile search against the repository's complete merged pull-request connection.
use super::{
    Item, REPOS,
    github::{Api, array, next_cursor, number, quoted, string},
    timestamp,
};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeSet;

#[cfg(test)]
pub(super) fn reconcile(
    api: &mut impl Api,
    repo: &str,
    lo: i64,
    hi: i64,
    items: &[Item],
) -> Result<()> {
    let missing = missing(api, repo, lo, hi, items)?;
    ensure!(
        missing.is_empty(),
        "{repo}: merged inventory differs from search: {} missing search PRs {:?} and 0 extra search PRs [] (first 10 numbers shown)",
        missing.len(),
        missing.iter().take(10).collect::<Vec<_>>()
    );
    Ok(())
}

/// Returns recoverable search omissions only after the independent repository connection
/// is complete. Search extras and malformed or unstable inventories still fail closed.
pub(super) fn missing(
    api: &mut impl Api,
    repo: &str,
    lo: i64,
    hi: i64,
    items: &[Item],
) -> Result<Vec<u64>> {
    ensure!(REPOS.contains(&repo), "unexpected inventory repository");
    ensure!(lo <= hi, "reversed inventory interval");
    let expected = search_numbers(repo, items)?;
    let (owner, name) = repo.split_once('/').context("inventory repository")?;
    let mut cursor: Option<String> = None;
    let mut cursors = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut covered = BTreeSet::new();
    let mut total = None;
    loop {
        let after = cursor
            .as_ref()
            .map(|cursor| format!(",after:{}", quoted(cursor)))
            .unwrap_or_default();
        // Creation order is stable when older merged PRs are edited during a scan. No base
        // branch filter or search index participates in this independent inventory.
        let query = format!(
            "query{{repository(owner:{},name:{}){{pullRequests(states:MERGED,first:100,orderBy:{{field:CREATED_AT,direction:ASC}}{after}){{totalCount pageInfo{{hasNextPage endCursor}} nodes{{number mergedAt}}}}}}}}",
            quoted(owner),
            quoted(name)
        );
        let data = api.graphql(&query)?;
        let page = &data["repository"]["pullRequests"];
        let count = usize::try_from(number(page, "totalCount")?)
            .context("inventory count exceeds platform bounds")?;
        ensure!(
            total.is_none_or(|previous| previous == count),
            "merged inventory changed during pagination"
        );
        total = Some(count);
        let nodes = array(page, "nodes")?;
        ensure!(
            nodes.len() <= 100,
            "merged inventory page exceeds its requested size"
        );
        for node in nodes {
            let number = number(node, "number")?;
            ensure!(
                number > 0 && seen.insert(number),
                "duplicate or invalid merged inventory PR"
            );
            let merged = timestamp(string(node, "mergedAt")?)?;
            if (lo..=hi).contains(&merged) {
                covered.insert(number);
            }
        }
        ensure!(
            seen.len() <= count,
            "merged inventory exceeds its declared count"
        );
        cursor = next_cursor(page)?;
        match &cursor {
            Some(cursor) => ensure!(
                !cursor.is_empty()
                    && cursors.insert(cursor.clone())
                    && !nodes.is_empty()
                    && seen.len() < count,
                "merged inventory has a missing, repeated or excessive page cursor"
            ),
            None => {
                ensure!(
                    seen.len() == count,
                    "merged inventory pagination is incomplete"
                );
                break;
            }
        }
    }
    ensure!(
        expected.is_subset(&covered),
        "{repo}: merged inventory differs from search: {} missing search PRs {:?} and {} extra search PRs {:?} (first 10 numbers shown)",
        covered.difference(&expected).count(),
        covered.difference(&expected).take(10).collect::<Vec<_>>(),
        expected.difference(&covered).count(),
        expected.difference(&covered).take(10).collect::<Vec<_>>()
    );
    Ok(covered.difference(&expected).copied().collect())
}

fn search_numbers(repo: &str, items: &[Item]) -> Result<BTreeSet<u64>> {
    let mut numbers = BTreeSet::new();
    for item in items.iter().filter(|item| item.kind == "pull_request") {
        let number = item.number.context("search PR lacks its number")?;
        ensure!(
            number > 0 && item.id == format!("{repo}#{number}") && numbers.insert(number),
            "search inventory contains a duplicate or misbound PR identity"
        );
    }
    Ok(numbers)
}

#[cfg(test)]
#[path = "inventory_tests.rs"]
mod tests;
