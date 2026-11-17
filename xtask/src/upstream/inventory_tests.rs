use super::*;
use crate::upstream::{Review, iso};
use anyhow::Context;
use serde_json::{Value, json};
use std::collections::VecDeque;

#[derive(Default)]
struct FakeApi {
    pages: VecDeque<Value>,
    queries: Vec<String>,
}
impl Api for FakeApi {
    fn graphql(&mut self, query: &str) -> Result<Value> {
        self.queries.push(query.to_owned());
        self.pages
            .pop_front()
            .context("unexpected inventory request")
    }
    fn rest(&mut self, _: &str) -> Result<Value> {
        anyhow::bail!("inventory must use the repository connection")
    }
}
fn page(count: u64, nodes: Vec<Value>, cursor: Option<&str>) -> Value {
    json!({"repository":{"pullRequests":{"totalCount":count,"nodes":nodes,
        "pageInfo":{"hasNextPage":cursor.is_some(),"endCursor":cursor}}}})
}
fn row(number: u64, second: i64) -> Value {
    json!({"number":number,"mergedAt":iso(second).unwrap()})
}
fn item(number: u64) -> Item {
    Item {
        id: format!("vercel/ai#{number}"),
        kind: "pull_request".into(),
        number: Some(number),
        title: "Fixture".into(),
        body: String::new(),
        source_url: format!("https://github.com/vercel/ai/pull/{number}"),
        diff_url: String::new(),
        occurred_at: iso(10).unwrap(),
        base_branch: Some("release-fixture".into()),
        head_commit: "a".repeat(40),
        merge_commit: Some("b".repeat(40)),
        source_commits: vec!["a".repeat(40)],
        source_file_count: None,
        files: vec![],
        associated_prs: vec![],
        review: Review::default(),
    }
}
fn api(pages: Vec<Value>) -> FakeApi {
    FakeApi {
        pages: pages.into(),
        ..Default::default()
    }
}

#[test]
fn empty_repository_is_a_complete_inventory() {
    let mut api = api(vec![page(0, vec![], None)]);
    reconcile(&mut api, "vercel/ai", 10, 13, &[]).unwrap();
    assert!(api.pages.is_empty());
}

#[test]
fn reconciles_inclusive_boundaries_across_every_target_branch() {
    let mut api = api(vec![
        page(4, vec![row(1, 9), row(2, 10)], Some("next")),
        page(4, vec![row(3, 13), row(4, 14)], None),
    ]);
    reconcile(&mut api, "vercel/ai", 10, 13, &[item(2), item(3)]).unwrap();
    assert!(api.pages.is_empty());
    assert!(api.queries[0].contains("states:MERGED"));
    assert!(
        !api.queries
            .iter()
            .any(|query| query.contains("baseRefName"))
    );
    assert!(api.queries[1].contains("after:\"next\""));
}

#[test]
fn paginates_beyond_searchs_thousand_result_limit_without_a_cap() {
    let count = 1101;
    let mut pages = vec![];
    for start in (1..=count).step_by(100) {
        let end = (start + 99).min(count);
        pages.push(page(
            count,
            (start..=end).map(|n| row(n, 10)).collect(),
            (end < count).then_some(format!("after-{end}")).as_deref(),
        ));
    }
    let mut api = api(pages);
    let items = (1..=count).map(item).collect::<Vec<_>>();
    reconcile(&mut api, "vercel/ai", 10, 13, &items).unwrap();
    assert_eq!(api.queries.len(), 12);
    assert!(api.pages.is_empty());
}

#[test]
fn rejects_search_omissions_and_spurious_search_rows() {
    for items in [vec![], vec![item(1), item(2)]] {
        let mut api = api(vec![page(1, vec![row(1, 10)], None)]);
        assert!(reconcile(&mut api, "vercel/ai", 10, 13, &items).is_err());
    }
}

#[test]
fn mismatch_diagnostics_identify_repository_and_bound_the_reported_pr_numbers() {
    let mut api = api(vec![page(30, (1..=30).map(|n| row(n, 10)).collect(), None)]);
    let error = reconcile(&mut api, "vercel/ai", 10, 13, &[item(99)])
        .unwrap_err()
        .to_string();
    assert!(error.contains("vercel/ai"), "{error}");
    assert!(error.contains("30 missing search PRs [1, 2, 3"), "{error}");
    assert!(error.contains("1 extra search PRs [99]"), "{error}");
    assert!(
        !error.contains("29, 30"),
        "diagnostics must be bounded: {error}"
    );
}

#[test]
fn recovery_returns_exact_missing_ids_from_one_complete_repository_enumeration() {
    let mut fixture = api(vec![
        page(4, vec![row(1, 9), row(2, 10)], Some("next")),
        page(4, vec![row(3, 13), row(4, 14)], None),
    ]);
    assert_eq!(
        missing(&mut fixture, "vercel/ai", 10, 13, &[item(3)]).unwrap(),
        [2]
    );
    assert_eq!(fixture.queries.len(), 2);
    assert!(fixture.pages.is_empty());
    assert!(
        missing(
            &mut api(vec![page(0, vec![], None)]),
            "vercel/ai",
            10,
            13,
            &[item(1)]
        )
        .is_err()
    );
}

#[test]
fn rejects_duplicate_rows_even_outside_the_interval() {
    let mut api = api(vec![
        page(2, vec![row(1, 1)], Some("next")),
        page(2, vec![row(1, 1)], None),
    ]);
    assert!(reconcile(&mut api, "vercel/ai", 10, 13, &[]).is_err());
}

#[test]
fn rejects_changed_totals_truncation_and_excess_rows() {
    for pages in [
        vec![
            page(2, vec![row(1, 10)], Some("next")),
            page(3, vec![row(2, 11)], None),
        ],
        vec![page(2, vec![row(1, 10)], None)],
        vec![page(1, vec![row(1, 10), row(2, 11)], None)],
    ] {
        assert!(reconcile(&mut api(pages), "vercel/ai", 10, 13, &[item(1), item(2)]).is_err());
    }
}

#[test]
fn rejects_missing_empty_and_repeated_cursors_or_empty_intermediate_pages() {
    let missing = json!({"repository":{"pullRequests":{"totalCount":2,"nodes":[row(1,10)],"pageInfo":{"hasNextPage":true}}}});
    for pages in [
        vec![missing],
        vec![page(2, vec![row(1, 10)], Some(""))],
        vec![
            page(3, vec![row(1, 10)], Some("next")),
            page(3, vec![row(2, 10)], Some("next")),
        ],
        vec![page(2, vec![], Some("next"))],
        vec![page(1, vec![row(1, 10)], Some("next"))],
    ] {
        assert!(reconcile(&mut api(pages), "vercel/ai", 10, 13, &[item(1)]).is_err());
    }
}

#[test]
fn refuses_invalid_merge_dates_numbers_and_repository_scope() {
    for row in [
        json!({"number":1,"mergedAt":null}),
        row(0, 10),
        json!({"number":1,"mergedAt":"invalid"}),
    ] {
        assert!(
            reconcile(
                &mut api(vec![page(1, vec![row], None)]),
                "vercel/ai",
                10,
                13,
                &[item(1)]
            )
            .is_err()
        );
    }
    assert!(reconcile(&mut FakeApi::default(), "attacker/ai", 10, 13, &[]).is_err());
    assert!(reconcile(&mut FakeApi::default(), "vercel/ai", 13, 10, &[]).is_err());
}

#[test]
fn refuses_duplicate_or_misbound_search_identities() {
    let mut wrong = item(1);
    wrong.id = "vercel/chat#1".into();
    for items in [vec![item(1), item(1)], vec![wrong]] {
        assert!(
            reconcile(
                &mut api(vec![page(1, vec![row(1, 10)], None)]),
                "vercel/ai",
                10,
                13,
                &items
            )
            .is_err()
        );
    }
}

#[test]
fn direct_commits_do_not_become_pull_requests_and_api_failure_fails_closed() {
    let mut direct = item(1);
    direct.kind = "direct_commit".into();
    direct.number = None;
    reconcile(
        &mut api(vec![page(0, vec![], None)]),
        "vercel/ai",
        10,
        13,
        &[direct],
    )
    .unwrap();
    assert!(reconcile(&mut FakeApi::default(), "vercel/ai", 10, 13, &[]).is_err());
}
