use super::{collect::preserve_reviews, github::Api, *};
use serde_json::{Value, json};
use std::collections::VecDeque;

struct FakeApi {
    pages: VecDeque<Value>,
}
impl Api for FakeApi {
    fn graphql(&mut self, _: &str) -> Result<Value> {
        self.pages.pop_front().context("unexpected API request")
    }
    fn rest(&mut self, _: &str) -> Result<Value> {
        self.pages.pop_front().context("unexpected REST request")
    }
}
fn page(count: u64, nodes: Vec<Value>, next: Option<&str>) -> Value {
    json!({"search":{"issueCount":count,"nodes":nodes,"pageInfo":{"hasNextPage":next.is_some(),"endCursor":next}}})
}
fn pr(n: u64, second: i64) -> Value {
    json!({"number":n,"title":"Fix behavior","body":"Source evidence","url":format!("https://github.com/vercel/ai/pull/{n}"),"mergedAt":iso(second).unwrap(),"baseRefName":"main","headRefOid":"1111111111111111111111111111111111111111","mergeCommit":{"oid":"2222222222222222222222222222222222222222"},"changedFiles":0,"files":{"totalCount":0,"nodes":[],"pageInfo":{"hasNextPage":false}},"commits":{"totalCount":1,"nodes":[{"commit":{"oid":"1111111111111111111111111111111111111111"}}],"pageInfo":{"hasNextPage":false}}})
}
fn item() -> Item {
    let mut api = FakeApi {
        pages: VecDeque::from([page(1, vec![pr(1, 10)], None)]),
    };
    collect::pull_requests(&mut api, "vercel/ai", 10, 10)
        .unwrap()
        .remove(0)
}

#[test]
fn partitions_without_losing_boundary_seconds() {
    assert_eq!(split_window(10, 13).unwrap(), [(10, 11), (12, 13)]);
    assert!(split_window(10, 10).is_err());
}

#[test]
fn an_admitted_snapshot_requires_exact_repository_heads_and_cutoff() {
    let value = json!({"vercel/ai":"a".repeat(40),"vercel/chat":"b".repeat(40),"vercel/eve":"c".repeat(40)});
    let heads = collect::bound_heads(value.clone()).unwrap();
    let mut missing = value.clone();
    missing.as_object_mut().unwrap().remove("vercel/eve");
    assert!(collect::bound_heads(missing).is_err());
    let mut moving = value.clone();
    moving["vercel/ai"] = json!("main");
    assert!(collect::bound_heads(moving).is_err());
    let mut extra = value;
    extra["attacker/ai"] = json!("d".repeat(40));
    assert!(collect::bound_heads(extra).is_err());
    let manifest = Manifest {
        schema_version: SCHEMA,
        since: iso(1).unwrap(),
        until: iso(42).unwrap(),
        adam_base: "e".repeat(40),
        provenance: "fixture".into(),
        repositories: REPOS
            .iter()
            .map(|repo| Snapshot {
                repository: repo.to_string(),
                head: heads[*repo].clone(),
                default_branch: "main".into(),
                ledger: format!("{repo}.json"),
                merged_prs: 0,
                default_branch_commits: 0,
                collected: false,
                reviewed_through: None,
                shipped_through: None,
            })
            .collect(),
    };
    collect::validate_resume(&manifest, Some(&heads), Some(&iso(42).unwrap())).unwrap();
    assert!(collect::validate_resume(&manifest, Some(&heads), Some(&iso(43).unwrap())).is_err());
    let changed = heads
        .into_iter()
        .map(|(repo, head)| {
            (
                repo,
                if head == "a".repeat(40) {
                    "f".repeat(40)
                } else {
                    head
                },
            )
        })
        .collect();
    assert!(collect::validate_resume(&manifest, Some(&changed), Some(&iso(42).unwrap())).is_err());
}
#[test]
fn partitions_search_at_the_thousand_result_cap() {
    let mut pages = VecDeque::from([page(1001, vec![], None)]);
    for (start, count, second) in [(1, 501, 10), (502, 500, 11)] {
        let nodes: Vec<_> = (start..start + count).map(|n| pr(n, second)).collect();
        let chunks: Vec<_> = nodes.chunks(100).collect();
        for (index, chunk) in chunks.iter().enumerate() {
            let next = format!("page{index}");
            pages.push_back(page(
                count,
                chunk.to_vec(),
                (index + 1 < chunks.len()).then_some(next.as_str()),
            ));
        }
    }
    let mut api = FakeApi { pages };
    let rows = collect::pull_requests(&mut api, "vercel/ai", 10, 11).unwrap();
    assert_eq!(rows.len(), 1001);
    assert!(api.pages.is_empty());
}
#[test]
fn partitioned_search_must_reconcile_its_parent_total() {
    let mut api = FakeApi {
        pages: VecDeque::from([
            page(1000, vec![], None),
            page(1, vec![pr(1, 10)], None),
            page(1, vec![pr(2, 11)], None),
        ]),
    };
    assert!(collect::pull_requests(&mut api, "vercel/ai", 10, 11).is_err());
}
#[test]
fn includes_both_boundary_seconds_across_pages() {
    let mut api = FakeApi {
        pages: VecDeque::from([
            page(2, vec![pr(1, 10)], Some("next")),
            page(2, vec![pr(2, 13)], None),
        ]),
    };
    let rows = collect::pull_requests(&mut api, "vercel/ai", 10, 13).unwrap();
    assert_eq!(rows.len(), 2);
}
#[test]
fn rejects_incomplete_and_duplicate_search_pages() {
    for pages in [
        vec![page(2, vec![pr(1, 10)], None)],
        vec![
            page(2, vec![pr(1, 10)], Some("next")),
            page(2, vec![pr(1, 10)], None),
        ],
    ] {
        assert!(
            collect::pull_requests(
                &mut FakeApi {
                    pages: pages.into()
                },
                "vercel/ai",
                10,
                13
            )
            .is_err()
        );
    }
}
#[test]
fn backports_and_reversions_remain_distinct_pending_work() {
    let mut first = pr(1, 10);
    first["title"] = json!("Backport fix");
    let mut second = pr(2, 11);
    second["title"] = json!("Revert fix");
    let mut api = FakeApi {
        pages: VecDeque::from([page(2, vec![first, second], None)]),
    };
    let rows = collect::pull_requests(&mut api, "vercel/ai", 10, 13).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|i| i.review.status == "pending"));
}
#[test]
fn replay_preserves_review_but_refuses_changed_source_or_disappearing_work() {
    let mut old = item();
    old.review = Review {
        status: "blocked".into(),
        reason: Some("Needs actual provider qualification".into()),
        evidence: vec!["docs/qualification.md".into()],
        ..Review::default()
    };
    let rows = preserve_reviews(vec![item()], &[old.clone()]).unwrap();
    assert_eq!(rows[0].review.status, "blocked");
    let mut changed = item();
    changed.merge_commit = Some("3333333333333333333333333333333333333333".into());
    assert!(preserve_reviews(vec![changed], &[old.clone()]).is_err());
    assert!(preserve_reviews(vec![], &[old]).is_err());
}

#[test]
fn resumed_staging_keeps_newer_authoritative_dispositions() {
    let output = directory();
    let mut current = ledger();
    current.items[0].review = Review {
        status: "blocked".into(),
        reason: Some("Needs missing provider implementation".into()),
        evidence: vec![current.items[0].source_url.clone()],
        ..Review::default()
    };
    write(&output.join("ai.json"), &current).unwrap();
    let mut staged = ledger();
    collect::reconcile_current_reviews(&output, &mut staged).unwrap();
    assert_eq!(staged.items[0].review.status, "blocked");
    assert_eq!(
        staged.items[0].review.reason,
        current.items[0].review.reason
    );
    staged.items[0].head_commit = "f".repeat(40);
    assert!(collect::reconcile_current_reviews(&output, &mut staged).is_err());
    fs::remove_dir_all(output).unwrap();
}
#[test]
fn a_reason_and_source_citation_do_not_prove_implementation_or_release() {
    let mut row = item();
    row.review.status = "implemented".into();
    row.review.reason = Some("Ported change".into());
    row.review.evidence = vec!["crates/adam-model/tests/regression.rs".into()];
    assert!(review_valid(&row).is_err());
    row.review.adam_commit = Some("4444444444444444444444444444444444444444".into());
    assert!(review_valid(&row).is_ok());
    row.review.status = "pending".into();
    row.review.release = Some("https://example.invalid/release".into());
    assert!(review_valid(&row).is_err());
}

fn directory() -> std::path::PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("adam-upstream-test-{}-{nonce}", std::process::id()));
    fs::create_dir_all(&path).unwrap();
    path
}
fn ledger() -> Ledger {
    Ledger {
        schema_version: SCHEMA,
        repository: "vercel/ai".into(),
        since: iso(10).unwrap(),
        until: iso(13).unwrap(),
        head: "2222222222222222222222222222222222222222".into(),
        merged_prs: 1,
        default_branch_commits: 1,
        items: vec![item()],
    }
}
#[test]
fn retained_ledger_items_do_not_require_copied_descriptions() {
    let original = item();
    let mut retained = serde_json::to_value(&original).unwrap();
    retained.as_object_mut().unwrap().remove("body");
    retained
        .as_object_mut()
        .unwrap()
        .remove("source_file_count");
    let restored: Item = serde_json::from_value(retained).unwrap();
    assert_eq!(restored.id, original.id);
    assert_eq!(restored.source_url, original.source_url);
    assert!(restored.body.is_empty());
    assert_eq!(restored.source_file_count, None);
    assert!(
        serde_json::to_value(&restored)
            .unwrap()
            .get("source_file_count")
            .is_none()
    );
    assert!(
        serde_json::to_value(restored)
            .unwrap()
            .get("body")
            .is_none()
    );
}

#[test]
fn partial_receipts_never_certify_whole_prs() {
    let path = directory();
    let receipt = json!({"schema_version":1,"receipts":[{"id":"vercel/ai#1","source_merge_commit":"2222222222222222222222222222222222222222","coverage":"partial","review":{"status":"pending","reason":"One crate covered; others unfinished","evidence":["docs/upstream-models.md"],"adam_commit":null,"release":null}}]});
    write(&path.join("receipts/models.json"), &receipt).unwrap();
    let mut data = ledger();
    receipts::apply(&path, &mut data).unwrap();
    assert_eq!(data.items[0].review.status, "pending");
    assert_eq!(data.items[0].review.evidence, ["docs/upstream-models.md"]);
    let mut wrong = receipt.clone();
    wrong["receipts"][0]["source_merge_commit"] = json!("3333333333333333333333333333333333333333");
    write(&path.join("receipts/models.json"), &wrong).unwrap();
    assert!(receipts::apply(&path, &mut data).is_err());
    fs::remove_dir_all(path).unwrap();
}
fn write_fixture(path: &Path) -> Manifest {
    let mut snapshots = vec![];
    for repo in REPOS {
        let mut data = ledger();
        data.repository = repo.into();
        data.items[0].id = format!("{repo}#1");
        let filename = format!("{}.json", repo.split('/').next_back().unwrap());
        write(&path.join(&filename), &data).unwrap();
        snapshots.push(Snapshot {
            repository: repo.into(),
            head: data.head,
            default_branch: "main".into(),
            ledger: filename,
            merged_prs: 1,
            default_branch_commits: 1,
            collected: true,
            reviewed_through: None,
            shipped_through: None,
        });
    }
    let manifest = Manifest {
        schema_version: SCHEMA,
        since: iso(10).unwrap(),
        until: iso(13).unwrap(),
        adam_base: "4444444444444444444444444444444444444444".into(),
        provenance: "conservative fixture".into(),
        repositories: snapshots,
    };
    write(&path.join("manifest.json"), &manifest).unwrap();
    manifest
}

#[test]
fn completion_and_watermarks_cannot_skip_pending_or_blocked_work() {
    let path = directory();
    let mut manifest = write_fixture(&path);
    assert!(check(&path).is_ok());
    assert!(report(&path, true).is_err());
    manifest.repositories[0].reviewed_through = Some(manifest.repositories[0].head.clone());
    write(&path.join("manifest.json"), &manifest).unwrap();
    assert!(check(&path).is_err());
    manifest.repositories[0].reviewed_through = None;
    manifest.repositories[0].shipped_through = Some(manifest.repositories[0].head.clone());
    write(&path.join("manifest.json"), &manifest).unwrap();
    assert!(check(&path).is_err());
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn follows_changed_file_pages_instead_of_accepting_a_truncated_diff() {
    let file = json!({"path":"src/one.ts","additions":1,"deletions":0,"changeType":"MODIFIED"});
    let mut source = pr(1, 10);
    source["changedFiles"] = json!(2);
    source["files"] = json!({"totalCount":2,"nodes":[file.clone()],"pageInfo":{"hasNextPage":true,"endCursor":"first"}});
    let mut second = file;
    second["path"] = json!("src/two.ts");
    let next = json!({"repository":{"pullRequest":{"files":{"totalCount":2,"nodes":[second],"pageInfo":{"hasNextPage":false}}}}});
    let mut api = FakeApi {
        pages: VecDeque::from([page(1, vec![source], None), next]),
    };
    let result = collect::pull_requests(&mut api, "vercel/ai", 10, 10).unwrap();
    assert_eq!(result[0].files.len(), 2);
    assert_eq!(result[0].source_file_count, Some(2));
    assert_eq!(result[0].review.status, "pending");
    assert!(api.pages.is_empty());
}

fn capped_file_source() -> Item {
    let mut source = pr(1, 10);
    source["changedFiles"] = json!(4205);
    let mut pages = VecDeque::new();
    for index in 0..30 {
        let files: Vec<_> = (index * 100..(index + 1) * 100)
            .map(|n| json!({"path":format!("src/{n}.ts"),"additions":1,"deletions":0,"changeType":"MODIFIED"}))
            .collect();
        let connection = json!({"totalCount":3000,"nodes":files,
            "pageInfo":{"hasNextPage":index < 29,"endCursor":format!("page{index}")}});
        if index == 0 {
            source["files"] = connection;
            pages.push_back(page(1, vec![source.clone()], None));
        } else {
            pages.push_back(json!({"repository":{"pullRequest":{"files":connection}}}));
        }
    }
    let mut api = FakeApi { pages };
    let row = collect::pull_requests(&mut api, "vercel/ai", 10, 10)
        .unwrap()
        .remove(0);
    assert!(api.pages.is_empty());
    row
}

#[test]
fn changed_files_detects_a_complete_but_capped_graphql_connection() {
    let row = capped_file_source();
    assert_eq!(row.files.len(), 3000);
    assert_eq!(row.source_file_count, Some(4205));
    assert_eq!(row.review.status, "blocked");
    let reason = row.review.reason.as_deref().unwrap();
    assert!(reason.contains("4205") && reason.contains("3000"));
    assert_eq!(
        row.review.evidence.as_slice(),
        std::slice::from_ref(&row.diff_url)
    );
    assert!(review_valid(&row).is_ok());
}

#[test]
fn older_dispositions_cannot_erase_a_detected_source_file_gap() {
    let incoming = capped_file_source();
    let mut previous = incoming.clone();
    previous.source_file_count = None;
    previous.review = Review {
        status: "inapplicable".into(),
        reason: Some("Earlier review without a full file inventory".into()),
        evidence: vec![previous.source_url.clone()],
        ..Review::default()
    };
    let rows = preserve_reviews(vec![incoming.clone()], &[previous]).unwrap();
    assert_eq!(rows[0].review.status, "blocked");
    assert_eq!(rows[0].review.reason, incoming.review.reason);
}

#[test]
fn preserves_a_recovered_full_inventory_when_the_same_source_is_capped_again() {
    let incoming = capped_file_source();
    let mut previous = incoming.clone();
    previous.files.extend((3000..4205).map(|n| Change {
        path: format!("src/{n}.ts"),
        additions: 1,
        deletions: 0,
        change_type: "MODIFIED".into(),
    }));
    previous.review = Review::default();
    let rows = preserve_reviews(vec![incoming.clone()], &[previous.clone()]).unwrap();
    assert_eq!(rows[0].files.len(), 4205);
    assert_eq!(rows[0].review.status, "pending");

    let mut changed = incoming;
    changed.files[0].additions += 1;
    let rows = preserve_reviews(vec![changed], &[previous]).unwrap();
    assert_eq!(rows[0].files.len(), 3000);
    assert_eq!(rows[0].review.status, "blocked");
}

#[test]
fn integrity_check_and_complete_receipts_cannot_certify_missing_source_files() {
    let path = directory();
    write_fixture(&path);
    let mut data = ledger();
    data.items = vec![capped_file_source()];
    write(&path.join("ai.json"), &data).unwrap();
    assert!(check(&path).is_ok());
    data.items[0].review.status = "inapplicable".into();
    write(&path.join("ai.json"), &data).unwrap();
    assert!(
        check(&path)
            .unwrap_err()
            .to_string()
            .contains("expected 4205, collected 3000")
    );
    data.items[0].review.status = "blocked".into();
    write(&path.join("ai.json"), &data).unwrap();
    let receipt = json!({"schema_version":1,"receipts":[{"id":"vercel/ai#1",
        "source_merge_commit":data.items[0].merge_commit,"coverage":"complete",
        "review":{"status":"inapplicable","reason":"Earlier full review",
        "evidence":["docs/qualification.md"],"adam_commit":null,"release":null}}]});
    write(&path.join("receipts/review.json"), &receipt).unwrap();
    assert!(
        check(&path)
            .unwrap_err()
            .to_string()
            .contains("expected 4205, collected 3000")
    );
    fs::remove_dir_all(path).unwrap();
}

fn truncated_commit_source() -> Value {
    let mut source = pr(1, 10);
    source["baseRefOid"] = json!("a".repeat(40));
    source["commits"]["totalCount"] = json!(101);
    source
}

fn comparison_page(ids: &[String], total: usize) -> Value {
    json!({
        "base_commit": {"sha": "a".repeat(40)},
        "total_commits": total,
        "commits": ids.iter().map(|id| json!({"sha": id})).collect::<Vec<_>>()
    })
}

#[test]
fn recovers_truncated_pr_commits_from_every_exact_comparison_page() {
    let head = "1".repeat(40);
    let mut ids: Vec<_> = (1..=100).map(|n| format!("{n:040x}")).collect();
    ids.push(head.clone());
    let mut api = FakeApi {
        pages: VecDeque::from([
            page(1, vec![truncated_commit_source()], None),
            comparison_page(&ids[..100], 101),
            comparison_page(&ids[100..], 101),
        ]),
    };
    let rows = collect::pull_requests(&mut api, "vercel/ai", 10, 10).unwrap();
    assert_eq!(rows[0].source_commits, ids);
    assert_eq!(rows[0].head_commit, head);
    assert!(api.pages.is_empty());
}

#[test]
fn comparison_recovery_rejects_changed_counts_duplicates_and_missing_observations() {
    let head = "1".repeat(40);
    let ids: Vec<_> = (1..=101).map(|n| format!("{n:040x}")).collect();
    let cases = [
        vec![comparison_page(&ids[..100], 102)],
        vec![comparison_page(&vec![head.clone(); 100], 101)],
        vec![
            comparison_page(&ids[..100], 101),
            comparison_page(&ids[100..], 101),
        ],
        vec![comparison_page(&ids[..100], 101), comparison_page(&[], 101)],
    ];
    for pages in cases {
        let mut api = FakeApi {
            pages: std::iter::once(page(1, vec![truncated_commit_source()], None))
                .chain(pages)
                .collect(),
        };
        assert!(collect::pull_requests(&mut api, "vercel/ai", 10, 10).is_err());
    }
}
#[test]
fn detects_direct_commits_from_associations_instead_of_message_titles() {
    let direct = json!({"oid":"1111111111111111111111111111111111111111","message":"Fix behavior (#999)","url":"https://github.com/vercel/ai/commit/1111111111111111111111111111111111111111","committedDate":iso(10).unwrap(),"associatedPullRequests":{"totalCount":0,"nodes":[],"pageInfo":{"hasNextPage":false}}});
    let mut merged = direct.clone();
    merged["oid"] = json!("2222222222222222222222222222222222222222");
    merged["associatedPullRequests"] = json!({"totalCount":1,"nodes":[{"number":1,"mergedAt":iso(10).unwrap()}],"pageInfo":{"hasNextPage":false}});
    let history = json!({"repository":{"object":{"history":{"totalCount":2,"nodes":[direct,merged],"pageInfo":{"hasNextPage":false}}}}});
    let files = json!({"files":[{"filename":"src/fix.ts","additions":1,"deletions":0,"status":"modified"}]});
    let mut api = FakeApi {
        pages: VecDeque::from([history, files]),
    };
    let (rows, count) = collect::direct_commits(
        &mut api,
        "vercel/ai",
        "2222222222222222222222222222222222222222",
        &iso(10).unwrap(),
        &iso(13).unwrap(),
    )
    .unwrap();
    assert_eq!(count, 2);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].kind, "direct_commit");
    assert_eq!(rows[0].files.len(), 1);
}

#[test]
fn prebaseline_pr_associations_cannot_hide_a_commit_inside_the_interval() {
    let commit = json!({"oid":"1".repeat(40),"message":"Later direct source","url":format!("https://github.com/vercel/ai/commit/{}","1".repeat(40)),"committedDate":iso(10).unwrap(),"associatedPullRequests":{"totalCount":1,"nodes":[{"number":1,"mergedAt":iso(9).unwrap()}],"pageInfo":{"hasNextPage":false}}});
    let history = json!({"repository":{"object":{"history":{"totalCount":1,"nodes":[commit],"pageInfo":{"hasNextPage":false}}}}});
    let files = json!({"files":[{"filename":"src/fix.ts","additions":1,"deletions":0,"status":"modified"}]});
    let mut api = FakeApi {
        pages: VecDeque::from([history, files]),
    };
    let (rows, count) = collect::direct_commits(
        &mut api,
        "vercel/ai",
        &"1".repeat(40),
        &iso(10).unwrap(),
        &iso(13).unwrap(),
    )
    .unwrap();
    assert_eq!(count, 1);
    assert_eq!(rows.len(), 1);
}

#[test]
fn recovers_search_omissions_from_the_independent_merged_connection() {
    let mut current = ledger();
    let merged = json!({"repository":{"pullRequests":{"totalCount":2,"nodes":[{"number":1,"mergedAt":iso(10).unwrap()},{"number":2,"mergedAt":iso(11).unwrap()}],"pageInfo":{"hasNextPage":false}}}});
    let recovered = json!({"repository":{"pullRequest":pr(2,11)}});
    let mut api = FakeApi {
        pages: VecDeque::from([merged, recovered]),
    };
    collect::recover_search_omissions(&mut api, &mut current).unwrap();
    assert_eq!(current.merged_prs, 2);
    assert_eq!(current.items[1].id, "vercel/ai#2");
    assert_eq!(current.items[1].review.status, "pending");
    assert!(api.pages.is_empty());
}

#[test]
fn empty_stacked_pr_metadata_is_a_blocker_not_a_claim_of_no_changes() {
    let mut source = pr(1, 10);
    source["commits"] = json!({"totalCount":0,"nodes":[],"pageInfo":{"hasNextPage":false}});
    let mut api = FakeApi {
        pages: VecDeque::from([page(1, vec![source], None)]),
    };
    let rows = collect::pull_requests(&mut api, "vercel/ai", 10, 10).unwrap();
    assert_eq!(rows[0].review.status, "blocked");
    assert!(rows[0].source_commits.is_empty());
    assert!(review_valid(&rows[0]).is_ok());
}

#[test]
fn recovers_empty_stacked_pr_metadata_from_its_immutable_merge_commit() {
    let mut source = pr(1, 10);
    source["commits"] = json!({"totalCount":0,"nodes":[],"pageInfo":{"hasNextPage":false}});
    let merge = "2222222222222222222222222222222222222222";
    let commit = json!({"sha":merge,"parents":[{"sha":"3333333333333333333333333333333333333333"}],
        "files":[{"filename":"src/approval.ts","additions":2,"deletions":1,"status":"modified"}]});
    let mut api = FakeApi {
        pages: VecDeque::from([page(1, vec![source], None), commit]),
    };
    let rows = collect::pull_requests(&mut api, "vercel/ai", 10, 10).unwrap();
    assert_eq!(rows[0].source_commits, vec![merge]);
    assert_eq!(rows[0].files[0].path, "src/approval.ts");
    assert_eq!(rows[0].source_file_count, Some(1));
    assert_eq!(rows[0].review.status, "pending");
}
