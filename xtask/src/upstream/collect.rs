use super::github::{Api, Github, array, next_cursor, number, quoted, string};
use super::{
    Change, Item, Ledger, Manifest, REPOS, Review, SCHEMA, Snapshot, check, iso, read, sha,
    split_window, timestamp, write,
};
use anyhow::{Context, Result, ensure};
use chrono::Utc;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
};

const FIELDS: &str = "number title body url mergedAt baseRefName baseRefOid headRefOid mergeCommit{oid} changedFiles files(first:100){totalCount pageInfo{hasNextPage endCursor} nodes{path additions deletions changeType}} commits(first:100){totalCount pageInfo{hasNextPage endCursor} nodes{commit{oid}}}";

pub(super) fn bound_heads(value: Value) -> Result<BTreeMap<String, String>> {
    let heads: BTreeMap<String, String> = serde_json::from_value(value)?;
    ensure!(
        heads.len() == REPOS.len()
            && REPOS
                .iter()
                .all(|repo| heads.get(*repo).is_some_and(|head| sha(head))),
        "bound heads must name exactly the three upstream repositories with immutable commit SHAs"
    );
    Ok(heads)
}

pub(super) fn validate_resume(
    manifest: &Manifest,
    heads: Option<&BTreeMap<String, String>>,
    until: Option<&str>,
) -> Result<()> {
    if let Some(until) = until {
        ensure!(
            timestamp(&manifest.until)? == timestamp(until)?,
            "resume cutoff differs from frozen checkpoint"
        );
    }
    if let Some(heads) = heads {
        ensure!(
            manifest.repositories.len() == REPOS.len()
                && manifest
                    .repositories
                    .iter()
                    .all(|source| heads.get(&source.repository) == Some(&source.head)),
            "resume heads differ from admitted snapshot"
        );
    }
    Ok(())
}

pub(super) fn run(
    output: &Path,
    since: &str,
    until: Option<&str>,
    resume: bool,
    heads_file: Option<&Path>,
) -> Result<()> {
    ensure!(
        heads_file.is_none() || until.is_some(),
        "--heads-file requires its admitted --until cutoff"
    );
    let heads = heads_file
        .map(|path| read(path).and_then(bound_heads))
        .transpose()?;
    let checkpoint = output.join("collection.json");
    let mut api = Github;
    let mut manifest: Manifest = if resume {
        let frozen = read(&checkpoint).context("no frozen collection to resume")?;
        validate_resume(&frozen, heads.as_ref(), until)?;
        frozen
    } else {
        let until = until
            .map(str::to_string)
            .unwrap_or(iso(Utc::now().timestamp())?);
        ensure!(
            timestamp(since)? <= timestamp(&until)?,
            "reversed upstream interval"
        );
        ensure!(
            timestamp(&until)? <= Utc::now().timestamp(),
            "upstream cutoff is in the future"
        );
        let git = Command::new("git").args(["rev-parse", "HEAD"]).output()?;
        ensure!(git.status.success(), "resolve Adam source revision");
        let adam_base = String::from_utf8(git.stdout)?.trim().to_string();
        ensure!(sha(&adam_base), "invalid Adam base");
        let mut repositories = vec![];
        for repo in REPOS {
            let metadata = api.rest(&format!("repos/{repo}"))?;
            let branch = string(&metadata, "default_branch")?;
            let reference = heads
                .as_ref()
                .map(|heads| heads[repo].as_str())
                .unwrap_or(branch);
            let head = api.rest(&format!("repos/{repo}/commits/{reference}"))?;
            if heads.is_some() {
                ensure!(
                    string(&head, "sha")? == reference,
                    "upstream commit differs from admitted head"
                );
            } else {
                ensure!(
                    timestamp(string(&head["commit"]["committer"], "date")?)? <= timestamp(&until)?,
                    "current upstream head is newer than the requested cutoff; use --heads-file or --resume for frozen heads"
                );
            }
            repositories.push(Snapshot {
                repository: repo.into(),
                head: string(&head, "sha")?.into(),
                default_branch: branch.into(),
                ledger: format!("{}.json", repo.split('/').next_back().context("repo")?),
                merged_prs: 0,
                default_branch_commits: 0,
                collected: false,
                reviewed_through: None,
                shipped_through: None,
            });
        }
        let frozen = Manifest {schema_version: SCHEMA, since: since.into(), until, adam_base, provenance: "Original Adam port began 2026-09-20; no complete upstream SHA baseline was retained. This conservative interval does not certify earlier capability parity.".into(), repositories};
        write(&checkpoint, &frozen)?;
        frozen
    };
    ensure!(
        manifest.schema_version == SCHEMA,
        "unsupported collection checkpoint"
    );
    let stage = output
        .join(".collection")
        .join(manifest.until.replace(':', "-"));
    for snapshot in &mut manifest.repositories {
        let staged = stage.join(&snapshot.ledger);
        let mut ledger: Ledger = if resume && staged.exists() {
            let ledger: Ledger = read(&staged)?;
            ensure!(
                ledger.repository == snapshot.repository
                    && ledger.head == snapshot.head
                    && ledger.since == manifest.since
                    && ledger.until == manifest.until,
                "staged collection differs from frozen checkpoint"
            );
            ledger
        } else {
            eprintln!(
                "Collecting {} at {} through {}",
                snapshot.repository, snapshot.head, manifest.until
            );
            let mut items = pull_requests(
                &mut api,
                &snapshot.repository,
                timestamp(&manifest.since)?,
                timestamp(&manifest.until)?,
            )?;
            let merged_prs = items.len();
            let (direct, default_branch_commits) = direct_commits(
                &mut api,
                &snapshot.repository,
                &snapshot.head,
                &manifest.since,
                &manifest.until,
            )?;
            items.extend(direct);
            items.sort_by(|a, b| (&a.occurred_at, &a.id).cmp(&(&b.occurred_at, &b.id)));
            let ledger = Ledger {
                schema_version: SCHEMA,
                repository: snapshot.repository.clone(),
                since: manifest.since.clone(),
                until: manifest.until.clone(),
                head: snapshot.head.clone(),
                merged_prs,
                default_branch_commits,
                items,
            };
            write(&staged, &ledger)?;
            ledger
        };
        for item in &mut ledger.items {
            if item.source_commits.is_empty() {
                recover_stacked_source(&mut api, &snapshot.repository, item);
            }
        }
        if resume {
            let (direct, count) = direct_commits(
                &mut api,
                &snapshot.repository,
                &snapshot.head,
                &manifest.since,
                &manifest.until,
            )?;
            ledger.items.retain(|item| item.kind != "direct_commit");
            ledger.items.extend(direct);
            ledger.default_branch_commits = count;
        }
        recover_search_omissions(&mut api, &mut ledger)?;
        reconcile_current_reviews(output, &mut ledger)?;
        snapshot.merged_prs = ledger.merged_prs;
        snapshot.default_branch_commits = ledger.default_branch_commits;
        snapshot.collected = true;
        write(&staged, &ledger)?;
        write(&output.join(&snapshot.ledger), &ledger)?;
    }
    write(&output.join("manifest.json"), &manifest)?;
    check(output)?;
    fs::remove_file(checkpoint)?;
    eprintln!("Collection complete; review and release progress remain evidence-driven.");
    Ok(())
}

pub(super) fn recover_search_omissions(api: &mut impl Api, ledger: &mut Ledger) -> Result<()> {
    let lo = timestamp(&ledger.since)?;
    let hi = timestamp(&ledger.until)?;
    let missing = super::inventory::missing(api, &ledger.repository, lo, hi, &ledger.items)?;
    let (owner, name) = ledger.repository.split_once('/').context("repository")?;
    for n in missing {
        let data = api.graphql(&format!(
            "query{{repository(owner:{},name:{}){{pullRequest(number:{n}){{{FIELDS}}}}}}}",
            quoted(owner),
            quoted(name)
        ))?;
        let node = &data["repository"]["pullRequest"];
        ensure!(
            number(node, "number")? == n
                && (lo..=hi).contains(&timestamp(string(node, "mergedAt")?)?),
            "recovered PR differs from immutable collection interval"
        );
        let item = pull_request(api, &ledger.repository, node)?;
        eprintln!("Recovered search omission {}", item.id);
        ledger.items.push(item);
    }
    ledger.merged_prs = ledger
        .items
        .iter()
        .filter(|item| item.kind == "pull_request")
        .count();
    ledger
        .items
        .sort_by(|a, b| (&a.occurred_at, &a.id).cmp(&(&b.occurred_at, &b.id)));
    Ok(())
}

pub(super) fn reconcile_current_reviews(output: &Path, ledger: &mut Ledger) -> Result<()> {
    let current = output.join(format!(
        "{}.json",
        ledger
            .repository
            .split('/')
            .next_back()
            .context("repository name")?
    ));
    if current.exists() {
        let previous: Ledger = read(&current)?;
        ensure!(
            previous.repository == ledger.repository,
            "authoritative ledger repository mismatch"
        );
        ledger.items = preserve_reviews(std::mem::take(&mut ledger.items), &previous.items)?;
    }
    Ok(())
}

pub(super) fn preserve_reviews(mut incoming: Vec<Item>, previous: &[Item]) -> Result<Vec<Item>> {
    let prior: BTreeMap<_, _> = previous.iter().map(|item| (&item.id, item)).collect();
    for item in &mut incoming {
        if let Some(old) = prior.get(&item.id) {
            ensure!(
                old.head_commit == item.head_commit
                    && old.merge_commit == item.merge_commit
                    && old.source_commits == item.source_commits,
                "upstream source identity changed for {}; review cannot be reused",
                item.id
            );
            if let Some(expected) = item.source_file_count
                && item.files.len() != expected
                && old.source_file_count == Some(expected)
                && old.files.len() == expected
            {
                let known: BTreeMap<_, _> = old
                    .files
                    .iter()
                    .map(|file| (file.path.as_str(), file))
                    .collect();
                if item.files.iter().all(|file| {
                    known.get(file.path.as_str()).is_some_and(|previous| {
                        previous.additions == file.additions
                            && previous.deletions == file.deletions
                            && previous.change_type == file.change_type
                    })
                }) {
                    item.files = old.files.clone();
                }
            }
            if item
                .source_file_count
                .is_none_or(|count| count == item.files.len())
            {
                item.review = old.review.clone();
            }
        }
    }
    // A narrower interval or disappearing search row must not silently discard unfinished work.
    let ids: BTreeSet<_> = incoming.iter().map(|item| item.id.clone()).collect();
    ensure!(
        previous.iter().all(|item| ids.contains(&item.id)),
        "new collection would discard prior upstream records; preserve the original baseline"
    );
    Ok(incoming)
}

pub(super) fn pull_requests(api: &mut impl Api, repo: &str, lo: i64, hi: i64) -> Result<Vec<Item>> {
    let rows = collect_window(api, repo, lo, hi)?;
    let unique: BTreeSet<_> = rows.iter().map(|item| &item.id).collect();
    ensure!(
        unique.len() == rows.len(),
        "duplicate PR across search pages or partitions"
    );
    Ok(rows)
}

fn collect_window(api: &mut impl Api, repo: &str, start: i64, end: i64) -> Result<Vec<Item>> {
    let search = format!(
        "repo:{repo} is:pr is:merged merged:{}..{} sort:created-asc",
        iso(start)?,
        iso(end)?
    );
    let mut cursor = None;
    let mut expected = None;
    let mut result = vec![];
    let mut cursors = BTreeSet::new();
    loop {
        let after = cursor
            .as_ref()
            .map(|c: &String| format!(",after:{}", quoted(c)))
            .unwrap_or_default();
        let query = "query{search(query:$SEARCH,type:ISSUE,first:100$AFTER){issueCount pageInfo{hasNextPage endCursor} nodes{...on PullRequest{$FIELDS}}}}"
            .replace("$SEARCH", &quoted(&search)).replace("$AFTER", &after).replace("$FIELDS", FIELDS);
        let data = api.graphql(&query)?;
        let page = &data["search"];
        let total = number(page, "issueCount")? as usize;
        if total >= 1000 {
            for (lo, hi) in split_window(start, end)? {
                result.extend(collect_window(api, repo, lo, hi)?);
            }
            ensure!(
                result.len() == total,
                "partitioned GitHub search does not reconcile with parent total"
            );
            return Ok(result);
        }
        ensure!(
            expected.is_none_or(|n| n == total),
            "GitHub search changed during paging; restart frozen collection"
        );
        expected = Some(total);
        for node in array(page, "nodes")? {
            let item = pull_request(api, repo, node)?;
            ensure!(
                (start..=end).contains(&timestamp(&item.occurred_at)?),
                "search returned PR outside requested interval"
            );
            result.push(item);
        }
        cursor = next_cursor(page)?;
        if let Some(cursor) = cursor.as_ref() {
            ensure!(
                cursors.insert(cursor.clone()) && result.len() < total,
                "repeated or excessive GitHub search page"
            );
        } else {
            ensure!(result.len() == total, "incomplete merged-PR search");
            return Ok(result);
        }
    }
}

fn connection(
    api: &mut impl Api,
    repo: &str,
    n: u64,
    node: &Value,
    key: &str,
    fields: &str,
) -> Result<Vec<Value>> {
    let mut current = node[key].clone();
    let total = number(&current, "totalCount")? as usize;
    let mut values = array(&current, "nodes")?.clone();
    let (owner, name) = repo.split_once('/').context("repository")?;
    let mut cursors = BTreeSet::new();
    while let Some(cursor) = next_cursor(&current)? {
        ensure!(
            cursors.insert(cursor.clone()),
            "repeated GitHub connection cursor"
        );
        let query = "query{repository(owner:$OWNER,name:$NAME){pullRequest(number:$NUMBER){$KEY(first:100,after:$CURSOR){totalCount pageInfo{hasNextPage endCursor} nodes{$FIELDS}}}}}"
            .replace("$OWNER", &quoted(owner)).replace("$NAME", &quoted(name)).replace("$NUMBER", &n.to_string())
            .replace("$KEY", key).replace("$CURSOR", &quoted(&cursor)).replace("$FIELDS", fields);
        current = api.graphql(&query)?["repository"]["pullRequest"][key].clone();
        ensure!(
            number(&current, "totalCount")? as usize == total,
            "PR connection changed during collection"
        );
        values.extend(array(&current, "nodes")?.clone());
    }
    if key == "commits" && values.len() < total {
        return compare_commit_nodes(api, repo, node, total, &values);
    }
    ensure!(
        values.len() == total,
        "truncated PR {key} list for {repo}#{n}"
    );
    Ok(values)
}

// GitHub can end a PR's GraphQL connection at 250 commits despite a larger
// totalCount. Compare the exact captured refs, retaining all pagination checks.
fn compare_commit_nodes(
    api: &mut impl Api,
    repo: &str,
    node: &Value,
    total: usize,
    observed: &[Value],
) -> Result<Vec<Value>> {
    let base = string(node, "baseRefOid")?;
    let head = string(node, "headRefOid")?;
    ensure!(sha(base) && sha(head), "invalid comparison commit identity");
    let mut values = Vec::new();
    let mut seen = BTreeSet::new();
    let mut page = 1;
    while values.len() < total {
        let response = api.rest(&format!(
            "repos/{repo}/compare/{base}...{head}?per_page=100&page={page}"
        ))?;
        ensure!(
            string(&response["base_commit"], "sha")? == base
                && number(&response, "total_commits")? as usize == total,
            "comparison differs from captured PR commit range"
        );
        let commits = array(&response, "commits")?;
        ensure!(
            !commits.is_empty() && commits.len() <= 100,
            "incomplete comparison commit page"
        );
        for commit in commits {
            let oid = string(commit, "sha")?;
            ensure!(
                sha(oid) && seen.insert(oid.to_string()),
                "invalid or duplicate comparison commit"
            );
            values.push(serde_json::json!({"commit":{"oid":oid}}));
        }
        ensure!(values.len() <= total, "comparison exceeds PR commit count");
        page += 1;
    }
    ensure!(seen.contains(head), "comparison omits the captured PR head");
    for commit in observed {
        ensure!(
            seen.contains(string(&commit["commit"], "oid")?),
            "comparison omits an observed PR commit"
        );
    }
    Ok(values)
}
fn pull_request(api: &mut impl Api, repo: &str, node: &Value) -> Result<Item> {
    let n = number(node, "number")?;
    let files = connection(
        api,
        repo,
        n,
        node,
        "files",
        "path additions deletions changeType",
    )?
    .iter()
    .map(|v| {
        Ok(Change {
            path: string(v, "path")?.into(),
            additions: number(v, "additions")?,
            deletions: number(v, "deletions")?,
            change_type: string(v, "changeType")?.into(),
        })
    })
    .collect::<Result<Vec<_>>>()?;
    let source_commits = connection(api, repo, n, node, "commits", "commit{oid}")?
        .iter()
        .map(|v| Ok(string(&v["commit"], "oid")?.into()))
        .collect::<Result<Vec<_>>>()?;
    let merge = string(&node["mergeCommit"], "oid")?.to_string();
    let review = if source_commits.is_empty() {
        missing_source_review(string(node, "url")?)
    } else {
        Review::default()
    };
    let mut item = Item {
        id: format!("{repo}#{n}"),
        kind: "pull_request".into(),
        number: Some(n),
        title: string(node, "title")?.into(),
        body: node["body"].as_str().unwrap_or("").into(),
        source_url: string(node, "url")?.into(),
        diff_url: format!("https://github.com/{repo}/commit/{merge}.diff"),
        occurred_at: string(node, "mergedAt")?.into(),
        base_branch: Some(string(node, "baseRefName")?.into()),
        head_commit: string(node, "headRefOid")?.into(),
        merge_commit: Some(merge),
        source_commits,
        source_file_count: Some(usize::try_from(number(node, "changedFiles")?)?),
        files,
        associated_prs: vec![],
        review,
    };
    if item.source_commits.is_empty() {
        recover_stacked_source(api, repo, &mut item);
    }
    if let Some(expected) = item
        .source_file_count
        .filter(|count| *count != item.files.len())
    {
        item.review = Review {
            status: "blocked".into(),
            reason: Some(format!(
                "Incomplete source file inventory: GitHub reports {expected} changed files, but only {} were collected. Recover the full immutable source diff before assigning a disposition.",
                item.files.len()
            )),
            evidence: vec![item.diff_url.clone()],
            ..Review::default()
        };
    }
    Ok(item)
}
fn recover_stacked_source(api: &mut impl Api, repo: &str, item: &mut Item) {
    let recovered = (|| -> Result<(String, Vec<Change>)> {
        let merge = item
            .merge_commit
            .as_deref()
            .context("stacked PR lacks immutable merge")?;
        let mut files = vec![];
        for page in 1..=30 {
            let commit = api.rest(&format!(
                "repos/{repo}/commits/{merge}?per_page=100&page={page}"
            ))?;
            ensure!(
                string(&commit, "sha")? == merge && !array(&commit, "parents")?.is_empty(),
                "merge identity or parent missing"
            );
            let current = array(&commit, "files")?;
            for file in current {
                files.push(Change {
                    path: string(file, "filename")?.into(),
                    additions: number(file, "additions")?,
                    deletions: number(file, "deletions")?,
                    change_type: string(file, "status")?.to_ascii_uppercase(),
                });
            }
            if current.len() < 100 {
                return Ok((merge.to_string(), files));
            }
        }
        anyhow::bail!("immutable merge file list reaches GitHub's truncation limit")
    })();
    match recovered {
        Ok((merge, files)) => {
            item.source_commits = vec![merge];
            item.source_file_count = Some(files.len());
            item.files = files;
            // Recovering source evidence is not a behavioral disposition.
            item.review = Review::default();
        }
        Err(error) => {
            item.review = missing_source_review(&item.source_url);
            item.review.reason = Some(format!(
                "Immutable stacked-merge provenance could not be recovered: {error}"
            ));
        }
    }
}
fn missing_source_review(url: &str) -> Review {
    Review{status:"blocked".into(),reason:Some("GitHub reports zero PR commits/files after a stacked merge; reconstruct the original delta from the immutable merge commit before assigning a disposition.".into()),evidence:vec![url.into()],..Review::default()}
}

pub(super) fn direct_commits(
    api: &mut impl Api,
    repo: &str,
    head: &str,
    since: &str,
    until: &str,
) -> Result<(Vec<Item>, usize)> {
    let lo = timestamp(since)?;
    let hi = timestamp(until)?;
    let (owner, name) = repo.split_once('/').context("repository")?;
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    let mut direct = vec![];
    let mut expected = None;
    loop {
        let after = cursor
            .as_ref()
            .map(|c: &String| format!(",after:{}", quoted(c)))
            .unwrap_or_default();
        let query = format!(
            "query{{repository(owner:{},name:{}){{object(oid:{}){{...on Commit{{history(first:100,since:{},until:{}{after}){{totalCount pageInfo{{hasNextPage endCursor}} nodes{{oid message url committedDate associatedPullRequests(first:100){{totalCount pageInfo{{hasNextPage endCursor}} nodes{{number mergedAt}}}}}}}}}}}}}}}}",
            quoted(owner),
            quoted(name),
            quoted(head),
            quoted(since),
            quoted(until)
        );
        let data = api.graphql(&query)?;
        let page = &data["repository"]["object"]["history"];
        let count = number(page, "totalCount")? as usize;
        ensure!(
            expected.is_none_or(|n| n == count),
            "frozen commit history count changed"
        );
        expected = Some(count);
        for commit in array(page, "nodes")? {
            let oid = string(commit, "oid")?;
            ensure!(
                seen.insert(oid.to_string()),
                "duplicate commit in frozen history"
            );
            let prs = &commit["associatedPullRequests"];
            ensure!(
                next_cursor(prs)?.is_none()
                    && array(prs, "nodes")?.len() == number(prs, "totalCount")? as usize,
                "commit PR association exceeds complete response; collection incomplete"
            );
            let associated = array(prs, "nodes")?.iter().any(|pr| {
                pr["mergedAt"]
                    .as_str()
                    .is_some_and(|date| timestamp(date).is_ok_and(|date| (lo..=hi).contains(&date)))
            });
            if !associated {
                direct.push(direct_commit(api, repo, commit)?);
            }
        }
        cursor = next_cursor(page)?;
        if cursor.is_none() {
            ensure!(
                seen.len() == count,
                "incomplete default-branch commit history"
            );
            break;
        }
    }
    Ok((direct, seen.len()))
}
fn direct_commit(api: &mut impl Api, repo: &str, node: &Value) -> Result<Item> {
    let oid = string(node, "oid")?;
    let mut files = vec![];
    let mut page = 1;
    loop {
        let response = api.rest(&format!(
            "repos/{repo}/commits/{oid}?per_page=100&page={page}"
        ))?;
        let current = array(&response, "files")?;
        for file in current {
            files.push(Change {
                path: string(file, "filename")?.into(),
                additions: number(file, "additions")?,
                deletions: number(file, "deletions")?,
                change_type: string(file, "status")?.into(),
            });
        }
        if current.len() < 100 {
            break;
        }
        page += 1;
        ensure!(
            page <= 30,
            "GitHub commit file cap reached; collect full Git diff before certifying"
        );
    }
    let message = string(node, "message")?;
    Ok(Item {
        id: format!("{repo}@{oid}"),
        kind: "direct_commit".into(),
        number: None,
        title: message.lines().next().unwrap_or("").into(),
        body: message.into(),
        source_url: string(node, "url")?.into(),
        diff_url: format!("https://github.com/{repo}/commit/{oid}.diff"),
        occurred_at: string(node, "committedDate")?.into(),
        base_branch: None,
        head_commit: oid.into(),
        merge_commit: None,
        source_commits: vec![oid.into()],
        source_file_count: None,
        files,
        associated_prs: vec![],
        review: Review::default(),
    })
}
