//! Native, replayable evidence collection. A collected change is not a qualified port.
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fs, path::Path};

mod collect;
mod github;
mod inventory;
mod receipts;
#[cfg(test)]
mod tests;

const SCHEMA: u32 = 1;
const REPOS: [&str; 3] = ["vercel/ai", "vercel/chat", "vercel/eve"];
const SINCE: &str = "2026-09-20T00:00:00Z";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Review {
    pub status: String,
    pub reason: Option<String>,
    pub evidence: Vec<String>,
    pub adam_commit: Option<String>,
    pub release: Option<String>,
}
impl Default for Review {
    fn default() -> Self {
        Self {
            status: "pending".into(),
            reason: None,
            evidence: vec![],
            adam_commit: None,
            release: None,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Change {
    pub path: String,
    pub additions: u64,
    pub deletions: u64,
    pub change_type: String,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Item {
    pub id: String,
    pub kind: String,
    pub number: Option<u64>,
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub body: String,
    pub source_url: String,
    pub diff_url: String,
    pub occurred_at: String,
    pub base_branch: Option<String>,
    pub head_commit: String,
    pub merge_commit: Option<String>,
    pub source_commits: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_file_count: Option<usize>,
    pub files: Vec<Change>,
    pub associated_prs: Vec<u64>,
    pub review: Review,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ledger {
    pub schema_version: u32,
    pub repository: String,
    pub since: String,
    pub until: String,
    pub head: String,
    pub merged_prs: usize,
    pub default_branch_commits: usize,
    pub items: Vec<Item>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    repository: String,
    head: String,
    default_branch: String,
    ledger: String,
    merged_prs: usize,
    default_branch_commits: usize,
    collected: bool,
    reviewed_through: Option<String>,
    shipped_through: Option<String>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema_version: u32,
    since: String,
    until: String,
    adam_base: String,
    provenance: String,
    repositories: Vec<Snapshot>,
}

/// Environment variable naming the maintainers' upstream ledger directory. The ledger holds
/// copied upstream PR text, so it is kept outside this repository.
pub const LEDGER_ENV: &str = "ADAM_UPSTREAM_LEDGER";

/// The configured ledger directory, if a maintainer set one.
pub fn configured_ledger() -> Option<std::path::PathBuf> {
    std::env::var_os(LEDGER_ENV)
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
}

pub fn run(args: &[String]) -> Result<()> {
    let command = args.first().map(String::as_str).unwrap_or("report");
    let mut output = configured_ledger();
    let mut since = SINCE.to_string();
    let mut until = None;
    let mut heads_file = None;
    let mut resume = false;
    let mut complete = false;
    let mut index = 1;
    while index < args.len() {
        match args[index].as_str() {
            "--output" | "--since" | "--until" | "--heads-file" => {
                let value = args.get(index + 1).context("option requires a value")?;
                match args[index].as_str() {
                    "--output" => output = Some(value.into()),
                    "--since" => since = value.clone(),
                    "--until" => until = Some(value.clone()),
                    _ => heads_file = Some(std::path::PathBuf::from(value)),
                }
                index += 2;
            }
            "--resume" => {
                resume = true;
                index += 1;
            }
            "--check-complete" => {
                complete = true;
                index += 1;
            }
            other => bail!("unknown upstream option {other}"),
        }
    }
    let output = output.with_context(|| {
        format!(
            "the upstream ledger is kept outside this repository: pass --output DIR or set {LEDGER_ENV}"
        )
    })?;
    match command {
        "collect" => collect::run(
            &output,
            &since,
            until.as_deref(),
            resume,
            heads_file.as_deref(),
        ),
        "check" => {
            check(&output)?;
            println!("upstream ledger integrity: ok (not a parity or release certification)");
            Ok(())
        }
        "report" => report(&output, complete),
        _ => bail!(
            "usage: cargo xtask upstream <collect|check|report> [--output DIR] [--since RFC3339] [--until RFC3339] [--heads-file JSON] [--resume]"
        ),
    }
}

fn timestamp(value: &str) -> Result<i64> {
    Ok(DateTime::parse_from_rfc3339(value)
        .context("invalid upstream timestamp")?
        .timestamp())
}
fn iso(seconds: i64) -> Result<String> {
    Ok(DateTime::<Utc>::from_timestamp(seconds, 0)
        .context("timestamp range")?
        .to_rfc3339_opts(SecondsFormat::Secs, true))
}
fn split_window(lo: i64, hi: i64) -> Result<[(i64, i64); 2]> {
    ensure!(
        lo < hi,
        "more than 1,000 PRs in one second; cannot certify complete GitHub search"
    );
    let mid = lo + (hi - lo) / 2;
    Ok([(lo, mid), (mid + 1, hi)])
}
fn sha(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|b| b.is_ascii_hexdigit())
}
fn read<T: for<'a> Deserialize<'a>>(path: &Path) -> Result<T> {
    serde_json::from_slice(&fs::read(path).with_context(|| format!("read {}", path.display()))?)
        .with_context(|| format!("parse {}", path.display()))
}
fn write<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    fs::create_dir_all(path.parent().context("output parent")?)?;
    let temporary = path.with_extension("json.tmp");
    fs::write(&temporary, serde_json::to_vec_pretty(value)?)?;
    fs::rename(temporary, path)?;
    Ok(())
}
fn review_valid(item: &Item) -> Result<()> {
    let review = &item.review;
    ensure!(
        item.source_file_count
            .is_none_or(|count| count == item.files.len())
            || review.status == "blocked",
        "incomplete source files for {}: expected {}, collected {}; requires a blocked disposition",
        item.id,
        item.source_file_count.unwrap_or_default(),
        item.files.len()
    );
    let allowed = [
        "pending",
        "blocked",
        "implemented",
        "already_present",
        "adapted",
        "duplicate_superseded",
        "inapplicable",
    ];
    ensure!(
        allowed.contains(&review.status.as_str()),
        "unknown disposition for {}",
        item.id
    );
    if review.status != "pending" {
        ensure!(
            review.reason.as_ref().is_some_and(|r| !r.trim().is_empty())
                && !review.evidence.is_empty(),
            "disposition lacks reason/evidence for {}",
            item.id
        );
    }
    if ["implemented", "already_present", "adapted"].contains(&review.status.as_str()) {
        ensure!(
            review.adam_commit.as_deref().is_some_and(sha),
            "implementation lacks Adam commit for {}",
            item.id
        );
    }
    if review.release.is_some() {
        ensure!(
            ["implemented", "already_present", "adapted"].contains(&review.status.as_str())
                && review.adam_commit.as_deref().is_some_and(sha),
            "release without implemented behavior for {}",
            item.id
        );
        ensure!(
            review.release.as_ref().is_some_and(|url| url
                .starts_with("https://github.com/gethamster/adam/releases/tag/v")
                && !url.chars().any(char::is_whitespace)),
            "release must name an immutable Adam version URL"
        );
    }
    Ok(())
}
fn check(output: &Path) -> Result<Manifest> {
    let manifest: Manifest = read(&output.join("manifest.json"))?;
    ensure!(
        manifest.schema_version == SCHEMA
            && timestamp(&manifest.since)? <= timestamp(&manifest.until)?,
        "unsupported manifest or reversed interval"
    );
    ensure!(sha(&manifest.adam_base), "invalid Adam source identity");
    let repos: BTreeSet<_> = manifest
        .repositories
        .iter()
        .map(|s| s.repository.as_str())
        .collect();
    ensure!(
        repos == REPOS.into_iter().collect() && manifest.repositories.len() == REPOS.len(),
        "upstream repository set is incomplete or duplicated"
    );
    for snapshot in &manifest.repositories {
        ensure!(
            snapshot.ledger
                == format!(
                    "{}.json",
                    snapshot
                        .repository
                        .split('/')
                        .next_back()
                        .context("repository")?
                )
                && sha(&snapshot.head)
                && snapshot.collected,
            "incomplete snapshot"
        );
        let mut ledger: Ledger = read(&output.join(&snapshot.ledger))?;
        receipts::apply(output, &mut ledger)?;
        ensure!(
            ledger.schema_version == SCHEMA
                && ledger.repository == snapshot.repository
                && ledger.head == snapshot.head
                && ledger.since == manifest.since
                && ledger.until == manifest.until,
            "ledger differs from frozen manifest"
        );
        ensure!(
            ledger.merged_prs == snapshot.merged_prs
                && ledger.default_branch_commits == snapshot.default_branch_commits,
            "ledger count differs from manifest"
        );
        let mut ids = BTreeSet::new();
        let mut prs = 0;
        for item in &ledger.items {
            ensure!(
                ids.insert(&item.id),
                "duplicate upstream identity {}",
                item.id
            );
            ensure!(
                timestamp(&item.occurred_at)? >= timestamp(&manifest.since)?
                    && timestamp(&item.occurred_at)? <= timestamp(&manifest.until)?,
                "item outside cutoff {}",
                item.id
            );
            ensure!(
                sha(&item.head_commit) && item.source_commits.iter().all(|s| sha(s)),
                "missing immutable source {}",
                item.id
            );
            ensure!(
                !item.source_commits.is_empty()
                    || item.review.status != "pending"
                        && item.merge_commit.as_deref().is_some_and(sha),
                "empty source metadata requires an explicit evidenced disposition"
            );
            match item.kind.as_str() {
                "pull_request" => {
                    prs += 1;
                    ensure!(
                        item.number.is_some() && item.merge_commit.as_deref().is_some_and(sha),
                        "PR lacks merge evidence"
                    );
                    ensure!(
                        item.id
                            == format!(
                                "{}#{}",
                                ledger.repository,
                                item.number.context("PR number")?
                            ),
                        "PR identity differs from its source"
                    );
                }
                "direct_commit" => {
                    ensure!(
                        item.number.is_none() && item.associated_prs.is_empty(),
                        "direct commit has PR association"
                    );
                    ensure!(
                        item.id == format!("{}@{}", ledger.repository, item.head_commit),
                        "direct commit identity differs from its source"
                    );
                }
                _ => bail!("unknown upstream item kind"),
            }
            review_valid(item)?;
        }
        ensure!(prs == ledger.merged_prs, "missing merged PR rows");
        ensure!(
            ledger.items.len() - prs <= ledger.default_branch_commits,
            "direct commit count exceeds enumerated default history"
        );
        if snapshot.reviewed_through.is_some() {
            ensure!(
                snapshot.reviewed_through.as_deref() == Some(&snapshot.head)
                    && ledger.items.iter().all(|i| i.review.status != "pending"),
                "review watermark skipped unfinished work"
            );
        }
        if snapshot.shipped_through.is_some() {
            ensure!(
                snapshot.shipped_through.as_deref() == Some(&snapshot.head)
                    && ledger.items.iter().all(|i| matches!(
                        i.review.status.as_str(),
                        "inapplicable" | "duplicate_superseded"
                    ) || i.review.release.is_some()),
                "release watermark skipped unfinished work"
            );
        }
    }
    Ok(manifest)
}
fn report(output: &Path, complete: bool) -> Result<()> {
    let manifest = check(output)?;
    let mut unfinished = 0;
    println!(
        "# Adam upstream status\n\nFrozen interval: {} through {}.\n",
        manifest.since, manifest.until
    );
    for snapshot in &manifest.repositories {
        let mut ledger: Ledger = read(&output.join(&snapshot.ledger))?;
        receipts::apply(output, &mut ledger)?;
        let pending = ledger
            .items
            .iter()
            .filter(|i| i.review.status == "pending")
            .count();
        let blocked = ledger
            .items
            .iter()
            .filter(|i| i.review.status == "blocked")
            .count();
        let released = ledger
            .items
            .iter()
            .filter(|i| i.review.release.is_some())
            .count();
        unfinished += ledger
            .items
            .iter()
            .filter(|i| {
                !matches!(
                    i.review.status.as_str(),
                    "inapplicable" | "duplicate_superseded"
                ) && i.review.release.is_none()
            })
            .count();
        println!(
            "- {}: {} merged PRs; {} direct commits; {} pending; {} blocked; {} release-backed. Reviewed through: {}. Shipped through: {}.",
            snapshot.repository,
            ledger.merged_prs,
            ledger.items.len() - ledger.merged_prs,
            pending,
            blocked,
            released,
            snapshot
                .reviewed_through
                .as_deref()
                .unwrap_or("not established"),
            snapshot
                .shipped_through
                .as_deref()
                .unwrap_or("not established")
        );
    }
    println!(
        "\nCollection is inventory evidence. Only qualified implementation and release receipts establish parity."
    );
    ensure!(
        !complete || unfinished == 0,
        "upstream catch-up incomplete: {unfinished} items remain pending, blocked, or without qualified release evidence"
    );
    Ok(())
}
