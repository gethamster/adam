//! Independent workers append source-bound evidence without rewriting collected metadata.
use super::{Ledger, Review, SCHEMA, read, review_valid};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipts {
    schema_version: u32,
    receipts: Vec<Receipt>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    id: String,
    source_merge_commit: String,
    coverage: String,
    review: Review,
}

pub(super) fn apply(output: &Path, ledger: &mut Ledger) -> Result<()> {
    let directory = output.join("receipts");
    if !directory.exists() {
        return Ok(());
    }
    let mut paths = fs::read_dir(&directory)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    paths.sort();
    let mut complete = BTreeSet::new();
    let indexes: BTreeMap<_, _> = ledger
        .items
        .iter()
        .enumerate()
        .map(|(index, item)| (item.id.clone(), index))
        .collect();
    for path in paths
        .iter()
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
    {
        let file: Receipts = read(path)?;
        ensure!(
            file.schema_version == SCHEMA,
            "unsupported upstream receipt version"
        );
        for receipt in file.receipts {
            let repo = receipt
                .id
                .split_once('#')
                .or_else(|| receipt.id.split_once('@'))
                .map(|(repo, _)| repo);
            ensure!(
                repo.is_some_and(|repo| super::REPOS.contains(&repo)),
                "receipt names an unknown upstream repository"
            );
            if !receipt.id.starts_with(&format!("{}#", ledger.repository))
                && !receipt.id.starts_with(&format!("{}@", ledger.repository))
            {
                continue;
            }
            let index = *indexes.get(&receipt.id).with_context(|| {
                format!("receipt refers to unknown frozen source {}", receipt.id)
            })?;
            let item = &mut ledger.items[index];
            let source = item.merge_commit.as_deref().unwrap_or(&item.head_commit);
            ensure!(
                receipt.source_merge_commit == source,
                "receipt source SHA differs for {}",
                receipt.id
            );
            ensure!(
                !receipt.review.evidence.is_empty()
                    && receipt
                        .review
                        .reason
                        .as_ref()
                        .is_some_and(|reason| !reason.trim().is_empty()),
                "receipt lacks evidence and explanation"
            );
            match receipt.coverage.as_str() {
                "complete" => {
                    ensure!(
                        complete.insert(receipt.id),
                        "conflicting complete receipts; integration must reconcile the whole PR"
                    );
                    item.review = receipt.review;
                    review_valid(item)?;
                }
                "partial" => {
                    ensure!(
                        receipt.review.status == "pending" && receipt.review.release.is_none(),
                        "partial coverage cannot certify whole-PR implementation or release"
                    );
                    item.review.evidence.extend(receipt.review.evidence);
                    item.review.evidence.sort();
                    item.review.evidence.dedup();
                }
                _ => anyhow::bail!("receipt coverage must be partial or complete"),
            }
        }
    }
    Ok(())
}
