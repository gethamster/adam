//! `cargo xtask parity-summary [--check]`: validates the per-file map of `docs/TEST-PARITY.md` and
//! generates `docs/TEST-PARITY-SUMMARY.md` from it.
//!
//! Each `### <area>` section under `## Per-file map` holds a table whose rows read
//! `| eve test | cases | adam location | matched | status | notes |`. An area's summary row counts
//! its files, the files per `status` (`ported`, `partial`, `missing`, `adapted`), and sums `cases`
//! and `matched`.
//!
//! The summary lives in its own generated file so pull requests never touch it (it used to sit
//! inside `TEST-PARITY.md`, and every PR that edited a row conflicted on it):
//!
//! - `--check` (the `lint` CI job) validates the rows only: six columns, numeric `cases` and
//!   `matched`, `matched <= cases`, a known `status`, and every `## Cheapest next ports` row still
//!   `missing`. It does not require the summary file to be current.
//! - Without flags it rewrites `docs/TEST-PARITY-SUMMARY.md`. The `parity-summary` workflow runs
//!   this after every push to `main` and commits the result with `[skip ci]`; PRs do not commit it.

use std::path::Path;

use anyhow::{Context, Result, bail};

const DOC: &str = "docs/TEST-PARITY.md";
const SUMMARY: &str = "docs/TEST-PARITY-SUMMARY.md";
const HEADER: &str =
    "| Area | eve test files | ported | partial | missing | adapted | eve cases | cases matched |";

#[derive(Default, Clone, Copy, PartialEq, Debug)]
struct Counts {
    files: u64,
    ported: u64,
    partial: u64,
    missing: u64,
    adapted: u64,
    cases: u64,
    matched: u64,
}

impl Counts {
    fn add(&mut self, other: &Counts) {
        self.files += other.files;
        self.ported += other.ported;
        self.partial += other.partial;
        self.missing += other.missing;
        self.adapted += other.adapted;
        self.cases += other.cases;
        self.matched += other.matched;
    }

    fn row(&self, area: &str) -> String {
        format!(
            "| {area} | {} | {} | {} | {} | {} | {} | {} |",
            self.files,
            self.ported,
            self.partial,
            self.missing,
            self.adapted,
            self.cases,
            self.matched
        )
    }
}

/// Parses `args` (`--check` or nothing), validates the workspace's `docs/TEST-PARITY.md`, and
/// (without `--check`) writes `docs/TEST-PARITY-SUMMARY.md`.
pub fn run(workspace_root: &Path, args: &[String]) -> Result<()> {
    let check = match args {
        [] => false,
        [flag] if flag == "--check" => true,
        _ => bail!("usage: cargo xtask parity-summary [--check]"),
    };
    let doc = std::fs::read_to_string(workspace_root.join(DOC))
        .with_context(|| format!("reading {DOC}"))?;
    check_cheapest_next_ports(&doc)?;
    let summary = summary_document(&doc)?;
    if check {
        println!("{DOC}: per-file rows are valid");
        return Ok(());
    }
    let path = workspace_root.join(SUMMARY);
    if std::fs::read_to_string(&path).ok().as_deref() == Some(summary.as_str()) {
        println!("{SUMMARY}: up to date");
        return Ok(());
    }
    std::fs::write(&path, summary).with_context(|| format!("writing {SUMMARY}"))?;
    println!("{SUMMARY}: regenerated");
    Ok(())
}

/// Per-area counts, in document order, from the `## Per-file map` section. Fails on any malformed
/// row.
fn tally(doc: &str) -> Result<Vec<(String, Counts)>> {
    let map = doc
        .split_once("\n## Per-file map\n")
        .context("no `## Per-file map` section")?
        .1;
    let mut areas: Vec<(String, Counts)> = Vec::new();
    for (index, line) in map.lines().enumerate() {
        if let Some(area) = line.strip_prefix("### ") {
            areas.push((area.trim().to_string(), Counts::default()));
            continue;
        }
        if line.starts_with("## ") {
            break;
        }
        if !line.starts_with("| `") {
            continue;
        }
        let (_, counts) = areas
            .last_mut()
            .with_context(|| format!("per-file row before any `###` area: {line}"))?;
        let cells: Vec<&str> = line.splitn(7, '|').map(str::trim).collect();
        if cells.len() < 7 {
            bail!(
                "per-file map line {}: expected 6 columns: {line}",
                index + 1
            );
        }
        let number = |cell: &str, what: &str| -> Result<u64> {
            cell.parse()
                .with_context(|| format!("`{what}` is not a number in: {line}"))
        };
        let cases = number(cells[2], "cases")?;
        let matched = number(cells[4], "matched")?;
        if matched > cases {
            bail!("matched ({matched}) exceeds cases ({cases}) in: {line}");
        }
        counts.files += 1;
        counts.cases += cases;
        counts.matched += matched;
        match cells[5] {
            "ported" => counts.ported += 1,
            "partial" => counts.partial += 1,
            "missing" => counts.missing += 1,
            "adapted" => counts.adapted += 1,
            other => bail!("unknown status `{other}` in: {line}"),
        }
    }
    Ok(areas)
}

/// Every row of the `## Cheapest next ports` table must still be `missing` in the per-file map.
fn check_cheapest_next_ports(doc: &str) -> Result<()> {
    let Some((_, after)) = doc.split_once("\n## Cheapest next ports\n") else {
        return Ok(());
    };
    let section = after.split("\n## ").next().unwrap_or_default();
    let map = doc
        .split_once("\n## Per-file map\n")
        .context("no `## Per-file map` section")?
        .1;
    let mut stale = Vec::new();
    for line in section.lines().filter(|line| line.starts_with("| `")) {
        let test = line.split('|').nth(1).unwrap_or_default().trim();
        let status = map
            .lines()
            .find(|row| row.split('|').nth(1).map(str::trim) == Some(test))
            .and_then(|row| row.split('|').nth(5))
            .map(str::trim);
        if status != Some("missing") {
            stale.push(format!(
                "{test} ({})",
                status.unwrap_or("not in the per-file map")
            ));
        }
    }
    if !stale.is_empty() {
        bail!(
            "{DOC}: `Cheapest next ports` lists tests that are no longer missing; remove them: {}",
            stale.join(", ")
        );
    }
    Ok(())
}

/// The summary table (header through the **all** row) for `doc`'s per-file map.
fn summary_table(doc: &str) -> Result<String> {
    let areas = tally(doc)?;
    let mut total = Counts::default();
    let mut out = vec![
        HEADER.to_string(),
        "|---|---:|---:|---:|---:|---:|---:|---:|".to_string(),
    ];
    for (area, counts) in &areas {
        total.add(counts);
        out.push(counts.row(area));
    }
    out.push(total.row("**all**"));
    Ok(out.join("\n"))
}

/// The whole generated `docs/TEST-PARITY-SUMMARY.md`.
fn summary_document(doc: &str) -> Result<String> {
    Ok(format!(
        "# Test parity summary\n\n\
         Generated from the per-file map in [TEST-PARITY.md](TEST-PARITY.md) by \
         `cargo xtask parity-summary`.\n\
         Do not edit or commit this file from a PR: the `parity-summary` workflow regenerates it \
         after every push to `main`.\n\n{}\n",
        summary_table(doc)?
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC_FIXTURE: &str = "# T\n\n## Summary\n\nSee the summary file.\n\n\
## Per-file map\n\n### a\n\n\
| eve test | cases | adam location | matched | status | notes |\n|---|---:|---|---:|---|---|\n\
| `a/x.test.ts` | 4 | `c/x.rs` | 4 | ported | a | b |\n\
| `a/y.test.ts` | 3 | — | 0 | missing |  |\n\n### b\n\n\
| `b/z.test.ts` | 2 | `c/z.rs` | 1 | partial | missing: \"q\" |\n";

    #[test]
    fn generates_area_and_all_rows() {
        let summary = summary_document(DOC_FIXTURE).unwrap();
        assert!(summary.starts_with("# Test parity summary\n"));
        assert!(summary.contains("| a | 2 | 1 | 0 | 1 | 0 | 7 | 4 |\n"));
        assert!(summary.contains("| b | 1 | 0 | 1 | 0 | 0 | 2 | 1 |\n"));
        assert!(summary.ends_with("| **all** | 3 | 1 | 1 | 1 | 0 | 9 | 5 |\n"));
    }

    #[test]
    fn rejects_unknown_status_and_overcount() {
        let bad = DOC_FIXTURE.replace("| missing |  |", "| done |  |");
        assert!(summary_document(&bad).is_err());
        let over = DOC_FIXTURE.replace("| 2 | `c/z.rs` | 1 |", "| 2 | `c/z.rs` | 3 |");
        assert!(summary_document(&over).is_err());
    }

    #[test]
    fn check_validates_rows_without_touching_the_summary() {
        let root = std::env::temp_dir().join(format!("parity-summary-{}", std::process::id()));
        std::fs::create_dir_all(root.join("docs")).unwrap();
        std::fs::write(root.join(DOC), DOC_FIXTURE).unwrap();
        let _ = std::fs::remove_file(root.join(SUMMARY));
        run(&root, &["--check".to_string()]).unwrap();
        assert!(!root.join(SUMMARY).exists());
        run(&root, &[]).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join(SUMMARY)).unwrap(),
            summary_document(DOC_FIXTURE).unwrap()
        );
        std::fs::write(
            root.join(DOC),
            DOC_FIXTURE.replace("| missing |  |", "| done |  |"),
        )
        .unwrap();
        assert!(run(&root, &["--check".to_string()]).is_err());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn cheapest_next_ports_must_still_be_missing() {
        let with = |test: &str| {
            DOC_FIXTURE.replace(
                "\n## Per-file map",
                &format!("\n## Cheapest next ports\n\n| {test} | 3 | `m` |\n\n## Per-file map"),
            )
        };
        assert!(check_cheapest_next_ports(&with("`a/y.test.ts`")).is_ok());
        assert!(check_cheapest_next_ports(&with("`a/x.test.ts`")).is_err());
        assert!(check_cheapest_next_ports(&with("`a/nope.test.ts`")).is_err());
    }
}
