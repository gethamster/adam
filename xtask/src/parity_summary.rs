//! `cargo xtask parity-summary [--check]`: validates the per-file map of `docs/TEST-PARITY.md` and
//! generates `docs/TEST-PARITY-SUMMARY.md` from it.
//!
//! Each `### <area>` section under `## Per-file map` holds a table whose rows read
//! `| eve test | cases | adam location | matched | eve-only | status | notes |`. `eve-only` counts the
//! file's eve cases judged to have no adam equivalent (their titles are listed in the adam test
//! file's doc comment or the row note). Every case ends as either matched (ported) or eve-only;
//! the rest are undecided. An area's summary row counts its files, the files per `status`
//! (`complete`, `ported`, `partial`, `missing`, `adapted`), and sums `cases`, `matched`,
//! `eve-only` and `undecided`.
//!
//! The summary lives in its own generated file so pull requests never touch it (it used to sit
//! inside `TEST-PARITY.md`, and every PR that edited a row conflicted on it):
//!
//! - `--check` (the `lint` CI job) validates the rows only: seven columns, numeric `cases`,
//!   `matched` and `eve-only`, `matched + eve-only <= cases`, a known `status` consistent with the
//!   counts (see [`check_status`]), and every `## Cheapest next ports` row still `missing`. It does
//!   not require the summary file to be current.
//! - Without flags it rewrites `docs/TEST-PARITY-SUMMARY.md`. The `parity-summary` workflow runs
//!   this after every push to `main` and commits the result; PRs do not commit it.

use std::path::Path;

use anyhow::{Context, Result, bail};

const DOC: &str = "docs/TEST-PARITY.md";
const SUMMARY: &str = "docs/TEST-PARITY-SUMMARY.md";
const HEADER: &str = "| Area | eve test files | complete | ported | partial | missing | adapted | eve cases | \
     cases matched | eve-only | undecided |";
const SEPARATOR: &str = "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|";

/// Index of a per-file row's `status` cell after splitting on `|` (cell 0 is the empty text before
/// the first `|`).
const STATUS_CELL: usize = 6;

#[derive(Default, Clone, Copy, PartialEq, Debug)]
struct Counts {
    files: u64,
    complete: u64,
    ported: u64,
    partial: u64,
    missing: u64,
    adapted: u64,
    cases: u64,
    matched: u64,
    eve_only: u64,
}

impl Counts {
    fn add(&mut self, other: &Counts) {
        self.files += other.files;
        self.complete += other.complete;
        self.ported += other.ported;
        self.partial += other.partial;
        self.missing += other.missing;
        self.adapted += other.adapted;
        self.cases += other.cases;
        self.matched += other.matched;
        self.eve_only += other.eve_only;
    }

    fn undecided(&self) -> u64 {
        self.cases - self.matched - self.eve_only
    }

    fn row(&self, area: &str) -> String {
        format!(
            "| {area} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            self.files,
            self.complete,
            self.ported,
            self.partial,
            self.missing,
            self.adapted,
            self.cases,
            self.matched,
            self.eve_only,
            self.undecided()
        )
    }

    /// `N of M eve cases determined (X%): P ported, E eve-only, U undecided.`
    fn headline(&self) -> String {
        let determined = self.matched + self.eve_only;
        let percent = if self.cases == 0 {
            100.0
        } else {
            determined as f64 * 100.0 / self.cases as f64
        };
        format!(
            "{determined} of {} eve cases determined ({percent:.1}%): {} ported, {} eve-only, {} \
             undecided.",
            self.cases,
            self.matched,
            self.eve_only,
            self.undecided()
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

/// Checks that `status` agrees with a row's counts:
///
/// - `complete`: every case is determined (`matched + eve-only == cases`) and at least one is
///   matched (a file with zero cases is trivially complete).
/// - `adapted`: every case is determined; used for files whose cases are all (or nearly all)
///   eve-only.
/// - `ported`, `partial`, `missing`: at least one case is still undecided.
fn check_status(status: &str, cases: u64, matched: u64, eve_only: u64) -> Result<()> {
    let determined = matched + eve_only == cases;
    match status {
        "complete" if !determined => bail!("`complete` requires matched + eve-only == cases"),
        "complete" if matched == 0 && cases > 0 => {
            bail!("`complete` requires at least one matched case (use `adapted`)")
        }
        "adapted" if !determined => bail!("`adapted` requires matched + eve-only == cases"),
        "ported" | "partial" | "missing" if determined => {
            bail!(
                "`{status}` requires an undecided case; every case is determined (use `complete`)"
            )
        }
        "complete" | "adapted" | "ported" | "partial" | "missing" => Ok(()),
        other => bail!("unknown status `{other}`"),
    }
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
        let cells: Vec<&str> = line.splitn(8, '|').map(str::trim).collect();
        if cells.len() < 8 {
            bail!(
                "per-file map line {}: expected 7 columns: {line}",
                index + 1
            );
        }
        let number = |cell: &str, what: &str| -> Result<u64> {
            cell.parse()
                .with_context(|| format!("`{what}` is not a number in: {line}"))
        };
        let cases = number(cells[2], "cases")?;
        let matched = number(cells[4], "matched")?;
        let eve_only = number(cells[5], "eve-only")?;
        if matched + eve_only > cases {
            bail!("matched ({matched}) + eve-only ({eve_only}) exceeds cases ({cases}) in: {line}");
        }
        let status = cells[STATUS_CELL];
        check_status(status, cases, matched, eve_only).with_context(|| format!("in: {line}"))?;
        counts.files += 1;
        counts.cases += cases;
        counts.matched += matched;
        counts.eve_only += eve_only;
        match status {
            "complete" => counts.complete += 1,
            "ported" => counts.ported += 1,
            "partial" => counts.partial += 1,
            "missing" => counts.missing += 1,
            _ => counts.adapted += 1,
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
            .and_then(|row| row.split('|').nth(STATUS_CELL))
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

/// The headline and summary table (header through the **all** row) for `doc`'s per-file map.
fn summary_table(doc: &str) -> Result<String> {
    let areas = tally(doc)?;
    let mut total = Counts::default();
    let mut out = vec![HEADER.to_string(), SEPARATOR.to_string()];
    for (area, counts) in &areas {
        total.add(counts);
        out.push(counts.row(area));
    }
    out.push(total.row("**all**"));
    Ok(format!("{}\n\n{}", total.headline(), out.join("\n")))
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
| eve test | cases | adam location | matched | eve-only | status | notes |\n\
|---|---:|---|---:|---:|---|---|\n\
| `a/x.test.ts` | 4 | `c/x.rs` | 4 | 0 | complete | a | b |\n\
| `a/y.test.ts` | 3 | — | 0 | 0 | missing |  |\n\
| `a/w.test.ts` | 5 | `c/w.rs` | 3 | 1 | ported |  |\n\n### b\n\n\
| `b/z.test.ts` | 2 | `c/z.rs` | 1 | 0 | partial | missing: \"q\" |\n\
| `b/v.test.ts` | 3 | — | 0 | 3 | adapted | eve-only: \"r\", \"s\", \"t\" |\n\
| `b/u.test.ts` | 3 | `c/u.rs` | 1 | 2 | complete | eve-only: \"r\", \"s\" |\n";

    #[test]
    fn generates_headline_area_and_all_rows() {
        let summary = summary_document(DOC_FIXTURE).unwrap();
        assert!(summary.starts_with("# Test parity summary\n"));
        assert!(summary.contains(
            "\n\n15 of 20 eve cases determined (75.0%): 9 ported, 6 eve-only, 5 undecided.\n\n"
        ));
        assert!(summary.contains("| a | 3 | 1 | 1 | 0 | 1 | 0 | 12 | 7 | 1 | 4 |\n"));
        assert!(summary.contains("| b | 3 | 1 | 0 | 1 | 0 | 1 | 8 | 2 | 5 | 1 |\n"));
        assert!(summary.ends_with("| **all** | 6 | 2 | 1 | 1 | 1 | 1 | 20 | 9 | 6 | 5 |\n"));
    }

    #[test]
    fn rejects_unknown_status_overcount_and_short_rows() {
        let bad = DOC_FIXTURE.replace("| missing |  |", "| done |  |");
        assert!(summary_document(&bad).is_err());
        let over = DOC_FIXTURE.replace("| 2 | `c/z.rs` | 1 | 0 |", "| 2 | `c/z.rs` | 3 | 0 |");
        assert!(summary_document(&over).is_err());
        let over_eve_only =
            DOC_FIXTURE.replace("| 2 | `c/z.rs` | 1 | 0 |", "| 2 | `c/z.rs` | 1 | 2 |");
        assert!(summary_document(&over_eve_only).is_err());
        let six_columns =
            DOC_FIXTURE.replace("| 3 | — | 0 | 0 | missing |  |", "| 3 | — | 0 | missing |");
        assert!(summary_document(&six_columns).is_err());
    }

    #[test]
    fn status_must_agree_with_determinations() {
        // `adapted` needs every case determined.
        let adapted_short = DOC_FIXTURE.replace("| 0 | 3 | adapted |", "| 0 | 2 | adapted |");
        assert!(summary_document(&adapted_short).is_err());
        // `complete` needs every case determined ...
        let complete_short = DOC_FIXTURE.replace("| 1 | 2 | complete |", "| 1 | 1 | complete |");
        assert!(summary_document(&complete_short).is_err());
        // ... and at least one matched case.
        let complete_unmatched = DOC_FIXTURE.replace("| 0 | 3 | adapted |", "| 0 | 3 | complete |");
        assert!(summary_document(&complete_unmatched).is_err());
        // `ported` / `partial` / `missing` need an undecided case.
        let ported_done = DOC_FIXTURE.replace("| 3 | 1 | ported |", "| 3 | 2 | ported |");
        assert!(summary_document(&ported_done).is_err());
        let ported_all_matched = DOC_FIXTURE.replace("| 4 | 0 | complete |", "| 4 | 0 | ported |");
        assert!(summary_document(&ported_all_matched).is_err());
        // A zero-case file is trivially complete.
        assert!(check_status("complete", 0, 0, 0).is_ok());
        assert!(check_status("missing", 0, 0, 0).is_err());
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
        assert!(check_cheapest_next_ports(&with("`a/w.test.ts`")).is_err());
        assert!(check_cheapest_next_ports(&with("`a/nope.test.ts`")).is_err());
    }
}
