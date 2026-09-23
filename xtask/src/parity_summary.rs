//! `cargo xtask parity-summary [--check]`: regenerates the `## Summary` table of
//! `docs/TEST-PARITY.md` from its per-file map, so the per-area and **all** rows never drift from
//! the rows PRs edit by hand.
//!
//! Each `### <area>` section under `## Per-file map` holds a table whose rows read
//! `| eve test | cases | adam location | matched | status | notes |`. An area's summary row counts
//! its files, the files per `status` (`ported`, `partial`, `missing`, `adapted`), and sums `cases`
//! and `matched`. `--check` fails (without writing) when the committed table differs from the
//! regenerated one; the `lint` CI job runs it. Both modes also fail when a `## Cheapest next ports`
//! row names an eve test the per-file map no longer lists as `missing`.

use std::path::Path;

use anyhow::{Context, Result, bail};

const DOC: &str = "docs/TEST-PARITY.md";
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

/// Parses `args` (`--check` or nothing) and regenerates or checks the summary in the workspace's
/// `docs/TEST-PARITY.md`.
pub fn run(workspace_root: &Path, args: &[String]) -> Result<()> {
    let check = match args {
        [] => false,
        [flag] if flag == "--check" => true,
        _ => bail!("usage: cargo xtask parity-summary [--check]"),
    };
    let path = workspace_root.join(DOC);
    let doc = std::fs::read_to_string(&path).with_context(|| format!("reading {DOC}"))?;
    check_cheapest_next_ports(&doc)?;
    let updated = regenerate(&doc)?;
    if updated == doc {
        println!("{DOC}: summary is up to date");
        return Ok(());
    }
    if check {
        bail!("{DOC}: the Summary table is stale; run `cargo xtask parity-summary` and commit");
    }
    std::fs::write(&path, updated).with_context(|| format!("writing {DOC}"))?;
    println!("{DOC}: summary regenerated");
    Ok(())
}

/// Per-area counts, in document order, from the `## Per-file map` section.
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

/// `doc` with its summary table replaced by the regenerated one.
fn regenerate(doc: &str) -> Result<String> {
    let start = doc.find(HEADER).context("no Summary table header")?;
    let end = doc[start..]
        .find("\n\n")
        .map(|offset| start + offset)
        .unwrap_or(doc.len());
    Ok(format!(
        "{}{}{}",
        &doc[..start],
        summary_table(doc)?,
        &doc[end..]
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC_FIXTURE: &str = "# T\n\n## Summary\n\n\
| Area | eve test files | ported | partial | missing | adapted | eve cases | cases matched |\n\
|---|---:|---:|---:|---:|---:|---:|---:|\n\
| a | 9 | 9 | 9 | 9 | 9 | 9 | 9 |\n\n\
## Per-file map\n\n### a\n\n\
| eve test | cases | adam location | matched | status | notes |\n|---|---:|---|---:|---|---|\n\
| `a/x.test.ts` | 4 | `c/x.rs` | 4 | ported | a | b |\n\
| `a/y.test.ts` | 3 | — | 0 | missing |  |\n\n### b\n\n\
| `b/z.test.ts` | 2 | `c/z.rs` | 1 | partial | missing: \"q\" |\n";

    #[test]
    fn regenerates_area_and_all_rows() {
        let updated = regenerate(DOC_FIXTURE).unwrap();
        assert!(updated.contains("| a | 2 | 1 | 0 | 1 | 0 | 7 | 4 |\n"));
        assert!(updated.contains("| b | 1 | 0 | 1 | 0 | 0 | 2 | 1 |\n"));
        assert!(updated.contains("| **all** | 3 | 1 | 1 | 1 | 0 | 9 | 5 |\n\n## Per-file map"));
        assert_eq!(regenerate(&updated).unwrap(), updated);
    }

    #[test]
    fn rejects_unknown_status_and_overcount() {
        let bad = DOC_FIXTURE.replace("| missing |  |", "| done |  |");
        assert!(regenerate(&bad).is_err());
        let over = DOC_FIXTURE.replace("| 2 | `c/z.rs` | 1 |", "| 2 | `c/z.rs` | 3 |");
        assert!(regenerate(&over).is_err());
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
