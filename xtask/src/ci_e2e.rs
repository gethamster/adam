//! Sharded CI execution of the SQLite/mock fixture suite.
//! Every failed test or eval is reported, and any failure fails the run.

use anyhow::{Context, Result, bail};
use cargo_metadata::MetadataCommand;

use crate::{discover_fixtures, extension_fixtures, matrix, run_fixture_evals};

/// Parses `--shard K/N` into a zero-based `(index, count)`.
fn parse_shard(args: &[String]) -> Result<Option<(usize, usize)>> {
    let mut iter = args.iter();
    let mut shard = None;
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--shard" => {
                let value = iter.next().context("--shard needs a value like 1/6")?;
                let (k, n) = value
                    .split_once('/')
                    .with_context(|| format!("--shard `{value}`: expected K/N"))?;
                let k: usize = k.parse().with_context(|| format!("--shard `{value}`"))?;
                let n: usize = n.parse().with_context(|| format!("--shard `{value}`"))?;
                if n == 0 || k == 0 || k > n {
                    bail!("--shard `{value}`: need 1 <= K <= N");
                }
                shard = Some((k - 1, n));
            }
            other => bail!("unknown `ci e2e` argument `{other}` (expected --shard K/N)"),
        }
    }
    Ok(shard)
}

/// Extracts `(eval id, verdict)` pairs from one evals `--json` report, or `None` when stdout
/// holds no parseable report (the evals process crashed before printing it).
fn parse_report(stdout: &str) -> Option<Vec<(String, String)>> {
    let start = stdout.find('{')?;
    let value: serde_json::Value = serde_json::from_str(stdout[start..].trim()).ok()?;
    let results = value.get("results")?.as_array()?;
    Some(
        results
            .iter()
            .map(|result| {
                (
                    result["id"].as_str().unwrap_or("<no id>").to_string(),
                    result["verdict"]
                        .as_str()
                        .unwrap_or("<no verdict>")
                        .to_string(),
                )
            })
            .collect(),
    )
}

pub fn run(args: &[String]) -> Result<()> {
    let shard = parse_shard(args)?;
    let meta = MetadataCommand::new().exec().context("cargo metadata")?;
    let root = meta.workspace_root.clone().into_std_path_buf();
    let mut fixtures = discover_fixtures(&meta)?;
    fixtures.sort_by(|a, b| a.dir.cmp(&b.dir));
    let fixtures: Vec<_> = fixtures
        .into_iter()
        .enumerate()
        .filter(|(index, _)| shard.is_none_or(|(k, n)| index % n == k))
        .map(|(_, fixture)| fixture)
        .collect();
    extension_fixtures::prepare(&meta)?;
    println!(
        "xtask ci e2e: {} fixture(s): {}",
        fixtures.len(),
        fixtures
            .iter()
            .map(|f| f.dir.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );

    let matrix = matrix::Matrix::load(&root)?;
    let world = matrix
        .world("sqlite")
        .context("e2e/matrix.toml has no `sqlite` world")?;
    let model = matrix.default_model().to_string();
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let scratch_dir = std::env::temp_dir().join("adam-xtask-ci-e2e");
    std::fs::create_dir_all(&scratch_dir).ok();

    let mut unexpected: Vec<String> = Vec::new();
    let mut classify = |fixture: &str, eval: &str, failed: bool| {
        if failed {
            unexpected.push(format!("{fixture} {eval}"));
        }
    };

    for fixture in &fixtures {
        println!(
            "::group::xtask ci e2e: cargo test -p {}",
            fixture.agent_package
        );
        let status = std::process::Command::new(&cargo)
            .args(["test", "-p", &fixture.agent_package])
            .status()
            .with_context(|| format!("running the {} e2e tests", fixture.agent_package))?;
        println!("::endgroup::");
        classify(&fixture.dir, "cargo-test", !status.success());

        let Some(evals_package) = &fixture.evals_package else {
            continue;
        };
        println!("::group::xtask ci e2e: cargo run -p {evals_package} -- --json (sqlite, {model})");
        std::fs::remove_file(scratch_dir.join(format!("{}-{}.db", fixture.dir, world.name))).ok();
        let (status, stdout, stderr) = run_fixture_evals(
            &cargo,
            evals_package,
            world,
            &matrix,
            &model,
            &scratch_dir,
            &fixture.dir,
            &[],
        )?;
        print!("{stdout}");
        println!("::endgroup::");
        match parse_report(&stdout) {
            Some(results) => {
                for (id, verdict) in &results {
                    // `scored` = every gate held, only a soft threshold was missed.
                    let failed = !matches!(verdict.as_str(), "passed" | "scored" | "skipped");
                    println!("  {verdict:>8}  {id}");
                    classify(&fixture.dir, id, failed);
                }
            }
            None => {
                eprintln!("{stderr}");
                eprintln!("xtask ci e2e: {evals_package} exited with {status} and no report");
                classify(&fixture.dir, "evals-report", true);
            }
        }
    }

    println!("xtask ci e2e: summary");
    for label in &unexpected {
        println!("  FAIL   {label}");
        println!("::error::e2e {label} failed");
    }
    if !unexpected.is_empty() {
        bail!("{} unexpected e2e failure(s)", unexpected.len());
    }
    println!("xtask ci e2e: ok");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_parses_one_based() {
        assert_eq!(
            parse_shard(&["--shard".into(), "2/6".into()]).unwrap(),
            Some((1, 6))
        );
        assert_eq!(parse_shard(&[]).unwrap(), None);
        assert!(parse_shard(&["--shard".into(), "0/6".into()]).is_err());
        assert!(parse_shard(&["--shard".into(), "7/6".into()]).is_err());
    }

    #[test]
    fn report_parses_after_leading_noise() {
        let stdout = "noise\n{\n  \"results\": [{\"id\": \"a/b\", \"verdict\": \"failed\"}]\n}\n";
        assert_eq!(
            parse_report(stdout).unwrap(),
            vec![("a/b".to_string(), "failed".to_string())]
        );
        assert!(parse_report("crashed").is_none());
    }
}
