//! `cargo xtask ci e2e [--shard K/N]`: the CI flavour of `cargo xtask e2e` (sqlite world, mock
//! model).
//!
//! It differs from the strict `e2e` command in three ways, all so the per-PR gate can be green
//! while main still carries documented fixture gaps (HANDOFF.md "Known gaps"):
//!
//! - `--shard K/N` runs every N-th fixture (sorted by directory, 1-based K), so CI can spread the
//!   ~40 fixtures over parallel runners (each fixture costs ~3-4 minutes of build + run).
//! - It keeps going after a failing fixture and prints one summary at the end.
//! - A failing eval listed in `.github/e2e-known-failures.txt` is reported as `XFAIL` instead of
//!   failing the run; any other failing eval (or a failing fixture `cargo test`, or an evals
//!   process that produced no JSON report) fails the run. A listed eval that now passes is
//!   reported as `XPASS` so the entry can be deleted.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result, bail};
use cargo_metadata::MetadataCommand;

use crate::{discover_fixtures, extension_fixtures, matrix, run_fixture_evals};

/// Path (relative to the workspace root) of the known-failures list.
const KNOWN_FAILURES: &str = ".github/e2e-known-failures.txt";

/// The pseudo eval id that marks a fixture's own `cargo test -p <agent>` as known-failing.
const CARGO_TEST: &str = "cargo-test";

/// The pseudo eval id that marks a fixture's evals process as known to print no JSON report.
const EVALS_REPORT: &str = "evals-report";

const SANDBOX_FIXTURE: &str = "agent-tools-sandbox";
const SANDBOX_EXEC_DIAGNOSTIC: &str = "docker sandbox exec completion snapshot";

/// Keep the native diagnostic on stderr: the eval's stdout remains its unchanged JSON report.
fn run_sandbox_fixture_evals(
    cargo: &str,
    evals_package: &str,
    world: &matrix::WorldEntry,
    matrix: &matrix::Matrix,
    model: &str,
    scratch_dir: &Path,
) -> Result<(std::process::ExitStatus, String, String)> {
    let mut command = std::process::Command::new(cargo);
    command.args(["run", "--quiet", "-p", evals_package, "--", "--json"]);
    for (key, value) in crate::world_process_env(world, scratch_dir, SANDBOX_FIXTURE) {
        command.env(key, value);
    }
    for (key, value) in crate::model_process_env(matrix, model) {
        command.env(key, value);
    }
    command
        .env("ADAM_EVALS_INHERIT_OUTPUT", "1")
        .env("NO_COLOR", "1")
        .env("RUST_LOG", "off,adam_sandbox_docker::exec=debug");
    let output = command
        .output()
        .with_context(|| format!("running {evals_package} sandbox diagnostics"))?;
    Ok((
        output.status,
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    ))
}

/// Only the five-field native snapshot is retained; never dump arbitrary child stderr.
fn sandbox_exec_diagnostics(stderr: &str) -> String {
    let mut output = String::new();
    for fields in stderr.lines().filter_map(|line| {
        line.split_once(SANDBOX_EXEC_DIAGNOSTIC)
            .map(|(_, fields)| fields)
    }) {
        // Reconstruct only bounded Docker IDs and Option<bool/i64> values; matching text alone
        // must never cause arbitrary stderr fields or logger span context to be published.
        let parts: Vec<_> = fields.split_whitespace().collect();
        let Some(values) = parts
            .iter()
            .map(|part| part.split_once('='))
            .collect::<Option<BTreeMap<_, _>>>()
        else {
            continue;
        };
        if parts.len() != 5
            || !values.keys().copied().eq([
                "container_id",
                "exec_id",
                "exit_code",
                "pid",
                "running",
            ])
        {
            continue;
        }
        let option_integer = |value: &str| {
            value == "None"
                || value
                    .strip_prefix("Some(")
                    .and_then(|value| value.strip_suffix(')'))
                    .and_then(|value| value.parse::<i64>().ok())
                    .is_some()
        };
        if ["container_id", "exec_id"].iter().any(|key| {
            values[key].len() != 64 || !values[key].bytes().all(|byte| byte.is_ascii_hexdigit())
        }) || !matches!(values["running"], "None" | "Some(false)" | "Some(true)")
            || !option_integer(values["exit_code"])
            || !option_integer(values["pid"])
        {
            continue;
        }
        let line = format!(
            "{SANDBOX_EXEC_DIAGNOSTIC} container_id={} exec_id={} running={} exit_code={} pid={}",
            values["container_id"],
            values["exec_id"],
            values["running"],
            values["exit_code"],
            values["pid"]
        );
        if output.len() + line.len() + 1 > 16 * 1024 {
            break;
        }
        output.push_str(&line);
        output.push('\n');
    }
    output
}

/// `(fixture dir, eval id)` pairs parsed from [`KNOWN_FAILURES`]: one `<fixture-dir> <eval-id>`
/// per line, `#` starts a comment.
fn load_known_failures(root: &Path) -> Result<BTreeSet<(String, String)>> {
    let path = root.join(KNOWN_FAILURES);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeSet::new()),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    let mut known = BTreeSet::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.split('#').next().unwrap_or_default().trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        let (Some(fixture), Some(eval), None) = (parts.next(), parts.next(), parts.next()) else {
            bail!(
                "{KNOWN_FAILURES}:{}: expected `<fixture-dir> <eval-id>`",
                index + 1
            );
        };
        known.insert((fixture.to_string(), eval.to_string()));
    }
    Ok(known)
}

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
    let known = load_known_failures(&root)?;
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
    let mut xfail: Vec<String> = Vec::new();
    let mut xpass: Vec<String> = Vec::new();
    let mut classify = |fixture: &str, eval: &str, failed: bool| {
        let key = (fixture.to_string(), eval.to_string());
        let label = format!("{fixture} {eval}");
        match (failed, known.contains(&key)) {
            (true, true) => xfail.push(label),
            (true, false) => unexpected.push(label),
            (false, true) => xpass.push(label),
            (false, false) => {}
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
        classify(&fixture.dir, CARGO_TEST, !status.success());

        let Some(evals_package) = &fixture.evals_package else {
            continue;
        };
        println!("::group::xtask ci e2e: cargo run -p {evals_package} -- --json (sqlite, {model})");
        std::fs::remove_file(scratch_dir.join(format!("{}-{}.db", fixture.dir, world.name))).ok();
        let (status, stdout, stderr) = if fixture.dir == SANDBOX_FIXTURE {
            run_sandbox_fixture_evals(&cargo, evals_package, world, &matrix, &model, &scratch_dir)?
        } else {
            run_fixture_evals(
                &cargo,
                evals_package,
                world,
                &matrix,
                &model,
                &scratch_dir,
                &fixture.dir,
                &[],
            )?
        };
        print!("{stdout}");
        println!("::endgroup::");
        match parse_report(&stdout) {
            Some(results) => {
                if fixture.dir == SANDBOX_FIXTURE
                    && results.iter().any(|(_, verdict)| {
                        !matches!(verdict.as_str(), "passed" | "scored" | "skipped")
                    })
                {
                    eprint!("{}", sandbox_exec_diagnostics(&stderr));
                }
                // The report itself arrived: a listed `evals-report` entry reports XPASS.
                classify(&fixture.dir, EVALS_REPORT, false);
                for (id, verdict) in &results {
                    // `scored` = every gate held, only a soft threshold was missed.
                    let failed = !matches!(verdict.as_str(), "passed" | "scored" | "skipped");
                    println!("  {verdict:>8}  {id}");
                    classify(&fixture.dir, id, failed);
                }
            }
            None => {
                if fixture.dir == SANDBOX_FIXTURE {
                    eprint!("{}", sandbox_exec_diagnostics(&stderr));
                } else {
                    eprintln!("{stderr}");
                }
                eprintln!("xtask ci e2e: {evals_package} exited with {status} and no report");
                classify(&fixture.dir, EVALS_REPORT, true);
            }
        }
    }

    println!("xtask ci e2e: summary");
    for label in &xfail {
        println!("  XFAIL  {label}");
    }
    for label in &xpass {
        println!("  XPASS  {label}  (passes now; delete it from {KNOWN_FAILURES})");
    }
    for label in &unexpected {
        println!("  FAIL   {label}");
        println!("::error::e2e {label} failed (not listed in {KNOWN_FAILURES})");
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

    #[test]
    fn sandbox_diagnostics_keep_metadata_separate_from_the_json_report() {
        let report = "{\"results\":[{\"id\":\"sandbox/hook-stop\",\"verdict\":\"failed\"}]}";
        let snapshot = format!(
            "{SANDBOX_EXEC_DIAGNOSTIC} container_id={} exec_id={} running=None exit_code=None pid=Some(7)",
            "a".repeat(64),
            "b".repeat(64)
        );
        let stderr = format!("unrelated environment or command output\nlogger-prefix {snapshot}\n");
        assert_eq!(sandbox_exec_diagnostics(&stderr), format!("{snapshot}\n"));
        assert_eq!(parse_report(report).unwrap()[0].1, "failed");
        assert!(sandbox_exec_diagnostics("unrelated stderr").is_empty());
        assert!(sandbox_exec_diagnostics(&format!("{snapshot} token=private")).is_empty());
        assert!(sandbox_exec_diagnostics(&snapshot.replace("None", "private")).is_empty());
        assert!(sandbox_exec_diagnostics(&snapshot.replace(&"a".repeat(64), "private")).is_empty());
        assert!(sandbox_exec_diagnostics(&stderr.repeat(1000)).len() <= 16 * 1024);
    }
}
