//! Sharded CI execution of the SQLite/mock fixture suite.
//! Fixture unit tests run in the workspace test job; this job runs their evals.
//! Every failed eval is reported, and any failure fails the run.

use anyhow::{Context, Result, bail};
use cargo_metadata::MetadataCommand;
use std::collections::{BTreeMap, BTreeSet};
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::{FixtureLayout, discover_fixtures, extension_fixtures, matrix, run_fixture_evals};

pub const ARTIFACTS_ENV: &str = "ADAM_EVAL_ARTIFACTS";

/// Build the shared inputs once; CI distributes these executables and extension
/// outputs to the existing eval shards alongside an identical source checkout.
pub fn prepare(output: &Path) -> Result<()> {
    let meta = MetadataCommand::new()
        .no_deps()
        .exec()
        .context("cargo metadata")?;
    let mut fixtures = discover_fixtures(&meta)?;
    fixtures.sort_by(|a, b| a.dir.cmp(&b.dir));
    extension_fixtures::prepare(&meta)?;

    let mut packages = BTreeSet::from(["xtask".to_string()]);
    for fixture in &fixtures {
        if let Some(evals) = &fixture.evals_package {
            packages.insert(fixture.agent_package.clone());
            packages.insert(evals.clone());
        }
    }
    let names: BTreeMap<_, _> = meta
        .packages
        .iter()
        .map(|package| (package.id.clone(), package.name.to_string()))
        .collect();
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut command = Command::new(cargo);
    command.args([
        "build",
        "--locked",
        "--bins",
        "--message-format=json-render-diagnostics",
    ]);
    for package in &packages {
        command.arg("-p").arg(package);
    }
    // Do not pass cargo-run's per-package environment into the shared build.
    for (key, _) in std::env::vars_os() {
        if let Some(key) = key.to_str()
            && (key.starts_with("CARGO_PKG_")
                || key.starts_with("CARGO_BIN_EXE_")
                || matches!(
                    key,
                    "CARGO_MANIFEST_DIR"
                        | "CARGO_MANIFEST_PATH"
                        | "CARGO_MANIFEST_LINKS"
                        | "CARGO_CRATE_NAME"
                        | "CARGO_BIN_NAME"
                        | "CARGO_PRIMARY_PACKAGE"
                        | "CARGO_TARGET_TMPDIR"
                        | "CARGO_RUSTC_CURRENT_DIR"
                        | "OUT_DIR"
                ))
        {
            command.env_remove(key);
        }
    }
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .context("building shared eval executables")?;
    let mut executables: BTreeMap<String, PathBuf> = BTreeMap::new();
    for message in cargo_metadata::Message::parse_stream(BufReader::new(
        child.stdout.take().context("cargo stdout")?,
    )) {
        match message.context("reading cargo build output")? {
            cargo_metadata::Message::CompilerArtifact(artifact) => {
                if let (Some(name), Some(executable)) =
                    (names.get(&artifact.package_id), artifact.executable)
                    && packages.contains(name)
                    && artifact.target.is_bin()
                {
                    executables.insert(name.clone(), executable.into_std_path_buf());
                }
            }
            cargo_metadata::Message::CompilerMessage(message) => {
                if let Some(rendered) = message.message.rendered {
                    eprint!("{rendered}");
                }
            }
            cargo_metadata::Message::TextLine(line) => println!("{line}"),
            _ => {}
        }
    }
    if !child
        .wait()
        .context("waiting for shared eval build")?
        .success()
    {
        bail!("shared eval build failed");
    }
    let bin = output.join("bin");
    std::fs::create_dir_all(&bin)?;
    for package in &packages {
        let executable = executables
            .get(package)
            .with_context(|| format!("build produced no executable for {package}"))?;
        std::fs::copy(executable, bin.join(package))
            .with_context(|| format!("copying prepared executable for {package}"))?;
    }
    serde_json::to_writer(
        std::fs::File::create(output.join("fixtures.json"))?,
        &fixtures,
    )?;
    println!(
        "Prepared {} executables for {} fixtures",
        packages.len(),
        fixtures.len()
    );
    Ok(())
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
    let (root, mut fixtures) = if let Some(artifacts) = std::env::var_os(ARTIFACTS_ENV) {
        let file = std::fs::File::open(Path::new(&artifacts).join("fixtures.json"))
            .context("opening prepared fixture list")?;
        (
            std::env::current_dir()?,
            serde_json::from_reader::<_, Vec<FixtureLayout>>(file)?,
        )
    } else {
        let meta = MetadataCommand::new().exec().context("cargo metadata")?;
        extension_fixtures::prepare(&meta)?;
        (
            meta.workspace_root.clone().into_std_path_buf(),
            discover_fixtures(&meta)?,
        )
    };
    fixtures.sort_by(|a, b| a.dir.cmp(&b.dir));
    let fixtures: Vec<_> = fixtures
        .into_iter()
        .enumerate()
        .filter(|(index, _)| shard.is_none_or(|(k, n)| index % n == k))
        .map(|(_, fixture)| fixture)
        .collect();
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
