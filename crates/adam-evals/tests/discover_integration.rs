//! 1:1 ports of eve's `evals/runner/discover.integration.test.ts` and
//! `evals/runner/resolve-git-metadata.integration.test.ts`, over real temp directories.
//!
//! eve discovers and imports `*.eval.ts` at run time; adam discovers `*.eval.rs` at build time
//! ([`discover_eval_files`], called from `adam_build::evals()`) and links the `#[adam::eval]`
//! registrations into ids in `registry.rs`. The filesystem cases port directly. Not ported:
//! - "imports eval files that use extensionless local TypeScript helpers": Rust modules have no
//!   extension resolution to exercise.
//! - "derives zero-padded index ids for array exports" and "rejects array exports containing
//!   non-eval entries": an eval file registers functions, not an exported array, so ids are
//!   function-scoped (`registry.rs` `several_evals_in_a_file_take_function_scoped_ids`) and a
//!   non-eval entry is a compile error.
//! - "throws on duplicate eval ids across files": `registry.rs`
//!   `a_duplicate_id_names_both_sources`.
//! - "imports a defineEvalConfig default export" and "throws when the default export is not a
//!   defineEvalConfig value": `adam::eval_config!` is checked at compile time.

use std::path::{Path, PathBuf};

use adam_evals::runner::discover::{
    discover_eval_files, matches_eval_filter, missing_config_message,
};
use adam_evals::runner::resolve_git_metadata::resolve_local_git_metadata;

/// eve's `mkdtemp` + `rm` pair.
struct TempDir(PathBuf);

impl TempDir {
    fn new(case: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("adam-eval-discover-{case}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        Self(dir)
    }

    fn write(&self, relative: &str, contents: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, contents).expect("write");
    }

    fn mkdir(&self, relative: &str) {
        std::fs::create_dir_all(self.0.join(relative)).expect("mkdir");
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn file_names(root: &Path) -> Vec<String> {
    discover_eval_files(root)
        .expect("discovers")
        .files
        .into_iter()
        .map(|file| file.path.to_string_lossy().into_owned())
        .collect()
}

fn ids(root: &Path) -> Vec<String> {
    discover_eval_files(root)
        .expect("discovers")
        .files
        .into_iter()
        .map(|file| file.id)
        .collect()
}

fn misplaced(root: &Path) -> Vec<String> {
    discover_eval_files(root).expect("discovers").misplaced_dirs
}

const EVAL: &str =
    "#[adam::eval]\nasync fn eval(_t: EvalContext) -> Result<(), EvalAbort> { Ok(()) }\n";

// discoverEvalFiles

#[test]
fn returns_an_empty_array_when_evals_does_not_exist() {
    let temp = TempDir::new("missing");
    assert!(file_names(temp.path()).is_empty());
}

#[test]
fn discovers_eval_rs_files_under_evals() {
    let temp = TempDir::new("flat");
    temp.write("evals/alpha.eval.rs", EVAL);
    temp.write("evals/beta.eval.rs", EVAL);
    temp.write("evals/helper.rs", "");

    let files = file_names(temp.path());
    assert_eq!(files.len(), 2);
    assert!(files[0].contains("alpha.eval.rs"));
    assert!(files[1].contains("beta.eval.rs"));
}

#[test]
fn discovers_nested_eval_files() {
    let temp = TempDir::new("nested");
    temp.write("evals/sub/nested.eval.rs", EVAL);

    let files = file_names(temp.path());
    assert_eq!(files.len(), 1);
    assert!(files[0].contains("nested.eval.rs"));
}

#[test]
fn ignores_non_eval_rs_files() {
    let temp = TempDir::new("ignored");
    temp.write("evals/lib.rs", "");
    temp.write("evals/data.json", "{}");
    temp.write("evals/data.yaml", "key: value");

    assert!(file_names(temp.path()).is_empty());
}

#[test]
fn returns_files_sorted_alphabetically_by_relative_path() {
    let temp = TempDir::new("sorted");
    temp.write("evals/z-eval.eval.rs", EVAL);
    temp.write("evals/a-eval.eval.rs", EVAL);

    let files = file_names(temp.path());
    assert!(files[0].contains("a-eval.eval.rs"));
    assert!(files[1].contains("z-eval.eval.rs"));
}

#[test]
fn derives_nested_eval_ids_from_the_path_under_evals() {
    let temp = TempDir::new("nested-id");
    temp.write("evals/weather/forecast.eval.rs", EVAL);

    assert_eq!(ids(temp.path()), vec!["weather/forecast"]);
}

#[test]
fn filters_by_exact_id_and_by_directory_prefix() {
    let temp = TempDir::new("filter");
    temp.write("evals/runtime/alpha.eval.rs", EVAL);
    temp.write("evals/runtime/beta.eval.rs", EVAL);
    temp.write("evals/other.eval.rs", EVAL);

    let filtered = |filters: &[&str]| -> Vec<String> {
        let filters: Vec<String> = filters.iter().map(|f| f.to_string()).collect();
        ids(temp.path())
            .into_iter()
            .filter(|id| matches_eval_filter(id, &filters))
            .collect()
    };
    assert_eq!(
        filtered(&["runtime"]),
        vec!["runtime/alpha", "runtime/beta"]
    );
    assert_eq!(filtered(&["runtime/beta"]), vec!["runtime/beta"]);
}

// findMisplacedEvalDirs

#[test]
fn returns_an_empty_array_when_agent_does_not_exist() {
    let temp = TempDir::new("no-agent");
    assert!(misplaced(temp.path()).is_empty());
}

#[test]
fn returns_an_empty_array_when_agent_has_no_eval_files() {
    let temp = TempDir::new("agent-clean");
    temp.mkdir("agent/skills");
    temp.write("agent/agent.rs", "");

    assert!(misplaced(temp.path()).is_empty());
}

#[test]
fn detects_an_evals_directory_nested_directly_in_agent() {
    let temp = TempDir::new("agent-evals");
    temp.write("agent/evals/weather.eval.rs", EVAL);

    assert_eq!(misplaced(temp.path()), vec!["agent/evals"]);
}

#[test]
fn detects_eval_files_nested_deeper_in_the_agent_tree() {
    let temp = TempDir::new("agent-deep");
    temp.write("agent/skills/weather/forecast.eval.rs", EVAL);
    temp.write("agent/evals/alpha.eval.rs", EVAL);

    assert_eq!(
        misplaced(temp.path()),
        vec!["agent/evals", "agent/skills/weather"]
    );
}

#[test]
fn does_not_flag_the_legitimate_top_level_evals_directory() {
    let temp = TempDir::new("top-level");
    temp.write("agent/agent.rs", "");
    temp.write("evals/weather.eval.rs", EVAL);

    assert!(misplaced(temp.path()).is_empty());
}

// discoverEvalConfig

#[test]
fn throws_when_evals_config_rs_is_missing() {
    let temp = TempDir::new("no-config");
    temp.mkdir("evals");

    assert_eq!(
        discover_eval_files(temp.path()).expect("discovers").config,
        None
    );
    assert!(missing_config_message().contains("Missing required eval config"));
}

// matchesEvalFilter

#[test]
fn matches_everything_when_no_filters_are_given() {
    assert!(matches_eval_filter("anything", &[]));
}

#[test]
fn matches_exact_ids_and_directory_prefixes_only_at_segment_boundaries() {
    let runtime = vec!["runtime".to_string()];
    assert!(matches_eval_filter("runtime/alpha", &runtime));
    assert!(matches_eval_filter("runtime", &runtime));
    assert!(!matches_eval_filter("runtime-extra", &runtime));
    assert!(!matches_eval_filter("other", &runtime));
}

// resolveLocalGitMetadata

#[test]
fn returns_sha_and_branch_for_the_current_repo() {
    // A repository of its own: the build's source copy is not a git checkout.
    let temp = TempDir::new("git-repo");
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .args([
                "-c",
                "user.name=eval",
                "-c",
                "user.email=eval@example.invalid",
            ])
            .args(args)
            .current_dir(temp.path())
            .output()
            .expect("git runs");
        assert!(output.status.success(), "git {args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["init", "--quiet", "--initial-branch=eval-branch"]);
    git(&["commit", "--quiet", "--allow-empty", "-m", "first"]);
    let head = git(&["rev-parse", "HEAD"]);
    let metadata = resolve_local_git_metadata(temp.path());
    assert_eq!(metadata.sha, Some(head));
    assert_eq!(metadata.branch.as_deref(), Some("eval-branch"));
}

#[test]
fn returns_empty_metadata_for_a_non_git_directory() {
    let temp = TempDir::new("not-git");
    let metadata = resolve_local_git_metadata(temp.path());
    assert_eq!(metadata.sha, None);
    assert_eq!(metadata.branch, None);
}
