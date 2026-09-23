//! 1:1 ports of eve's `evals/cli/eval.test.ts` ("runEvalCommand list mode").
//!
//! eve mocks `discoverAndImportEvals` per case; adam discovers `#[adam::eval]` registrations
//! joined with a linked file table, so this file registers the evals eve's cases construct
//! (`<file>/cancel`, `<file>/judged`, `<file>/mock_capable`) and each case selects its
//! discovered set with the eval-id filter.

use std::sync::{Arc, Mutex};

use super::eval::{RunOptions, run};
use crate::EvalContext;
use crate::registry::LinkedEvalFile;
use crate::types::EvalAbort;

static FILES: [LinkedEvalFile; 1] = [LinkedEvalFile {
    id: "listing",
    path: file!(),
}];

#[adam_macros::eval(tags: ["real-model"])]
async fn cancel(_t: EvalContext) -> Result<(), EvalAbort> {
    Ok(())
}

#[adam_macros::eval(tags: ["real-model"])]
async fn judged(_t: EvalContext) -> Result<(), EvalAbort> {
    Ok(())
}

#[adam_macros::eval()]
async fn mock_capable(_t: EvalContext) -> Result<(), EvalAbort> {
    Ok(())
}

type Lines = Arc<Mutex<Vec<String>>>;

/// `createLogger()` plus `runEvalCommand(ids, options, logger)`; returns the exit code and
/// the logged and errored lines. eve's `process.exitCode` stays `undefined` on success, which
/// is adam's exit code `0`.
async fn run_command(ids: &[&str], configure: impl FnOnce(&mut RunOptions)) -> (i32, Lines, Lines) {
    let log: Lines = Arc::default();
    let error: Lines = Arc::default();
    let mut options = RunOptions::new(std::env::temp_dir(), &FILES);
    options.eval_ids = ids.iter().map(|id| format!("listing/{id}")).collect();
    let log_sink = Arc::clone(&log);
    let error_sink = Arc::clone(&error);
    options.log = Some(Arc::new(move |line: &str| {
        log_sink.lock().unwrap().push(line.to_string())
    }));
    options.error = Some(Arc::new(move |line: &str| {
        // The crate's own out-of-tree test registrations are warned about; eve has none.
        if !line.starts_with("warning: the eval function") {
            error_sink.lock().unwrap().push(line.to_string());
        }
    }));
    configure(&mut options);
    let outcome = run(options).await;
    (outcome.exit_code, log, error)
}

fn listing_ids(line: &str) -> Vec<String> {
    let listing: Vec<serde_json::Value> = serde_json::from_str(line).unwrap();
    listing
        .iter()
        .map(|entry| entry["id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn lists_an_empty_json_array_when_exclusion_removes_every_eval() {
    let (code, log, error) = run_command(&["cancel"], |options| {
        options.exclude_tags = vec!["real-model".into()];
        options.json = true;
        options.list = true;
    })
    .await;
    assert_eq!(code, 0);
    assert!(error.lock().unwrap().is_empty());
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&log[0]).unwrap(),
        serde_json::json!([])
    );
}

#[tokio::test]
async fn lists_only_the_evals_that_survive_exclusion() {
    let (code, log, _) = run_command(&["judged", "mock_capable"], |options| {
        options.exclude_tags = vec!["real-model".into()];
        options.json = true;
        options.list = true;
    })
    .await;
    assert_eq!(code, 0);
    assert_eq!(
        listing_ids(&log.lock().unwrap()[0]),
        vec!["listing/mock_capable"]
    );
}

#[tokio::test]
async fn still_succeeds_with_the_exclusion_notice_on_a_non_list_run() {
    let (code, log, _) = run_command(&["cancel"], |options| {
        options.exclude_tags = vec!["real-model".into()];
    })
    .await;
    assert_eq!(code, 0);
    assert!(log.lock().unwrap().contains(
        &"All 1 matching evals are excluded by tags (real-model); nothing to run.".to_string()
    ));
}

#[tokio::test]
async fn keeps_exit_2_when_an_include_tag_matches_nothing_even_in_list_mode() {
    let (code, _, error) = run_command(&["mock_capable"], |options| {
        options.json = true;
        options.list = true;
        options.tags = vec!["nonexistent".into()];
    })
    .await;
    assert_eq!(code, 2);
    assert!(
        error
            .lock()
            .unwrap()
            .contains(&"No evals matched the provided tags (nonexistent).".to_string())
    );
}
