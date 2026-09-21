use std::path::PathBuf;

use adam_evals::conformance::{ConformanceOptions, compare_to_golden, testing::to_ndjson};
use adam_protocol::message::StreamEvent;

pub fn assert_conforms(fixture: &str, eval_id: &str, observed: &[StreamEvent]) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap() // fixture root
        .parent()
        .unwrap() // e2e/fixtures
        .parent()
        .unwrap() // e2e
        .join("goldens")
        .join(fixture)
        .join(format!("{eval_id}.ndjson"));
    match std::fs::read_to_string(&path) {
        Ok(golden) => {
            let report = compare_to_golden(observed, &golden, &ConformanceOptions::default())
                .expect("golden parses as NDJSON");
            assert!(report.conforms(), "{}", report.render());
        }
        Err(_) => {
            std::fs::create_dir_all(path.parent().unwrap()).ok();
            std::fs::write(&path, to_ndjson(observed)).ok();
            println!("recorded golden {}", path.display());
        }
    }
}
