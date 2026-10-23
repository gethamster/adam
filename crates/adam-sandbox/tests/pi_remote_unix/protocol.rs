use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use std::sync::atomic::Ordering;

const FRAME: &str = "__PI_REALPATH_FRAME__";

#[tokio::test]
async fn hostile_canonical_frames_fail_before_any_later_file_io_or_callback() {
    let f = Fixture::new().await;
    f.seed("repo/existing", b"inside");
    f.seed("outside/secret", b"outside unchanged");
    let changes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = changes.clone();
    let ops = f
        .ops()
        .await
        .with_file_change_listener(Arc::new(move |change| {
            record.lock().unwrap().push(change.clone())
        }));
    let mut invalid_utf8 = f.root.join("repo").to_str().unwrap().as_bytes().to_vec();
    invalid_utf8.extend_from_slice(b"/raw-\xff");
    let cases = vec![
        Bytes::from(format!("{}{FRAME}", STANDARD.encode(invalid_utf8))),
        Bytes::from(STANDARD.encode(f.root.join("repo/existing").to_str().unwrap())),
        Bytes::from(format!(
            "{}{}{}",
            STANDARD.encode(f.root.join("repo/existing").to_str().unwrap()),
            FRAME,
            FRAME
        )),
        Bytes::from(format!("not+base64?{FRAME}")),
        Bytes::from(format!(
            "{}{FRAME}",
            STANDARD.encode(f.root.join("outside/secret").to_str().unwrap())
        )),
        Bytes::from(FRAME),
    ];
    for replacement in cases {
        let before = f.calls.spawns.load(Ordering::SeqCst);
        *f.calls.fault.lock().unwrap() = Some(transport::Fault::Stdout(replacement));
        assert!(ops.read_buffer("existing").await.is_err());
        assert_eq!(
            f.calls.spawns.load(Ordering::SeqCst),
            before + 1,
            "a malformed/outside canonical frame must stop immediately after its actual probe"
        );
    }
    let before = f.calls.spawns.load(Ordering::SeqCst);
    *f.calls.fault.lock().unwrap() = Some(transport::Fault::Exit(3));
    assert!(ops.write_file("existing", "forbidden").await.is_err());
    assert_eq!(f.calls.spawns.load(Ordering::SeqCst), before + 1);
    assert!(changes.lock().unwrap().is_empty());
    assert_eq!(
        std::fs::read(f.root.join("repo/existing")).unwrap(),
        b"inside"
    );
    assert_eq!(
        std::fs::read(f.root.join("outside/secret")).unwrap(),
        b"outside unchanged"
    );
}
