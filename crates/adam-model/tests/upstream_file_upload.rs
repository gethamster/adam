//! Inherited AI upload-file foundation pinned at 2c6996ec; no upload lifecycle claim.
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, UNIX_EPOCH};

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_model::files::{
    FilesApi, FilesProvider, UploadApi, UploadData, UploadFileCall, UploadFileOptions,
    UploadFileResult, upload_file,
};
use adam_model::{ModelError, ModelResult};
use base64::Engine;
use bytes::Bytes;
use futures::Stream;
use serde_json::json;

#[derive(Default)]
struct Capture {
    calls: Mutex<Vec<UploadFileCall>>,
    reject: bool,
}
impl FilesApi for Capture {
    fn provider(&self) -> &str {
        "capture.files"
    }
    fn upload_file<'a>(
        &'a self,
        call: UploadFileCall,
    ) -> BoxFuture<'a, ModelResult<UploadFileResult>> {
        Box::pin(async move {
            if self.reject {
                return Err(ModelError::config("fixture provider rejected upload"));
            }
            self.calls.lock().unwrap().push(call);
            Ok(UploadFileResult {
                provider_reference: BTreeMap::from([("capture".into(), "file-produced".into())]),
                media_type: Some("provider/type".into()),
                filename: Some("provider-name".into()),
                byte_size: Some(12.5),
                created_at: Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_125)),
                expires_at: Some(UNIX_EPOCH + Duration::from_millis(1_700_000_010_125)),
                provider_metadata: Some(
                    json!({"capture":{"raw":true}}).as_object().unwrap().clone(),
                ),
                warnings: vec![json!({"type":"unsupported","feature":"filename"})],
            })
        })
    }
}
impl FilesProvider for Capture {
    fn files(&self) -> Option<&dyn FilesApi> {
        Some(self)
    }
}
struct NoFiles;
impl FilesProvider for NoFiles {
    fn files(&self) -> Option<&dyn FilesApi> {
        None
    }
}

struct TrackedStream {
    dropped: Arc<AtomicBool>,
    polls: Arc<AtomicUsize>,
}
impl Stream for TrackedStream {
    type Item = ModelResult<Bytes>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Poll::Pending
    }
}
impl Drop for TrackedStream {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
fn tracked() -> (UploadData, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let polls = Arc::new(AtomicUsize::new(0));
    (
        UploadData::stream(TrackedStream {
            dropped: dropped.clone(),
            polls: polls.clone(),
        }),
        dropped,
        polls,
    )
}

#[tokio::test]
async fn core_detects_generic_signatures_before_text_and_preserves_both_data_representations() {
    // detect-media-type.ts: generic image -> PDF -> audio-without-MP4 -> video ordering.
    let mut id3_png = b"ID3\x04\0\0\0\0\0\0".to_vec();
    id3_png.extend_from_slice(b"\x89PNG");
    let cases = vec![
        (b"GIF89a".to_vec(), "image/gif"),
        (b"\x89PNG".to_vec(), "image/png"),
        (b"\xff\xd8".to_vec(), "image/jpeg"),
        (b"RIFF\0\0\0\0WEBP".to_vec(), "image/webp"),
        (b"BM\0\0\0\0\0\0\0\0".to_vec(), "image/bmp"),
        (b"II*\0".to_vec(), "image/tiff"),
        (b"\0\0\0\x18ftypavif".to_vec(), "image/avif"),
        (b"\0\0\0\x18ftypheic".to_vec(), "image/heic"),
        (b"%PDF".to_vec(), "application/pdf"),
        (b"\xff\xf1".to_vec(), "audio/aac"),
        (b"\xff\xfb".to_vec(), "audio/mpeg"),
        (b"RIFF\0\0\0\0WAVE".to_vec(), "audio/wav"),
        (b"OggS".to_vec(), "audio/ogg"),
        (b"fLaC".to_vec(), "audio/flac"),
        (b"\x40\x15\0\0".to_vec(), "audio/aac"),
        (b"\x1a\x45\xdf\xa3".to_vec(), "audio/webm"),
        (b"\0\0\0\x18ftypisom".to_vec(), "video/mp4"),
        (id3_png, "image/png"),
    ];
    for (bytes, expected) in cases {
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        for data in [
            UploadData::Bytes(bytes.clone().into()),
            UploadData::Base64(encoded),
        ] {
            let api = Capture::default();
            upload_file(UploadApi::Files(&api), UploadFileOptions::new(data))
                .await
                .unwrap();
            let call = api.calls.lock().unwrap().pop().unwrap();
            assert_eq!(call.media_type, expected);
            match call.data {
                UploadData::Bytes(actual) => assert_eq!(actual.as_ref(), bytes.as_slice()),
                UploadData::Base64(actual) => assert_eq!(
                    base64::engine::general_purpose::STANDARD
                        .decode(actual)
                        .unwrap(),
                    bytes
                ),
                _ => panic!("core changed the owned source representation"),
            }
        }
    }
}

#[tokio::test]
async fn core_text_heuristic_is_bounded_to_512_bytes_without_utf8_or_del_restrictions() {
    let mut after = vec![b'a'; 513];
    after[512] = 0;
    let mut inside = vec![b'a'; 513];
    inside[511] = 0;
    for (bytes, expected) in [
        (vec![], "application/octet-stream"),
        (vec![0], "application/octet-stream"),
        (vec![1], "application/octet-stream"),
        (b"\t\n\rtext".to_vec(), "text/plain"),
        (vec![127, 255], "text/plain"),
        (vec![251, 239], "text/plain"),
        (after, "text/plain"),
        (inside, "application/octet-stream"),
    ] {
        for data in [
            UploadData::Bytes(bytes.clone().into()),
            UploadData::Base64(base64::engine::general_purpose::STANDARD.encode(&bytes)),
            UploadData::Base64(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&bytes)),
            UploadData::Base64(format!(
                " \t{}\n\r",
                base64::engine::general_purpose::STANDARD.encode(&bytes)
            )),
        ] {
            let api = Capture::default();
            upload_file(UploadApi::Files(&api), UploadFileOptions::new(data))
                .await
                .unwrap();
            assert_eq!(
                api.calls.lock().unwrap().pop().unwrap().media_type,
                expected
            );
        }
    }
}

#[tokio::test]
async fn core_forwards_original_options_and_provider_result_through_direct_and_provider_forms() {
    for direct in [false, true] {
        let api = Capture::default();
        let abort = CancelToken::new();
        let mut options = UploadFileOptions::new(UploadData::Text("hello π".into()));
        options.filename = Some("requested.txt".into());
        options.headers = BTreeMap::from([("x-request-id".into(), "request-1".into())]);
        options.provider_options = Some(
            json!({"capture":{"arbitrary":true}})
                .as_object()
                .unwrap()
                .clone(),
        );
        options.abort = Some(abort.clone());
        let target = if direct {
            UploadApi::Files(&api)
        } else {
            UploadApi::Provider(&api)
        };
        let result = upload_file(target, options).await.unwrap();
        assert_eq!(result.provider_reference["capture"], "file-produced");
        assert_eq!(result.media_type.as_deref(), Some("provider/type"));
        assert_eq!(result.filename.as_deref(), Some("provider-name"));
        assert_eq!(result.byte_size, Some(12.5));
        assert_eq!(
            result.created_at,
            Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_125))
        );
        assert_eq!(
            result.expires_at,
            Some(UNIX_EPOCH + Duration::from_millis(1_700_000_010_125))
        );
        assert_eq!(
            result.provider_metadata.unwrap()["capture"],
            json!({"raw":true})
        );
        assert_eq!(
            result.warnings,
            [json!({"type":"unsupported","feature":"filename"})]
        );
        let call = api.calls.lock().unwrap().pop().unwrap();
        assert_eq!(call.media_type, "text/plain");
        assert_eq!(call.filename.as_deref(), Some("requested.txt"));
        assert_eq!(call.headers["x-request-id"], "request-1");
        assert_eq!(
            call.provider_options.unwrap()["capture"],
            json!({"arbitrary":true})
        );
        abort.cancel();
        assert!(call.abort.unwrap().is_cancelled());
        assert!(matches!(call.data, UploadData::Text(ref value) if value == "hello π"));
    }
}

#[tokio::test]
async fn core_explicit_mime_is_not_reinferred_or_normalized_and_streams_are_never_sniffed() {
    let api = Capture::default();
    let mut options = UploadFileOptions::new(UploadData::Base64(
        "not base64 until provider reads it".into(),
    ));
    options.media_type = Some("Application/Custom; source=kept".into());
    upload_file(UploadApi::Files(&api), options).await.unwrap();
    assert_eq!(
        api.calls.lock().unwrap().pop().unwrap().media_type,
        "Application/Custom; source=kept"
    );
    let (data, dropped, polls) = tracked();
    upload_file(UploadApi::Files(&api), UploadFileOptions::new(data))
        .await
        .unwrap();
    let call = api.calls.lock().unwrap().pop().unwrap();
    assert_eq!(call.media_type, "application/octet-stream");
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    drop(call);
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn core_missing_capability_and_provider_rejection_release_unentered_owned_streams() {
    for missing in [false, true] {
        let (data, dropped, polls) = tracked();
        let api = Capture {
            reject: true,
            ..Default::default()
        };
        let target = if missing {
            UploadApi::Provider(&NoFiles)
        } else {
            UploadApi::Files(&api)
        };
        let error = upload_file(target, UploadFileOptions::new(data))
            .await
            .unwrap_err();
        assert!(matches!(error, ModelError::Config(_)));
        assert!(error.to_string().contains(if missing {
            "does not support file uploads"
        } else {
            "fixture provider rejected"
        }));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 0);
    }
}

#[derive(Default)]
struct RetainingReject {
    held: Mutex<Option<UploadFileCall>>,
    pending_writer: Option<std::task::Waker>,
}
impl FilesApi for RetainingReject {
    fn provider(&self) -> &str {
        "retaining.files"
    }
    fn upload_file<'a>(
        &'a self,
        mut call: UploadFileCall,
    ) -> BoxFuture<'a, ModelResult<UploadFileResult>> {
        Box::pin(async move {
            if let Some(waker) = &self.pending_writer {
                let UploadData::Stream(stream) = &mut call.data else {
                    panic!("stream fixture");
                };
                assert!(
                    stream
                        .as_mut()
                        .poll_next(&mut Context::from_waker(waker))
                        .is_pending()
                );
            }
            *self.held.lock().unwrap() = Some(call);
            Err(ModelError::config(
                "provider rejected but retained the upload wrapper",
            ))
        })
    }
}

#[tokio::test]
async fn core_failure_disposes_underlying_stream_even_if_provider_retains_its_upload_wrapper() {
    let api = RetainingReject::default();
    let (data, dropped, polls) = tracked();
    assert!(
        upload_file(UploadApi::Files(&api), UploadFileOptions::new(data))
            .await
            .is_err()
    );
    assert!(
        api.held.lock().unwrap().is_some(),
        "fixture must actually retain the provider input"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "failure cleanup must reach the underlying owned source"
    );
    assert_eq!(polls.load(Ordering::SeqCst), 0);
}

struct PendingWriterWake(AtomicUsize);
impl futures::task::ArcWake for PendingWriterWake {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn failed_upload_wakes_a_retained_pending_writer_and_terminates_its_owned_stream() {
    let wake = Arc::new(PendingWriterWake(AtomicUsize::new(0)));
    let waker = futures::task::waker(wake.clone());
    let api = RetainingReject {
        pending_writer: Some(waker.clone()),
        ..Default::default()
    };
    let (data, dropped, polls) = tracked();
    assert!(
        upload_file(UploadApi::Files(&api), UploadFileOptions::new(data))
            .await
            .is_err()
    );
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert!(dropped.load(Ordering::SeqCst));
    assert!(
        wake.0.load(Ordering::SeqCst) > 0,
        "failure disposal must wake the retained HTTP writer"
    );
    let mut call = api.held.lock().unwrap().take().unwrap();
    let UploadData::Stream(stream) = &mut call.data else {
        panic!("retained stream fixture");
    };
    assert!(matches!(
        stream.as_mut().poll_next(&mut Context::from_waker(&waker)),
        Poll::Ready(None)
    ));
}

#[tokio::test]
async fn inline_shorthands_preserve_owned_representation_and_debug_redacts_content() {
    let secret = b"PRIVATE-UPLOAD";
    let encoded = base64::engine::general_purpose::STANDARD.encode(secret);
    for options in [
        UploadFileOptions::new(Bytes::from_static(b"PRIVATE-UPLOAD")),
        UploadFileOptions::new(secret.to_vec()),
        UploadFileOptions::new(encoded.clone()),
        UploadFileOptions::new(UploadData::Text("PRIVATE-UPLOAD".into())),
    ] {
        assert!(!format!("{:?}", options.data).contains("PRIVATE-UPLOAD"));
        assert!(!format!("{:?}", options.data).contains(&encoded));
        let api = Capture::default();
        upload_file(UploadApi::Files(&api), options).await.unwrap();
        let call = api.calls.lock().unwrap().pop().unwrap();
        assert_eq!(call.media_type, "text/plain");
        match call.data {
            UploadData::Bytes(bytes) => assert_eq!(bytes.as_ref(), secret),
            UploadData::Base64(value) => assert_eq!(value, encoded),
            UploadData::Text(value) => assert_eq!(value.as_bytes(), secret),
            UploadData::Stream(_) => panic!("inline shorthand became a stream"),
        }
    }
    let (data, _, _) = tracked();
    assert_eq!(format!("{data:?}"), "UploadData::Stream(..)");
}
