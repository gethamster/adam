//! OpenAI Files upload foundation at AI 2c6996ec. Optional lifecycle is not qualified here.
#![allow(clippy::result_large_err)]
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;
use adam_model::files::{
    FilesApi, UploadApi, UploadData, UploadFileCall, UploadFileOptions, upload_file,
};
use adam_model::model_auth::transport::{ModelAuth, ModelCredentialSource};
use adam_model::model_auth::{CredentialKind, DevelopmentModelCredential};
use adam_model::providers::openai_files::OpenAiFiles;
use adam_model::{ModelError, ModelResult};
use bytes::Bytes;
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{method, path},
};

#[path = "upstream_openai_file_upload/streaming.rs"]
mod streaming;

fn object(value: Value) -> adam_protocol::JsonObject {
    value.as_object().unwrap().clone()
}
fn response() -> Value {
    json!({"id":"file-produced","object":"file","bytes":12.5,"created_at":1700000000.125,
        "filename":"provider.txt","purpose":"user_data","status":"processed","expires_at":1700000100.5})
}
async fn fixture(server: &MockServer, body: Value) {
    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/v1/files"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}
fn api(server: &MockServer) -> OpenAiFiles {
    OpenAiFiles::new("upload-fixture-key").with_base_url(format!("{}/v1", server.uri()))
}
fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|w| w == needle)
}
fn multipart(request: &Request) -> Vec<(String, Vec<u8>)> {
    let content_type = request.headers["content-type"].to_str().unwrap();
    let boundary = content_type
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap();
    let separator = format!("--{boundary}").into_bytes();
    let starts: Vec<_> = request
        .body
        .windows(separator.len())
        .enumerate()
        .filter_map(|(i, b)| (b == separator).then_some(i))
        .collect();
    assert_eq!(starts.first(), Some(&0));
    assert_eq!(
        &request.body[*starts.last().unwrap()..],
        format!("--{boundary}--\r\n").as_bytes()
    );
    starts
        .windows(2)
        .map(|pair| {
            let part = &request.body[pair[0] + separator.len() + 2..pair[1] - 2];
            let split = part.windows(4).position(|b| b == b"\r\n\r\n").unwrap();
            (
                String::from_utf8(part[..split].to_vec()).unwrap(),
                part[split + 4..].to_vec(),
            )
        })
        .collect()
}
fn field<'a>(parts: &'a [(String, Vec<u8>)], name: &str) -> &'a [u8] {
    &parts
        .iter()
        .find(|(header, _)| header.contains(&format!("name=\"{name}\"")))
        .unwrap()
        .1
}

#[tokio::test]
async fn direct_files_capability_uploads_without_the_core_adapter() {
    let server = MockServer::start().await;
    fixture(&server, json!({"id":"file-direct"})).await;
    let result = api(&server)
        .upload_file(UploadFileCall {
            data: UploadData::Bytes(Bytes::from_static(b"direct bytes")),
            media_type: "application/custom".into(),
            filename: None,
            headers: BTreeMap::new(),
            provider_options: None,
            abort: None,
        })
        .await
        .unwrap();
    assert_eq!(result.provider_reference["openai"], "file-direct");
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    let parts = multipart(&calls[0]);
    assert_eq!(field(&parts, "file"), b"direct bytes");
    assert_eq!(field(&parts, "purpose"), b"assistants");
}

#[tokio::test]
async fn buffered_upload_sends_actual_bytes_auth_defaults_and_response_metadata() {
    let server = MockServer::start().await;
    for data in [
        UploadData::Bytes(Bytes::from_static(b"%PDF raw")),
        UploadData::Base64("JVBERiByYXc=".into()),
        UploadData::Text("%PDF raw".into()),
    ] {
        fixture(&server, response()).await;
        let client = api(&server).with_headers(BTreeMap::from([
            ("openai-organization".into(), "org-fixture".into()),
            ("openai-project".into(), "project-fixture".into()),
            ("x-order".into(), "configured".into()),
            ("user-agent".into(), "upload-fixture/1.0".into()),
        ]));
        let mut options = UploadFileOptions::new(data);
        options.filename = Some("requested.pdf".into());
        options.media_type = Some("application/pdf".into());
        options.headers = BTreeMap::from([("x-order".into(), "per-call".into())]);
        let abort = CancelToken::new();
        options.abort = Some(abort.clone());
        let result = upload_file(UploadApi::Files(&client), options)
            .await
            .unwrap();
        assert_eq!(
            result.provider_reference,
            BTreeMap::from([("openai".into(), "file-produced".into())])
        );
        assert_eq!(result.media_type.as_deref(), Some("application/pdf"));
        assert_eq!(result.filename.as_deref(), Some("provider.txt"));
        assert_eq!(result.byte_size, Some(12.5));
        assert_eq!(
            result.created_at,
            Some(UNIX_EPOCH + Duration::from_millis(1_700_000_000_125))
        );
        assert_eq!(
            result.expires_at,
            Some(UNIX_EPOCH + Duration::from_millis(1_700_000_100_500))
        );
        assert_eq!(
            result.provider_metadata.unwrap()["openai"],
            json!({
                "filename":"provider.txt","purpose":"user_data","bytes":12.5,"createdAt":1700000000.125,
                "status":"processed","expiresAt":1700000100.5
            })
        );
        assert!(result.warnings.is_empty());
        assert!(
            !abort.is_cancelled(),
            "successful upload must not cancel the caller's token"
        );
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(call.headers["authorization"], "Bearer upload-fixture-key");
        assert_eq!(call.headers["openai-organization"], "org-fixture");
        assert_eq!(call.headers["openai-project"], "project-fixture");
        assert_eq!(call.headers["x-order"], "per-call");
        assert!(
            call.headers["user-agent"]
                .to_str()
                .unwrap()
                .contains(adam_model::http::USER_AGENT)
        );
        assert_eq!(
            call.headers["user-agent"],
            format!("upload-fixture/1.0 {}", adam_model::http::USER_AGENT)
        );
        let parts = multipart(call);
        assert_eq!(field(&parts, "file"), b"%PDF raw");
        assert_eq!(field(&parts, "purpose"), b"assistants");
        assert!(parts[0].0.contains("name=\"file\"")); // buffered FormData order
        assert!(parts[0].0.contains("filename=\"requested.pdf\""));
        assert!(parts[0].0.contains("Content-Type: application/pdf"));
        assert!(!parts.iter().any(|p| p.0.contains("expires_after")));
    }
}

#[tokio::test]
async fn upload_preserves_arbitrary_purpose_finite_numeric_expiry_and_ignores_foreign_options() {
    let server = MockServer::start().await;
    for (purpose, expiry, expected) in [
        ("user_data", 3600.0, "3600"),
        ("", -2.5, "-2.5"),
        ("custom-purpose", 0.0, "0"),
        ("zero", -0.0, "0"),
        ("decimal-threshold", 1e-6, "0.000001"),
        ("tiny", 1e-7, "1e-7"),
        ("large-decimal", 1e20, "100000000000000000000"),
        ("large", 1e21, "1e+21"),
        ("negative-large", -1.25e21, "-1.25e+21"),
    ] {
        fixture(&server, json!({"id":"file-expiry"})).await;
        let mut options = UploadFileOptions::new(UploadData::Text("text".into()));
        options.provider_options = Some(object(
            json!({"openai":{"purpose":purpose,"expiresAfter":expiry},"foreign":{"purpose":"wrong"}}),
        ));
        upload_file(UploadApi::Files(&api(&server)), options)
            .await
            .unwrap();
        let calls = server.received_requests().await.unwrap();
        let parts = multipart(&calls[0]);
        assert_eq!(field(&parts, "purpose"), purpose.as_bytes());
        assert_eq!(field(&parts, "expires_after[anchor]"), b"created_at");
        assert_eq!(field(&parts, "expires_after[seconds]"), expected.as_bytes());
    }
}

#[tokio::test]
async fn upload_filename_nullish_precedence_and_optional_fields_follow_the_pinned_response() {
    let server = MockServer::start().await;
    for (reported, requested, expected) in [
        (None, None, None),
        (None, Some("input.txt"), Some("input.txt")),
        (Some(Value::Null), Some("input.txt"), Some("input.txt")),
        (Some(json!("")), Some("input.txt"), None),
        (None, Some(""), None),
        (
            Some(json!("server.txt")),
            Some("input.txt"),
            Some("server.txt"),
        ),
    ] {
        let mut body = json!({"id":"file-optional","object":null,"bytes":null,"created_at":null,"expires_at":null});
        if let Some(name) = reported {
            body["filename"] = name;
        }
        fixture(&server, body).await;
        let mut options = UploadFileOptions::new(UploadData::Bytes(Bytes::new()));
        options.filename = requested.map(str::to_owned);
        let result = upload_file(UploadApi::Files(&api(&server)), options)
            .await
            .unwrap();
        assert_eq!(result.filename.as_deref(), expected);
        assert_eq!(result.byte_size, None);
        assert_eq!(result.created_at, None);
        assert_eq!(result.expires_at, None);
        let calls = server.received_requests().await.unwrap();
        let parts = multipart(&calls[0]);
        assert!(
            parts[0]
                .0
                .contains(&format!("filename=\"{}\"", requested.unwrap_or("blob")))
        );
        assert_eq!(
            result.media_type.as_deref(),
            Some("application/octet-stream")
        );
    }
}

#[tokio::test]
async fn invalid_options_and_preaborted_uploads_release_never_entered_streams_before_http() {
    let server = MockServer::start().await;
    for invalid in [
        json!({"purpose":1}),
        json!({"purpose":null}),
        json!({"expiresAfter":"3600"}),
        json!({"expiresAfter":null}),
        json!("not-an-options-object"),
    ] {
        fixture(&server, response()).await;
        let (data, dropped, polls) = streaming::tracked(None);
        let mut options = UploadFileOptions::new(data);
        options.provider_options = Some(object(json!({"openai":invalid})));
        assert!(
            upload_file(UploadApi::Files(&api(&server)), options)
                .await
                .is_err()
        );
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        assert!(server.received_requests().await.unwrap().is_empty());
    }
    let (data, dropped, polls) = streaming::tracked(None);
    let abort = CancelToken::new();
    abort.cancel();
    let mut options = UploadFileOptions::new(data);
    options.abort = Some(abort);
    assert!(matches!(
        upload_file(UploadApi::Files(&api(&server)), options).await,
        Err(ModelError::Aborted)
    ));
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn invalid_response_and_status_errors_never_embed_the_uploaded_payload() {
    let server = MockServer::start().await;
    for body in [
        json!({}),
        json!({"id":42}),
        json!({"id":"file","bytes":"12"}),
        json!({"id":"file","created_at":"yesterday"}),
    ] {
        fixture(&server, body).await;
        let mut options = UploadFileOptions::new(UploadData::Text("PRIVATE-UPLOAD-BYTES".into()));
        options.filename = Some("private.txt".into());
        let error = upload_file(UploadApi::Files(&api(&server)), options)
            .await
            .unwrap_err();
        assert!(matches!(error, ModelError::Parse { .. }));
        assert!(!format!("{error:?}").contains("PRIVATE-UPLOAD-BYTES"));
    }
    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(json!({"error":{"message":"bad file"}})),
        )
        .mount(&server)
        .await;
    let error = upload_file(
        UploadApi::Files(&api(&server)),
        UploadFileOptions::new(UploadData::Text("PRIVATE-UPLOAD-BYTES".into())),
    )
    .await
    .unwrap_err();
    assert_eq!(error.status_code(), Some(400));
    assert!(!format!("{error:?}").contains("PRIVATE-UPLOAD-BYTES"));
}

struct RotatingAuth {
    resolutions: AtomicUsize,
}
impl ModelCredentialSource for RotatingAuth {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        _: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            assert!(rejected.is_none(), "a consumed upload cannot be replayed");
            let index = self.resolutions.fetch_add(1, Ordering::SeqCst);
            Ok(DevelopmentModelCredential::new(
                CredentialKind::Oauth,
                format!("credential-{index}"),
            ))
        })
    }
    fn retry_unauthorized(&self, _: &DevelopmentModelCredential) -> bool {
        true
    }
}

#[tokio::test]
async fn credentials_resolve_per_call_and_unauthorized_upload_is_never_replayed() {
    let server = MockServer::start().await;
    let auth = Arc::new(RotatingAuth {
        resolutions: AtomicUsize::new(0),
    });
    let client = OpenAiFiles::new(ModelAuth::Source(auth.clone()))
        .with_base_url(format!("{}/v1", server.uri()));
    fixture(&server, response()).await;
    for _ in 0..2 {
        upload_file(
            UploadApi::Files(&client),
            UploadFileOptions::new(UploadData::Text("file".into())),
        )
        .await
        .unwrap();
    }
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].headers["authorization"], "Bearer credential-0");
    assert_eq!(calls[1].headers["authorization"], "Bearer credential-1");
    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    let error = upload_file(
        UploadApi::Files(&client),
        UploadFileOptions::new(UploadData::stream(futures::stream::iter([Ok(
            Bytes::from_static(b"one-shot"),
        )]))),
    )
    .await
    .unwrap_err();
    assert_eq!(error.status_code(), Some(401));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert_eq!(auth.resolutions.load(Ordering::SeqCst), 3);
    let debug = format!("{client:?}");
    assert!(!debug.contains("credential-"));
}

#[tokio::test]
async fn authenticated_redirects_do_not_forward_credentials_or_file_bytes_to_another_origin() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/stolen", foreign.uri())),
        )
        .mount(&origin)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response()))
        .mount(&foreign)
        .await;
    let error = upload_file(
        UploadApi::Files(&api(&origin)),
        UploadFileOptions::new(UploadData::Text("private redirected content".into())),
    )
    .await
    .unwrap_err();
    assert_eq!(error.status_code(), Some(307));
    assert!(foreign.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn actual_upload_result_feeds_compatible_json_and_sse_user_requests_without_another_upload() {
    use adam_model::{LanguageModel, ModelRequest, providers::OpenAiChatModel};
    let server = MockServer::start().await;
    fixture(&server, json!({"id":"file-from-upload-example"})).await;
    Mock::given(method("POST")).and(path("/v1/chat/completions"))
        .respond_with(|request: &Request| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            if body["stream"] == true {
                ResponseTemplate::new(200).set_body_raw(concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"uploaded\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"),"text/event-stream")
            } else {
                ResponseTemplate::new(200).set_body_json(json!({"choices":[{"message":{"role":"assistant","content":"uploaded"},"finish_reason":"stop"}]}))
            }
        }).mount(&server).await;
    let mut options = UploadFileOptions::new(UploadData::Text("%PDF source example".into()));
    options.filename = Some("ai.pdf".into());
    options.provider_options = Some(object(json!({"openai":{"purpose":"user_data"}})));
    let uploaded = upload_file(UploadApi::Files(&api(&server)), options)
        .await
        .unwrap();
    let model = OpenAiChatModel::new("compatible-example", "upload-fixture-key")
        .with_base_url(format!("{}/v1", server.uri()))
        .with_provider("openai", "openai");
    for stream in [false, true] {
        let mut request = ModelRequest::new(serde_json::from_value(json!([
            {"role":"user","content":[{"type":"file","mediaType":"application/pdf","filename":"ai.pdf",
              "data":{"type":"reference","reference":uploaded.provider_reference}}]}
        ])).unwrap());
        request.provider_options = Some(object(json!({"openai":{"stream":stream}})));
        model.generate(request).await.unwrap();
    }
    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls.iter().filter(|r| r.url.path() == "/v1/files").count(),
        1
    );
    let chats: Vec<_> = calls
        .iter()
        .filter(|r| r.url.path() == "/v1/chat/completions")
        .collect();
    assert_eq!(chats.len(), 2);
    for call in chats {
        let body: Value = serde_json::from_slice(&call.body).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([{"type":"file","file":{"file_id":"file-from-upload-example"}}])
        );
    }
}

struct PendingAuth {
    entered: CancelToken,
    resolutions: AtomicUsize,
}
impl ModelCredentialSource for PendingAuth {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        _: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            assert!(rejected.is_none());
            self.resolutions.fetch_add(1, Ordering::SeqCst);
            self.entered.cancel();
            // Deliberately ignores the caller token: the one-shot sender must
            // interrupt a credential source which never resolves on its own.
            futures::future::pending().await
        })
    }
    fn retry_unauthorized(&self, _: &DevelopmentModelCredential) -> bool {
        panic!("an unresolved one-shot upload must never enter credential replay")
    }
}

#[tokio::test]
#[allow(clippy::disallowed_methods)] // Bounded local fixture deadlines, no durable workflow body.
async fn pending_auth_cancellation_and_future_drop_release_unpolled_sources_for_core_and_direct_api()
 {
    let server = MockServer::start().await;
    for direct in [false, true] {
        for cancel in [false, true] {
            let auth = Arc::new(PendingAuth {
                entered: CancelToken::new(),
                resolutions: AtomicUsize::new(0),
            });
            let client = OpenAiFiles::new(ModelAuth::Source(auth.clone()))
                .with_base_url(format!("{}/v1", server.uri()));
            let (data, dropped, polls) = streaming::tracked(None);
            let abort = CancelToken::new();
            let owned_abort = abort.clone();
            let upload = tokio::spawn(async move {
                if direct {
                    client
                        .upload_file(UploadFileCall {
                            data,
                            media_type: "application/octet-stream".into(),
                            filename: None,
                            headers: BTreeMap::new(),
                            provider_options: None,
                            abort: Some(owned_abort),
                        })
                        .await
                } else {
                    let mut options = UploadFileOptions::new(data);
                    options.abort = Some(owned_abort);
                    upload_file(UploadApi::Files(&client), options).await
                }
            });
            tokio::time::timeout(Duration::from_secs(3), auth.entered.cancelled())
                .await
                .expect("fixture did not enter credential resolution");
            assert_eq!(auth.resolutions.load(Ordering::SeqCst), 1);
            assert_eq!(polls.load(Ordering::SeqCst), 0);
            assert!(
                !dropped.load(Ordering::SeqCst),
                "pending auth still owns its source"
            );
            assert!(server.received_requests().await.unwrap().is_empty());
            if cancel {
                abort.cancel();
                let error = tokio::time::timeout(Duration::from_secs(3), upload)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err();
                assert!(matches!(error, ModelError::Aborted));
            } else {
                upload.abort();
                assert!(
                    tokio::time::timeout(Duration::from_secs(3), upload)
                        .await
                        .unwrap()
                        .unwrap_err()
                        .is_cancelled()
                );
            }
            streaming::dropped_promptly(&dropped).await;
            assert_eq!(polls.load(Ordering::SeqCst), 0);
            assert_eq!(auth.resolutions.load(Ordering::SeqCst), 1);
            assert!(server.received_requests().await.unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn buffered_formdata_uses_blob_mime_and_percent_escaped_filename_rules() {
    let server = MockServer::start().await;
    for (media_type, expected_type) in [
        ("APPLICATION/PDF", "application/pdf"),
        ("", "application/octet-stream"),
        ("text/pläin", "application/octet-stream"),
        (
            "text/plain\r\nX-Injection: blocked",
            "application/octet-stream",
        ),
    ] {
        fixture(&server, json!({"id":"file-buffered-headers"})).await;
        let mut options = UploadFileOptions::new(UploadData::Text("literal upload".into()));
        options.media_type = Some(media_type.into());
        options.filename = Some("line\r\n\"\\name.txt".into());
        let result = upload_file(UploadApi::Files(&api(&server)), options)
            .await
            .unwrap();
        // Core/result metadata keeps the supplied type; only the Blob wire type normalizes.
        assert_eq!(result.media_type.as_deref(), Some(media_type));
        let requests = server.received_requests().await.unwrap();
        let parts = multipart(&requests[0]);
        let header = &parts[0].0;
        assert!(
            header.contains("filename=\"line%0D%0A%22\\name.txt\""),
            "{header:?}"
        );
        assert!(
            header.ends_with(&format!("Content-Type: {expected_type}")),
            "{header:?}"
        );
        assert_eq!(field(&parts, "file"), b"literal upload");
    }
}

#[tokio::test]
async fn multipart_boundary_owns_exactly_one_content_type_after_configured_and_call_headers() {
    let server = MockServer::start().await;
    for streaming in [false, true] {
        fixture(&server, json!({"id":"file-owned-boundary"})).await;
        let client = api(&server).with_headers(BTreeMap::from([
            ("Content-Type".into(), "application/configured".into()),
            ("X-Preserved".into(), "configured".into()),
        ]));
        let data = if streaming {
            UploadData::stream(futures::stream::iter([Ok(Bytes::from_static(
                b"boundary bytes",
            ))]))
        } else {
            UploadData::Text("boundary bytes".into())
        };
        let mut options = UploadFileOptions::new(data);
        options.headers = BTreeMap::from([
            (
                "content-TYPE".into(),
                "multipart/form-data; boundary=wrong".into(),
            ),
            ("x-preserved".into(), "per-call".into()),
        ]);
        upload_file(UploadApi::Files(&client), options)
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        let request = &requests[0];
        assert_eq!(request.headers.get_all("content-type").iter().count(), 1);
        assert_eq!(request.headers["x-preserved"], "per-call");
        assert_eq!(
            request.headers["authorization"],
            "Bearer upload-fixture-key"
        );
        assert_eq!(field(&multipart(request), "file"), b"boundary bytes");
    }
}

#[tokio::test]
async fn invalid_inline_data_and_headers_fail_before_http_without_echoing_private_input() {
    let server = MockServer::start().await;
    for headers in [
        BTreeMap::from([("invalid name".into(), "private-value".into())]),
        BTreeMap::from([("x-header".into(), "private-value\r\ninjected: value".into())]),
    ] {
        let (data, dropped, polls) = streaming::tracked(None);
        let mut options = UploadFileOptions::new(data);
        options.headers = headers;
        let error = upload_file(UploadApi::Files(&api(&server)), options)
            .await
            .unwrap_err();
        assert!(matches!(error, ModelError::Config(_)));
        assert!(!format!("{error:?}").contains("private-value"));
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(polls.load(Ordering::SeqCst), 0);
    }
    for invalid_data in ["PRIVATE-INVALID-=BASE64", "!!"] {
        for explicit_mime in [false, true] {
            let mut options = UploadFileOptions::new(UploadData::Base64(invalid_data.into()));
            if explicit_mime {
                options.media_type = Some("application/custom".into());
            }
            let error = upload_file(UploadApi::Files(&api(&server)), options)
                .await
                .unwrap_err();
            assert!(matches!(error, ModelError::Config(_)));
            assert!(!format!("{error:?}").contains("PRIVATE-INVALID"));
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
#[allow(clippy::disallowed_methods)] // A bounded local socket fixture.
async fn request_source_failure_and_truncated_response_return_sanitized_transport_errors() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let server = MockServer::start().await;
    let data = UploadData::stream(futures::stream::iter([
        Ok(Bytes::from_static(b"prefix")),
        Err(ModelError::other("PRIVATE-UPLOAD-SOURCE-ERROR")),
    ]));
    let error = upload_file(
        UploadApi::Files(&api(&server)),
        UploadFileOptions::new(data),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ModelError::Network { .. }));
    assert!(!format!("{error:?}").contains("PRIVATE-UPLOAD-SOURCE-ERROR"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let socket = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            socket.read_exact(&mut byte).await.unwrap();
            request.push(byte[0]);
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
    });
    let client = OpenAiFiles::new("local-test-key").with_base_url(origin);
    let upload = upload_file(
        UploadApi::Files(&client),
        UploadFileOptions::new(UploadData::Text("private content".into())),
    );
    let error = tokio::time::timeout(Duration::from_secs(3), upload)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, ModelError::Network { .. }));
    assert!(!format!("{error:?}").contains("private content"));
    socket.await.unwrap();
}

#[tokio::test]
async fn buffered_formdata_normalizes_scalar_linebreaks_while_streaming_keeps_values_literal() {
    let server = MockServer::start().await;
    for streaming in [false, true] {
        for purpose in ["one\ntwo", "one\rtwo", "one\r\ntwo"] {
            fixture(&server, json!({"id":"file-purpose-linebreaks"})).await;
            let data = if streaming {
                UploadData::stream(futures::stream::iter([Ok(Bytes::from_static(
                    b"file bytes",
                ))]))
            } else {
                UploadData::Text("file bytes".into())
            };
            let mut options = UploadFileOptions::new(data);
            options.provider_options = Some(object(json!({"openai":{"purpose":purpose}})));
            upload_file(UploadApi::Files(&api(&server)), options)
                .await
                .unwrap();
            let requests = server.received_requests().await.unwrap();
            let parts = multipart(&requests[0]);
            assert_eq!(
                field(&parts, "purpose"),
                if streaming {
                    purpose.as_bytes()
                } else {
                    b"one\r\ntwo"
                }
            );
            assert_eq!(field(&parts, "file"), b"file bytes");
        }
    }
}
