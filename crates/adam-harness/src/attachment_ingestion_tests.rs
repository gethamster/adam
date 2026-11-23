use super::tests::mock_sandbox;
use super::*;
use adam_definitions::BoxFuture;
use adam_definitions::tool::ToolError;
use adam_model::http::public_url::{
    HostLookup, PublicUrlHop, PublicUrlHopResponse, PublicUrlTransport,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::net::IpAddr;

struct Dns;
impl HostLookup for Dns {
    fn lookup<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
        Box::pin(async { Ok(vec!["93.184.216.34".parse().unwrap()]) })
    }
}
struct Transport {
    calls: Arc<Mutex<Vec<String>>>,
    body: Bytes,
    media_type: String,
}
impl PublicUrlTransport for Transport {
    fn fetch(&self, hop: PublicUrlHop) -> BoxFuture<'_, Result<PublicUrlHopResponse, ToolError>> {
        Box::pin(async move {
            assert!(
                hop.headers.is_empty(),
                "public fallback forwards no channel credentials"
            );
            hop.lookup
                .resolve(hop.url.host_str().unwrap())
                .await
                .map_err(|e| ToolError::message(e.to_string()))?;
            self.calls.lock().push(hop.url.to_string());
            let body = self.body.clone();
            Ok(PublicUrlHopResponse {
                status: 200,
                headers: BTreeMap::from([("content-type".into(), self.media_type.clone())]),
                body: Box::pin(futures::stream::once(async move { Ok(body) })),
            })
        })
    }
}
pub(super) fn network(
    body: &[u8],
    media_type: &str,
) -> (PublicUrlNetwork, Arc<Mutex<Vec<String>>>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    (
        PublicUrlNetwork {
            dns: Arc::new(Dns),
            transport: Arc::new(Transport {
                calls: calls.clone(),
                body: Bytes::copy_from_slice(body),
                media_type: media_type.into(),
            }),
        },
        calls,
    )
}
fn file(data: FileData) -> UserContentPart {
    UserContentPart::File {
        data,
        filename: Some("incoming.txt".into()),
        media_type: "text/plain".into(),
        provider_options: None,
    }
}
fn link(url: &str) -> UserContentPart {
    file(FileData::Url(url::Url::parse(url).unwrap()))
}
fn parts(content: UserContent) -> Vec<UserContentPart> {
    let UserContent::Parts(parts) = content else {
        panic!("parts")
    };
    parts
}

#[tokio::test]
async fn public_fallback_is_sequential_and_bounded_before_history() {
    let (sandbox, written) = mock_sandbox();
    let (net, calls) = network(b"downloaded", "text/plain; charset=utf-8");
    let incoming = (0..11)
        .map(|i| link(&format!("https://public.test/{i}")))
        .collect();
    let staged = parts(
        stage_attachments_with_network(UserContent::Parts(incoming), &sandbox, None, net)
            .await
            .unwrap(),
    );
    assert_eq!(calls.lock().len(), 10);
    assert_eq!(written.writes().len(), 10);
    assert!(staged[..10].iter().all(|part| matches!(part, UserContentPart::File { data: FileData::Url(url), .. } if is_sandbox_ref_url(url))));
    assert!(matches!(&staged[10], UserContentPart::Text { text, .. } if text.contains("10 links")));
}

#[tokio::test]
async fn unresolved_unsafe_oversized_and_html_inputs_become_safe_notes() {
    for (url, body, media_type, policy) in [
        ("http://public.test/f", b"ok".as_slice(), "text/plain", None),
        (
            "https://name:private-secret@127.0.0.1/f",
            b"ok".as_slice(),
            "text/plain",
            None,
        ),
        ("custom:declined", b"ok".as_slice(), "text/plain", None),
        (
            "https://public.test/f",
            b"<html>".as_slice(),
            "text/html",
            None,
        ),
        (
            "https://public.test/f",
            b"1234".as_slice(),
            "text/plain",
            Some(UploadPolicy::Config(
                adam_channel::upload_policy::UploadPolicyConfig {
                    max_bytes: 3,
                    allowed_media_types: adam_channel::upload_policy::AllowedMediaTypes::Any,
                },
            )),
        ),
    ] {
        let (sandbox, written) = mock_sandbox();
        let (net, _) = network(body, media_type);
        let adapter = ChannelAdapter {
            upload_policy: policy,
            ..ChannelAdapter::bare("test")
        };
        let staged = parts(
            stage_attachments_with_network(
                UserContent::Parts(vec![link(url)]),
                &sandbox,
                Some(&adapter),
                net,
            )
            .await
            .unwrap(),
        );
        assert!(
            matches!(&staged[0], UserContentPart::Text { text, .. } if !text.contains("private-secret"))
        );
        assert!(written.writes().is_empty());
    }
    let (sandbox, written) = mock_sandbox();
    let staged = parts(
        stage_attachments_for_adapter(
            UserContent::Parts(vec![file(FileData::Text("not base64".into()))]),
            &sandbox,
            None,
        )
        .await
        .unwrap(),
    );
    assert!(
        matches!(&staged[0], UserContentPart::Text { text, .. } if text.contains("could not be read"))
    );
    assert!(written.writes().is_empty());
}

#[tokio::test]
async fn unavailable_sandbox_does_not_admit_unresolved_files_but_keeps_provider_references() {
    let reference = file(FileData::Tagged(TaggedFileData::Reference {
        reference: serde_json::json!({"fileId":"provider-owned"}),
    }));
    let content = UserContent::Parts(vec![
        link("https://public.test/f"),
        file(FileData::Bytes(vec![1, 2])),
        reference.clone(),
    ]);
    let staged = parts(stage_attachments_to_sandbox(content).await.unwrap());
    assert!(staged[..2].iter().all(
        |part| matches!(part, UserContentPart::Text { text, .. } if text.contains("no sandbox"))
    ));
    assert_eq!(staged[2], reference);
}
