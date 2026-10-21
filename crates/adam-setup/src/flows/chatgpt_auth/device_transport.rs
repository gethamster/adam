//! Policy-owned RFC 8628 wrappers; bespoke ChatGPT login retains its own transport.
/// Native RFC 8628 poll through an application-configured, DNS-pinned transport.
/// The legacy [`super::poll_once`] explicitly delegates policy to its supplied raw client.
pub async fn poll_once_with_transport(
    http: &adam_oauth::OAuthHttpClient,
    token_endpoint: &str,
    client_id: &str,
    device_code: &str,
    now_ms: u64,
) -> Result<adam_oauth::device_code::DevicePollOutcome, adam_oauth::OAuthError> {
    adam_oauth::device_code::poll_device_token_with_transport(
        http,
        token_endpoint,
        client_id,
        device_code,
        now_ms,
    )
    .await
}

/// Native RFC 8628 start; private endpoints require exact authored-origin configuration.
pub async fn start_device_authorization_with_transport(
    http: &adam_oauth::OAuthHttpClient,
    device_authorization_endpoint: &str,
    client_id: &str,
    scopes: &[String],
) -> Result<adam_oauth::device_code::DeviceAuthorization, adam_oauth::OAuthError> {
    adam_oauth::device_code::request_device_code_with_transport(
        http,
        device_authorization_endpoint,
        client_id,
        scopes,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

    #[tokio::test]
    async fn generic_native_device_wrappers_use_explicit_origin_policy() {
        let server = MockServer::start().await;
        Mock::given(path("/device"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "device_code":"synthetic-device", "user_code":"SYNTHETIC", "verification_uri":"https://example.test/device"
            }))).mount(&server).await;
        Mock::given(path("/token"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({"error":"authorization_pending"})),
            )
            .mount(&server)
            .await;
        let http = adam_oauth::OAuthHttpClient::new();
        assert!(
            start_device_authorization_with_transport(
                &http,
                &format!("{}/device", server.uri()),
                "client",
                &[]
            )
            .await
            .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        let http = http.with_configured_origin(&server.uri()).unwrap();
        assert_eq!(
            start_device_authorization_with_transport(
                &http,
                &format!("{}/device", server.uri()),
                "client",
                &[]
            )
            .await
            .unwrap()
            .device_code,
            "synthetic-device"
        );
        assert_eq!(
            poll_once_with_transport(
                &http,
                &format!("{}/token", server.uri()),
                "client",
                "device",
                0
            )
            .await
            .unwrap(),
            adam_oauth::device_code::DevicePollOutcome::Pending
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[1].method, "POST");
    }
}
