//! Authenticated Queue polling with opaque service receipts bound to their receiving client.

use std::fmt;
use std::sync::Arc;

use adam_definitions::{BoxError, CancelToken};
use adam_protocol::JsonValue;
use base64::Engine;
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;

use super::vercel::{
    ScheduleTokenResolver, VercelHttp, check_status, read_bounded, require_identifier,
};

const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
const MAX_RECEIVE_BYTES: usize = 384 * 1024;
const LEASE_SECONDS: u32 = 300;

/// Explicit endpoint, region, consumer group and deployment selection for Queue pull mode.
#[derive(Clone)]
pub struct QueuePullClient {
    inner: Arc<QueueBinding>,
}

struct QueueBinding {
    http: VercelHttp,
    region: String,
    consumer_group: String,
    deployment: Option<String>,
}

impl fmt::Debug for QueuePullClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueuePullClient")
            .field("region", &self.inner.region)
            .field("consumer_group", &self.inner.consumer_group)
            .field("deployment", &self.inner.deployment)
            .finish_non_exhaustive()
    }
}

/// An actual decoded service delivery. Its lease cannot be reconstructed from application JSON.
#[derive(Clone)]
pub struct QueueDelivery {
    binding: Arc<QueueBinding>,
    topic: String,
    receipt_handle: String,
    payload: JsonValue,
    message_id: String,
    delivery_count: u32,
    timestamp: String,
    expires_at: String,
}

impl QueueDelivery {
    /// The topic actually consumed by the bound service client.
    pub fn topic(&self) -> &str {
        &self.topic
    }
    /// The JSON body returned by the authenticated Queue receive operation.
    pub fn payload(&self) -> &JsonValue {
        &self.payload
    }
    /// Service message identity, distinct from a schedule or native delivery identity.
    pub fn message_id(&self) -> &str {
        &self.message_id
    }
    /// The service's positive delivery attempt count.
    pub fn delivery_count(&self) -> u32 {
        self.delivery_count
    }
    /// Validated RFC3339 service publication timestamp.
    pub fn timestamp(&self) -> &str {
        &self.timestamp
    }
    /// Validated RFC3339 message retention deadline, not the current lease deadline.
    pub fn expires_at(&self) -> &str {
        &self.expires_at
    }
}

impl QueuePullClient {
    /// Configures pull routing. None explicitly omits the deployment header on every operation.
    pub fn new(
        base_url: String,
        region: String,
        consumer_group: String,
        resolver: ScheduleTokenResolver,
        deployment: Option<String>,
    ) -> Result<Self, BoxError> {
        require_queue_name(&region)?;
        require_queue_name(&consumer_group)?;
        if let Some(deployment) = &deployment {
            require_identifier(deployment)?;
        }
        Ok(Self {
            inner: Arc::new(QueueBinding {
                http: VercelHttp::new(&base_url, resolver)?,
                region,
                consumer_group,
                deployment,
            }),
        })
    }

    /// Receives at most one leased message, with no automatic HTTP retry or inline fallback.
    pub async fn receive(
        &self,
        topic: &str,
        abort: &CancelToken,
    ) -> Result<Option<QueueDelivery>, BoxError> {
        require_queue_name(topic)?;
        let url = self.receive_url(topic)?;
        let request = self
            .request(Method::POST, url)
            .header(reqwest::header::ACCEPT, "application/x-ndjson")
            .header("Vqs-Max-Messages", "1")
            .header("Vqs-Visibility-Timeout-Seconds", LEASE_SECONDS.to_string());
        let response = self.inner.http.send(request, abort).await?;
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(None);
        }
        check_status(&response)?;
        if response.status() != StatusCode::OK {
            return Err("Unexpected Queue receive status.".into());
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if !mime_type(content_type).eq_ignore_ascii_case("application/x-ndjson") {
            return Err("Queue receive did not return NDJSON.".into());
        }
        let bytes = read_bounded(response, abort, MAX_RECEIVE_BYTES).await?;
        Ok(Some(self.decode_delivery(topic, &bytes)?))
    }

    /// Acknowledges this client's actual receipt. Unknown outcomes are returned without retry.
    pub async fn acknowledge(
        &self,
        delivery: &QueueDelivery,
        abort: &CancelToken,
    ) -> Result<(), BoxError> {
        let url = self.lease_url(delivery)?;
        let response = self
            .inner
            .http
            .send(self.request(Method::DELETE, url), abort)
            .await?;
        check_status(&response)?;
        if response.status() != StatusCode::NO_CONTENT {
            return Err("Queue acknowledgment did not return its expected confirmation.".into());
        }
        Ok(())
    }

    /// Extends this actual service lease; failure leaves settlement responsibility with the caller.
    pub async fn renew(
        &self,
        delivery: &QueueDelivery,
        abort: &CancelToken,
    ) -> Result<(), BoxError> {
        let url = self.lease_url(delivery)?;
        let response = self
            .inner
            .http
            .send(
                self.request(Method::PATCH, url)
                    .json(&serde_json::json!({"visibilityTimeoutSeconds":LEASE_SECONDS})),
                abort,
            )
            .await?;
        check_status(&response)?;
        if response.status() != StatusCode::OK {
            return Err("Queue renewal did not return its expected confirmation.".into());
        }
        let bytes = read_bounded(response, abort, 4096).await?;
        let result: JsonValue =
            serde_json::from_slice(&bytes).map_err(|_| "Malformed Queue renewal confirmation.")?;
        if result.get("success") != Some(&JsonValue::Bool(true)) {
            return Err("Queue renewal was not confirmed.".into());
        }
        Ok(())
    }

    fn request(&self, method: Method, url: Url) -> reqwest::RequestBuilder {
        let request = self.inner.http.client.request(method, url);
        match &self.inner.deployment {
            Some(deployment) => request.header("Vqs-Deployment-Id", deployment),
            None => request,
        }
    }

    fn receive_url(&self, topic: &str) -> Result<Url, BoxError> {
        self.inner.http.url(&[
            "api",
            "v3",
            "topic",
            topic,
            "consumer",
            &self.inner.consumer_group,
        ])
    }

    fn lease_url(&self, delivery: &QueueDelivery) -> Result<Url, BoxError> {
        if !Arc::ptr_eq(&self.inner, &delivery.binding) {
            return Err("Queue receipt belongs to a different configured client.".into());
        }
        self.inner.http.url(&[
            "api",
            "v3",
            "topic",
            &delivery.topic,
            "consumer",
            &self.inner.consumer_group,
            "lease",
            &delivery.receipt_handle,
        ])
    }

    fn decode_delivery(&self, topic: &str, bytes: &[u8]) -> Result<QueueDelivery, BoxError> {
        if bytes.len() > MAX_RECEIVE_BYTES {
            return Err("Queue NDJSON exceeds the allowed size.".into());
        }
        let text = std::str::from_utf8(bytes).map_err(|_| "Queue NDJSON is not UTF-8.")?;
        let mut lines = text.lines().filter(|line| !line.trim().is_empty());
        let line = lines
            .next()
            .ok_or("Queue returned an empty successful receive body.")?;
        if lines.next().is_some() {
            return Err("Queue returned more than one message for a single-message lease.".into());
        }
        let wire: WireDelivery =
            serde_json::from_str(line).map_err(|_| "Malformed Queue delivery metadata.")?;
        for id in [
            &wire.message_id,
            &wire.receipt_handle,
            &wire.timestamp,
            &wire.expires_at,
        ] {
            require_identifier(id)?;
        }
        // A receipt is a path segment; dot segments must never normalize into another route.
        if matches!(wire.receipt_handle.as_str(), "." | "..") {
            return Err("Invalid Queue receipt handle.".into());
        }
        if wire.delivery_count == 0 {
            return Err("Queue delivery count must be positive.".into());
        }
        let timestamp = chrono::DateTime::parse_from_rfc3339(&wire.timestamp)
            .map_err(|_| "Invalid Queue publication timestamp.")?;
        let expires_at = chrono::DateTime::parse_from_rfc3339(&wire.expires_at)
            .map_err(|_| "Invalid Queue expiration timestamp.")?;
        if expires_at <= timestamp {
            return Err("Queue expiration must follow publication.".into());
        }
        let content_type = mime_type(&wire.content_type);
        if !content_type.eq_ignore_ascii_case("application/json")
            && !(content_type.starts_with("application/") && content_type.ends_with("+json"))
        {
            return Err("Schedule Queue body must use a JSON content type.".into());
        }
        if wire.body.len() > MAX_PAYLOAD_BYTES.div_ceil(3) * 4 {
            return Err("Queue body exceeds the allowed size.".into());
        }
        let payload = base64::engine::general_purpose::STANDARD
            .decode(wire.body)
            .map_err(|_| "Queue body is not valid base64.")?;
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err("Queue body exceeds the allowed size.".into());
        }
        let payload =
            serde_json::from_slice(&payload).map_err(|_| "Queue body is not valid JSON.")?;
        Ok(QueueDelivery {
            binding: self.inner.clone(),
            topic: topic.into(),
            receipt_handle: wire.receipt_handle,
            payload,
            message_id: wire.message_id,
            delivery_count: wire.delivery_count,
            timestamp: wire.timestamp,
            expires_at: wire.expires_at,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireDelivery {
    message_id: String,
    receipt_handle: String,
    delivery_count: u32,
    timestamp: String,
    expires_at: String,
    content_type: String,
    body: String,
}

fn mime_type(value: &str) -> &str {
    value.split(';').next().unwrap_or_default().trim()
}
fn require_queue_name(value: &str) -> Result<(), BoxError> {
    if value.is_empty()
        || value.len() > 512
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(
            "Queue routing name must contain only letters, digits, underscore and hyphen.".into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_client() -> QueuePullClient {
        QueuePullClient::new(
            "http://127.0.0.1:1000/proxy".into(),
            "iad1".into(),
            "native-group".into(),
            Arc::new(|| Box::pin(async { Ok("fixture".into()) })),
            None,
        )
        .unwrap()
    }
    fn wire() -> JsonValue {
        json!({"messageId":"msg-real","receiptHandle":"lease/a?b#c%","deliveryCount":1,
            "timestamp":"2026-11-21T00:00:00Z","expiresAt":"2026-11-22T00:00:00Z",
            "contentType":"application/json","body":base64::engine::general_purpose::STANDARD.encode(br#"{"source":"dynamic"}"#)})
    }
    fn decode(client: &QueuePullClient, value: &JsonValue) -> Result<QueueDelivery, BoxError> {
        client.decode_delivery("topic", &serde_json::to_vec(value).unwrap())
    }

    #[test]
    fn service_receipt_binding_survives_clone_but_cannot_cross_clients() {
        let client = make_client();
        let delivery = decode(&client, &wire()).unwrap();
        assert_eq!(delivery.payload(), &json!({"source":"dynamic"}));
        assert_eq!(delivery.message_id(), "msg-real");
        assert_eq!(delivery.delivery_count(), 1);
        assert_eq!(
            client.clone().lease_url(&delivery).unwrap().as_str(),
            "http://127.0.0.1:1000/proxy/api/v3/topic/topic/consumer/native-group/lease/lease%2Fa%3Fb%23c%25"
        );
        let other = make_client();
        assert!(other.lease_url(&delivery).is_err());
    }

    #[test]
    fn receive_refuses_missing_metadata_bad_body_and_extra_messages() {
        let client = make_client();
        let complete = wire();
        for field in [
            "messageId",
            "receiptHandle",
            "deliveryCount",
            "timestamp",
            "expiresAt",
            "contentType",
            "body",
        ] {
            let mut missing = complete.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(decode(&client, &missing).is_err(), "missing {field}");
        }
        for (field, bad) in [
            ("deliveryCount", json!(0)),
            ("timestamp", json!("invalid")),
            ("receiptHandle", json!("..")),
            ("body", json!("%%%")),
            ("contentType", json!("text/plain")),
        ] {
            let mut changed = complete.clone();
            changed[field] = bad;
            assert!(decode(&client, &changed).is_err(), "bad {field}");
        }
        let repeated = format!("{}\n{}\n", complete, complete);
        assert!(
            client
                .decode_delivery("topic", repeated.as_bytes())
                .is_err()
        );
        assert!(client.decode_delivery("topic", b"\n").is_err());
        let mut oversized = complete;
        oversized["body"] =
            json!(
                base64::engine::general_purpose::STANDARD.encode(vec![b'x'; MAX_PAYLOAD_BYTES + 1])
            );
        assert!(decode(&client, &oversized).is_err());
    }

    #[test]
    fn routing_and_deployment_selection_are_explicit() {
        let client = make_client();
        assert_eq!(
            client.receive_url("expected_topic").unwrap().as_str(),
            "http://127.0.0.1:1000/proxy/api/v3/topic/expected_topic/consumer/native-group"
        );
        let request = client
            .request(Method::POST, client.receive_url("topic").unwrap())
            .build()
            .unwrap();
        assert!(request.headers().get("Vqs-Deployment-Id").is_none());
        let pinned = QueuePullClient::new(
            "https://iad1.vercel-queue.com".into(),
            "iad1".into(),
            "native".into(),
            Arc::new(|| Box::pin(async { Ok("fixture".into()) })),
            Some("deployment-real".into()),
        )
        .unwrap();
        let request = pinned
            .request(Method::POST, pinned.receive_url("topic").unwrap())
            .build()
            .unwrap();
        assert_eq!(request.headers()["Vqs-Deployment-Id"], "deployment-real");
        assert!(require_queue_name("topic/foreign").is_err());
        assert!(require_queue_name("").is_err());
    }
}
