//! Configured Vercel Schedules HTTP operations and live occurrence resource lookup.

use std::any::Any;
use std::sync::Arc;

use adam_definitions::schedule_provider::{
    ScheduleCreate, ScheduleExpression, ScheduleList, SchedulePage, SchedulePatch,
    ScheduleProvider, ScheduleProviderContext, ScheduleRecord, ScheduleState,
};
use adam_definitions::{BoxError, BoxFuture, CancelToken};
use adam_protocol::JsonValue;
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, Url};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};

/// Resolves current backend credentials for each request, including lease operations.
pub type ScheduleTokenResolver =
    Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>;

/// Metadata retrieved from the actual configured Schedules service, without stored payloads.
#[derive(Clone, Debug)]
pub struct VercelScheduleResource {
    pub record: ScheduleRecord,
    pub namespace: String,
    pub source: String,
    pub target_topic: Option<String>,
}

/// A single configured service client; clones retain the same endpoint and credential resolver.
#[derive(Clone)]
pub struct VercelScheduleProvider {
    http: Arc<VercelHttp>,
}

impl VercelScheduleProvider {
    /// Configures a service endpoint. Plain HTTP is permitted only for explicit loopback fixtures.
    pub fn new(
        base_url: impl Into<String>,
        resolver: ScheduleTokenResolver,
    ) -> Result<Self, BoxError> {
        Ok(Self {
            http: Arc::new(VercelHttp::new(&base_url.into(), resolver)?),
        })
    }

    /// Shares the exact configured backend binding with a clone, never with a lookalike client.
    pub fn shares_backend(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.http, &other.http)
    }

    /// Supplies this backend's current credential resolver to its configured Queue consumer.
    pub fn token_resolver(&self) -> ScheduleTokenResolver {
        self.http.resolver.clone()
    }

    /// Uses the production endpoint and reads VERCEL_OIDC_TOKEN afresh for each request.
    pub fn from_environment() -> Result<Self, BoxError> {
        Self::new(
            "https://vercel-schedules.com",
            Arc::new(|| {
                Box::pin(async {
                    let token = std::env::var("VERCEL_OIDC_TOKEN")
                        .map_err(|_| "Vercel Schedules requires VERCEL_OIDC_TOKEN.")?;
                    if token.trim().is_empty() {
                        return Err("Vercel Schedules requires a nonempty OIDC token.".into());
                    }
                    Ok(token)
                })
            }),
        )
    }

    /// Fetches a live resource through this provider's actual configured service client.
    pub async fn get_delivery_resource(
        &self,
        name: &str,
        namespace: &str,
        abort: &CancelToken,
    ) -> Result<Option<VercelScheduleResource>, BoxError> {
        let url = self.schedule_url(name, namespace, None)?;
        let response = self.request(Method::GET, url, None, abort).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let wire: WireSchedule = self.read_json(response, abort).await?;
        let namespace = wire
            .namespace
            .clone()
            .ok_or("Schedule resource lacks namespace.")?;
        let source = wire
            .source
            .clone()
            .ok_or("Schedule resource lacks source.")?;
        require_identifier(&namespace)?;
        require_identifier(&source)?;
        let target = wire
            .target
            .as_ref()
            .ok_or("Schedule resource lacks target.")?;
        let target_topic = match target.kind.as_str() {
            "queue" => {
                let topic = target
                    .topic
                    .clone()
                    .ok_or("Queue schedule target lacks topic.")?;
                require_identifier(&topic)?;
                Some(topic)
            }
            _ => None,
        };
        Ok(Some(VercelScheduleResource {
            record: wire.into_record()?,
            namespace,
            source,
            target_topic,
        }))
    }

    fn schedule_url(
        &self,
        name: &str,
        namespace: &str,
        suffix: Option<&str>,
    ) -> Result<Url, BoxError> {
        // URL parsers normalize dot segments even when percent encoded.
        require_identifier(name)?;
        if matches!(name, "." | "..") {
            return Err("Invalid schedule resource name.".into());
        }
        require_identifier(namespace)?;
        let mut parts = vec!["v1", "schedules", name];
        if let Some(suffix) = suffix {
            parts.push(suffix);
        }
        let mut url = self.http.url(&parts)?;
        url.query_pairs_mut().append_pair("namespace", namespace);
        Ok(url)
    }

    async fn request(
        &self,
        method: Method,
        url: Url,
        body: Option<JsonValue>,
        abort: &CancelToken,
    ) -> Result<Response, BoxError> {
        let mut request = self
            .http
            .client
            .request(method, url)
            .header("x-vss-client", "sdk")
            .header("x-vss-framework", "eve");
        if let Some(body) = body {
            request = request.json(&body);
        }
        self.http.send(request, abort).await
    }

    async fn read_json<T: serde::de::DeserializeOwned>(
        &self,
        response: Response,
        abort: &CancelToken,
    ) -> Result<T, BoxError> {
        check_status(&response)?;
        let bytes = read_bounded(response, abort, 2 * 1024 * 1024).await?;
        serde_json::from_slice(&bytes).map_err(|_| "Malformed Schedules service response.".into())
    }

    async fn state_change(
        &self,
        context: ScheduleProviderContext,
        name: String,
        operation: &str,
    ) -> Result<ScheduleRecord, BoxError> {
        let url = self.schedule_url(&name, &context.namespace, Some(operation))?;
        let response = self
            .request(Method::POST, url, None, &context.abort)
            .await?;
        self.read_json::<WireSchedule>(response, &context.abort)
            .await?
            .into_record()
    }
}

impl ScheduleProvider for VercelScheduleProvider {
    fn kind(&self) -> &str {
        "vercel"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn validate_expression(&self, expression: &ScheduleExpression) -> Result<(), BoxError> {
        validate_vercel_expression(expression)
    }

    fn create(
        &self,
        context: ScheduleProviderContext,
        input: ScheduleCreate,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        Box::pin(async move {
            self.validate_expression(&input.expression)?;
            require_identifier(&input.name)?;
            require_identifier(&context.namespace)?;
            let mut body = expression_fields(&input.expression, false);
            body["name"] = json!(input.name);
            body["namespace"] = json!(context.namespace);
            body["payload"] = dispatch_payload(&context, input.payload)?;
            body["target"] = json!({"type":"queue","topic":queue_topic(&context.target.key)?});
            let response = self
                .request(
                    Method::POST,
                    self.http.url(&["v1", "schedules"])?,
                    Some(body),
                    &context.abort,
                )
                .await?;
            self.read_json::<WireSchedule>(response, &context.abort)
                .await?
                .into_record()
        })
    }

    fn list(
        &self,
        context: ScheduleProviderContext,
        input: ScheduleList,
    ) -> BoxFuture<'_, Result<SchedulePage, BoxError>> {
        Box::pin(async move {
            require_identifier(&context.namespace)?;
            if input.limit.is_some_and(|n| n == 0 || n > 100) {
                return Err("Schedule list limit must be between 1 and 100.".into());
            }
            let mut url = self.http.url(&["v1", "schedules"])?;
            {
                let mut query = url.query_pairs_mut();
                query.append_pair("namespace", &context.namespace);
                if let Some(cursor) = input
                    .cursor
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    query.append_pair("cursor", cursor);
                }
                if let Some(limit) = input.limit {
                    query.append_pair("limit", &limit.to_string());
                }
            }
            let response = self.request(Method::GET, url, None, &context.abort).await?;
            let page: WirePage = self.read_json(response, &context.abort).await?;
            Ok(SchedulePage {
                cursor: page.cursor,
                data: page
                    .data
                    .into_iter()
                    .map(WireSchedule::into_record)
                    .collect::<Result<_, _>>()?,
            })
        })
    }

    fn get(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<Option<ScheduleRecord>, BoxError>> {
        Box::pin(async move {
            let url = self.schedule_url(&name, &context.namespace, None)?;
            let response = self.request(Method::GET, url, None, &context.abort).await?;
            if response.status() == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            Ok(Some(
                self.read_json::<WireSchedule>(response, &context.abort)
                    .await?
                    .into_record()?,
            ))
        })
    }

    fn update(
        &self,
        context: ScheduleProviderContext,
        name: String,
        patch: SchedulePatch,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        Box::pin(async move {
            let mut body = json!({});
            if let Some(expression) = patch.expression {
                self.validate_expression(&expression)?;
                body = expression_fields(&expression, true);
            }
            if let Some(payload) = patch.payload {
                body["payload"] = dispatch_payload(&context, payload)?;
            }
            let url = self.schedule_url(&name, &context.namespace, None)?;
            let response = self
                .request(Method::PATCH, url, Some(body), &context.abort)
                .await?;
            self.read_json::<WireSchedule>(response, &context.abort)
                .await?
                .into_record()
        })
    }

    fn enable(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        Box::pin(self.state_change(context, name, "enable"))
    }
    fn disable(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>> {
        Box::pin(self.state_change(context, name, "disable"))
    }
    fn invoke(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let url = self.schedule_url(&name, &context.namespace, Some("invoke"))?;
            let response = self
                .request(Method::POST, url, None, &context.abort)
                .await?;
            check_status(&response)
        })
    }
    fn delete(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<bool, BoxError>> {
        Box::pin(async move {
            let url = self.schedule_url(&name, &context.namespace, None)?;
            let response = self
                .request(Method::DELETE, url, None, &context.abort)
                .await?;
            if response.status() == StatusCode::NOT_FOUND {
                return Ok(false);
            }
            check_status(&response)?;
            Ok(true)
        })
    }
}

fn expression_fields(expression: &ScheduleExpression, patch: bool) -> JsonValue {
    let (value, timezone, jitter) = match expression {
        ScheduleExpression::Cron {
            cron,
            timezone,
            jitter,
        } => (
            json!({"type":"cron","cron":cron}),
            timezone.as_deref(),
            *jitter,
        ),
        ScheduleExpression::Single { at, timezone } => {
            (json!({"type":"single","at":at}), timezone.as_deref(), None)
        }
    };
    let mut body = json!({"expression":value});
    if patch {
        body["timezone"] = json!(timezone.unwrap_or("UTC"));
        body["jitter"] = json!(jitter);
    } else {
        if let Some(timezone) = timezone {
            body["timezone"] = json!(timezone);
        }
        if let Some(jitter) = jitter {
            body["jitter"] = json!(jitter);
        }
    }
    body
}

fn dispatch_payload(
    context: &ScheduleProviderContext,
    payload: JsonValue,
) -> Result<JsonValue, BoxError> {
    require_identifier(&context.target.key)?;
    require_identifier(&context.collection)?;
    Ok(
        json!({"eve":{"version":1,"application":context.target.key,"collection":context.collection},"payload":payload}),
    )
}

pub(super) fn queue_topic(application: &str) -> Result<String, BoxError> {
    if application.trim().is_empty() {
        return Err("Schedule application must not be empty.".into());
    }
    Ok(format!(
        "__eve_schedule_{}",
        &hex::encode(Sha256::digest(application.trim().as_bytes()))[..32]
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSchedule {
    name: String,
    schedule_id: String,
    expression: ScheduleExpression,
    timezone: String,
    jitter: Option<u8>,
    state: ScheduleState,
    created_at: i64,
    updated_at: i64,
    namespace: Option<String>,
    source: Option<String>,
    target: Option<WireTarget>,
}
#[derive(Deserialize)]
struct WireTarget {
    #[serde(rename = "type")]
    kind: String,
    topic: Option<String>,
}
#[derive(Deserialize)]
struct WirePage {
    cursor: Option<String>,
    data: Vec<WireSchedule>,
}

impl WireSchedule {
    fn into_record(self) -> Result<ScheduleRecord, BoxError> {
        require_identifier(&self.name)?;
        require_identifier(&self.schedule_id)?;
        require_identifier(&self.timezone)?;
        let expression = match self.expression {
            ScheduleExpression::Cron { cron, .. } => ScheduleExpression::Cron {
                cron,
                timezone: Some(self.timezone),
                jitter: self.jitter,
            },
            ScheduleExpression::Single { at, .. } => ScheduleExpression::Single {
                at,
                timezone: Some(self.timezone),
            },
        };
        Ok(ScheduleRecord {
            name: self.name,
            schedule_id: self.schedule_id,
            expression,
            state: self.state,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

fn validate_vercel_expression(expression: &ScheduleExpression) -> Result<(), BoxError> {
    let ScheduleExpression::Cron { cron, .. } = expression else {
        return Ok(());
    };
    let fields: Vec<_> = cron.split(' ').collect();
    if fields.len() != 5
        || !cron
            .bytes()
            .all(|c| c.is_ascii_digit() || b"*,/- ".contains(&c))
    {
        return Err("Vercel Schedules requires five numeric cron fields.".into());
    }
    for (field, (min, max)) in fields
        .iter()
        .zip([(0, 59), (0, 23), (1, 31), (1, 12), (0, 6)])
    {
        for part in field.split(',') {
            let mut step = part.split('/');
            let range = step.next().unwrap_or_default();
            if let Some(n) = step.next()
                && n.parse::<u32>().ok().is_none_or(|n| n == 0)
            {
                return Err("Invalid Vercel cron step.".into());
            }
            if step.next().is_some() {
                return Err("Invalid Vercel cron step.".into());
            }
            if range == "*" {
                continue;
            }
            let values: Vec<_> = range
                .split('-')
                .map(str::parse::<u32>)
                .collect::<Result<_, _>>()?;
            if values.is_empty()
                || values.len() > 2
                || values[0] < min
                || *values.last().unwrap_or(&0) > max
                || values[0] > *values.last().unwrap_or(&0)
            {
                return Err("Vercel cron field is outside its supported range.".into());
            }
        }
    }
    if fields[2] != "*" && fields[4] != "*" {
        return Err("Vercel cron cannot set both day fields.".into());
    }
    Ok(())
}

/// Shared HTTP mechanics for the two concrete Vercel service adapters.
#[derive(Clone)]
pub(super) struct VercelHttp {
    pub(super) client: Client,
    base: Url,
    resolver: ScheduleTokenResolver,
}
impl VercelHttp {
    pub(super) fn new(base: &str, resolver: ScheduleTokenResolver) -> Result<Self, BoxError> {
        let mut base = Url::parse(base)?;
        let loopback = base.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
                || host == "[::1]"
        });
        if (base.scheme() != "https" && !(base.scheme() == "http" && loopback))
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err("Vercel endpoint must be HTTPS without credentials, query or fragment (explicit HTTP loopback is allowed).".into());
        }
        base.set_path(&format!("{}/", base.path().trim_end_matches('/')));
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self {
            client,
            base,
            resolver,
        })
    }
    pub(super) fn url(&self, parts: &[&str]) -> Result<Url, BoxError> {
        let path = parts
            .iter()
            .map(|part| encode_component(part))
            .collect::<Vec<_>>()
            .join("/");
        Ok(Url::parse(&format!("{}{path}", self.base))?)
    }
    pub(super) async fn send(
        &self,
        request: RequestBuilder,
        abort: &CancelToken,
    ) -> Result<Response, BoxError> {
        tokio::select! {
            biased;
            _ = abort.cancelled() => Err("Vercel request cancelled; any dispatched mutation may have committed.".into()),
            response = async {
                let token = (self.resolver)().await?;
                if token.trim().is_empty() { return Err("Vercel backend credential resolver returned an empty token.".into()); }
                let mut header = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|_| "Vercel backend credential is not a valid HTTP header.")?;
                header.set_sensitive(true);
                Ok(request.header(reqwest::header::AUTHORIZATION, header).send().await?)
            } => response,
        }
    }
}

// Matches the SDK's encodeURIComponent, rather than a URL path segment's wider safe set.
fn encode_component(value: &str) -> String {
    let mut encoded = String::new();
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    encoded
}

pub(super) fn require_identifier(value: &str) -> Result<(), BoxError> {
    if value.is_empty() || value.len() > 4096 || value.chars().any(char::is_control) {
        return Err("Vercel service identifier is missing or invalid.".into());
    }
    Ok(())
}

pub(super) fn check_status(response: &Response) -> Result<(), BoxError> {
    if response.status().is_success() {
        Ok(())
    } else {
        Err(format!(
            "Vercel service returned HTTP {}.",
            response.status().as_u16()
        )
        .into())
    }
}

pub(super) async fn read_bounded(
    mut response: Response,
    abort: &CancelToken,
    limit: usize,
) -> Result<Vec<u8>, BoxError> {
    if response.content_length().is_some_and(|n| n > limit as u64) {
        return Err("Vercel service response exceeds the allowed size.".into());
    }
    let mut bytes = Vec::new();
    loop {
        let chunk = tokio::select! {
            biased;
            _ = abort.cancelled() => return Err("Vercel response read cancelled.".into()),
            chunk = response.chunk() => chunk?,
        };
        let Some(chunk) = chunk else {
            break;
        };
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err("Vercel service response exceeds the allowed size.".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn provider() -> VercelScheduleProvider {
        VercelScheduleProvider::new(
            "http://127.0.0.1:1000/prefix/",
            Arc::new(|| Box::pin(async { Ok("fixture".into()) })),
        )
        .unwrap()
    }
    #[test]
    fn resource_urls_preserve_prefix_and_encode_untrusted_segments_and_namespace() {
        let url = provider()
            .schedule_url("a/b?#%", "ns /+?", Some("disable"))
            .unwrap();
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:1000/prefix/v1/schedules/a%2Fb%3F%23%25/disable?namespace=ns+%2F%2B%3F"
        );
        for name in ["", ".", ".."] {
            assert!(provider().schedule_url(name, "ns", None).is_err());
        }
    }
    #[test]
    fn binding_identity_is_the_actual_configured_instance_and_encoding_matches_sdk() {
        let first = provider();
        assert!(first.shares_backend(&first.clone()));
        assert!(!first.shares_backend(&provider()));
        assert_eq!(
            encode_component("a:+@$,&;=[] é"),
            "a%3A%2B%40%24%2C%26%3B%3D%5B%5D%20%C3%A9"
        );
    }

    #[test]
    fn endpoints_refuse_credentials_redirect_targets_and_plaintext_remote_hosts() {
        for base in [
            "http://remote.example",
            "https://user:secret@example.test",
            "https://example.test/?x=1",
            "https://example.test/#x",
            "file:///tmp/x",
        ] {
            assert!(
                VercelScheduleProvider::new(
                    base,
                    Arc::new(|| Box::pin(async { Ok("fixture".into()) }))
                )
                .is_err()
            );
        }
    }
    #[test]
    fn patch_clears_old_timing_fields_and_public_projection_omits_payload() {
        let expression = ScheduleExpression::Single {
            at: "2027-01-01T00:00".into(),
            timezone: None,
        };
        assert_eq!(
            expression_fields(&expression, true),
            json!({"expression":{"type":"single","at":"2027-01-01T00:00"},"timezone":"UTC","jitter":null})
        );
        let wire: WireSchedule = serde_json::from_value(json!({"name":"n","scheduleId":"s","expression":{"type":"single","at":"2027-01-01T00:00"},"timezone":"UTC","state":"active","createdAt":1,"updatedAt":2,"payload":{"secret":"not public"}})).unwrap();
        let record = serde_json::to_value(wire.into_record().unwrap()).unwrap();
        assert!(record.get("payload").is_none());
    }
    #[test]
    fn provider_cron_restrictions_fail_before_a_remote_write() {
        let cron = |s: &str| ScheduleExpression::Cron {
            cron: s.into(),
            timezone: None,
            jitter: None,
        };
        for invalid in [
            "0 0 * * MON",
            "0 0 1 * 1",
            "60 * * * *",
            "*/0 * * * *",
            "0 0 * *",
            "0 0 * * * *",
        ] {
            assert!(validate_vercel_expression(&cron(invalid)).is_err());
        }
        assert!(validate_vercel_expression(&cron("*/5 0-23 * * 0,6")).is_ok());
    }
}
