//! Native Gemini GenerateContent client; Vertex uses the same wire protocol with bearer auth.
use crate::model_auth::transport::{ModelAuth, send_authenticated};
use crate::{
    LanguageModel, ModelError, ModelRequest, ModelResult, ModelStream, ModelStreamPart, ModelUsage,
};
use adam_definitions::BoxFuture;
use adam_protocol::JsonObject;
use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::Duration;

// Custom API-key headers are not stripped by reqwest on cross-origin redirects.
// Refuse every redirect so neither credentials nor the conversation can move origins.
static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(crate::http::USER_AGENT)
        .connect_timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("Google HTTP client builds")
});

/// GenerateContent text, reasoning and tool adapter. Generated media and partial Vertex
/// function arguments currently return an explicit unsupported error. Strict token-budget
/// admission remains disabled until exact counting and all-output ceilings are qualified.
#[derive(Clone)]
pub struct GoogleModel {
    model_id: String,
    auth: ModelAuth,
    base_url: String,
    vertex: bool,
    headers: BTreeMap<String, String>,
    client: Option<reqwest::Client>,
}
impl std::fmt::Debug for GoogleModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GoogleModel")
            .field("model_id", &self.model_id)
            .field("base_url", &self.base_url)
            .field("vertex", &self.vertex)
            .finish()
    }
}
impl GoogleModel {
    pub fn new(id: impl Into<String>, auth: impl Into<ModelAuth>) -> Self {
        Self {
            model_id: id.into(),
            auth: auth.into(),
            base_url: "https://generativelanguage.googleapis.com/v1beta".into(),
            vertex: false,
            headers: BTreeMap::new(),
            client: None,
        }
    }
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into().trim_end_matches('/').into();
        self
    }
    /// The root before `/models/<id>`, e.g. a Vertex publisher root. Auth is a bearer credential.
    pub fn with_vertex_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into().trim_end_matches('/').into();
        self.vertex = true;
        self
    }
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
    /// Use a host-owned HTTP transport, including its proxy and redirect policies.
    /// The default transport remains unchanged when this is not called.
    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.client = Some(client);
        self
    }
    pub fn build_body(&self, request: &ModelRequest) -> ModelResult<JsonObject> {
        Ok(super::google_options::prepare(&self.model_id, self.vertex, request)?.body)
    }
    /// Executes bounded JSON GenerateContent; ordinary generation retains SSE collection.
    pub fn generate_nonstream(
        &self,
        request: ModelRequest,
    ) -> BoxFuture<'_, ModelResult<crate::GenerateResult>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let prepared = super::google_options::prepare(&self.model_id, self.vertex, &request)?;
            let response = self.send_request(&prepared.body, &request, false).await?;
            let value =
                super::json_completion::read(self.provider(), response, request.abort.as_ref())
                    .await?;
            crate::model::collect_stream(super::google_stream::json_response(
                self.clone(),
                prepared,
                request,
                value,
            ))
            .await
        })
    }
    pub(super) fn namespaces(&self) -> &'static [&'static str] {
        if self.vertex {
            &["googleVertex", "vertex"]
        } else {
            &["google"]
        }
    }
    pub(super) async fn send_body(
        &self,
        body: &JsonObject,
        request: &ModelRequest,
    ) -> ModelResult<reqwest::Response> {
        self.send_request(body, request, true).await
    }
    async fn send_request(
        &self,
        body: &JsonObject,
        request: &ModelRequest,
        streaming: bool,
    ) -> ModelResult<reqwest::Response> {
        let path = if self.model_id.contains('/') {
            self.model_id.clone()
        } else {
            format!("models/{}", self.model_id)
        };
        if self.model_id.is_empty()
            || self.model_id.contains(['?', '#', '\\', ':'])
            || self
                .model_id
                .split('/')
                .any(|segment| segment == "." || segment == ".." || segment.is_empty())
        {
            return Err(ModelError::config(
                "Google model ID contains invalid URL path components.",
            ));
        }
        let mut url = url::Url::parse(&self.base_url)
            .map_err(|_| ModelError::config("Invalid Google base URL."))?;
        url.path_segments_mut()
            .map_err(|_| ModelError::config("Google base URL cannot be a base path."))?
            .pop_if_empty()
            .extend(path.split('/'));
        let route = format!(
            "{}:{}",
            url.path(),
            if streaming {
                "streamGenerateContent"
            } else {
                "generateContent"
            }
        );
        url.set_path(&route);
        url.set_query(streaming.then_some("alt=sse"));
        let options =
            super::google_messages::metadata(request.provider_options.as_ref(), self.vertex);
        send_authenticated(
            self.provider(),
            &self.auth,
            request.abort.as_ref(),
            |credential| {
                let mut builder = self
                    .client
                    .as_ref()
                    .unwrap_or(&CLIENT)
                    .clone()
                    .post(url.clone())
                    .header(
                        "accept",
                        if streaming {
                            "text/event-stream"
                        } else {
                            "application/json"
                        },
                    )
                    .json(body);
                for (name, value) in self.headers.iter().chain(request.headers.iter()) {
                    builder = builder.header(name, value);
                }
                if self.vertex {
                    builder = builder.bearer_auth(&credential.token);
                    if let Some(options) = options {
                        for (key, header) in [
                            ("sharedRequestType", "X-Vertex-AI-LLM-Shared-Request-Type"),
                            ("requestType", "X-Vertex-AI-LLM-Request-Type"),
                        ] {
                            if let Some(value) = options.get(key).and_then(|v| v.as_str()) {
                                builder = builder.header(header, value);
                            }
                        }
                    }
                } else {
                    builder = builder.header("x-goog-api-key", &credential.token);
                }
                builder
            },
        )
        .await
    }
}
impl LanguageModel for GoogleModel {
    fn provider(&self) -> &str {
        if self.vertex {
            "google.vertex.chat"
        } else {
            "google.generative-ai"
        }
    }
    fn model_id(&self) -> &str {
        &self.model_id
    }
    fn verified_terminal_usage(&self, part: &ModelStreamPart) -> Option<ModelUsage> {
        crate::model::verified_terminal_usage(part)
    }
    fn generate(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<crate::GenerateResult>> {
        if super::google_messages::metadata(request.provider_options.as_ref(), self.vertex)
            .and_then(|o| o.get("stream"))
            == Some(&serde_json::json!(false))
        {
            self.generate_nonstream(request)
        } else {
            Box::pin(async move { crate::model::collect_stream(self.stream(request).await?).await })
        }
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, ModelResult<ModelStream>> {
        Box::pin(async move {
            if request.is_aborted() {
                return Err(ModelError::Aborted);
            }
            let prepared = super::google_options::prepare(&self.model_id, self.vertex, &request)?;
            let response = self.send_body(&prepared.body, &request).await?;
            Ok(super::google_stream::stream(
                self.clone(),
                prepared,
                request,
                response,
            ))
        })
    }
}
