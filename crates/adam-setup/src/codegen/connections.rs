//! Renders `agent/connections/<slug>.rs` (eve `setup/scaffold/update/connections.ts`'s
//! `renderMcpTemplate` / `renderOpenApiTemplate`).
//!
//! eve emits a module whose default export is `defineMcpClientConnection({...})` /
//! `defineOpenAPIConnection({...})`. adam's equivalent slot export is the
//! `adam::connection! { <expr> }` macro (`adam-macros`'s `expand_wrapped(_, "Connection", true)`):
//! the body is a bare `adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition { .. })`
//! / `::OpenApi(adam::OpenApiConnectionDefinition { .. })` value — the macro itself does the
//! `Arc::new` and the `Export` wrapping, so the template never does either.
//!
//! eve's `auth.kind === "connect"` (a Vercel Connect connector) has no adam analog (brief rule 3);
//! the template's [`ConnectionAuthCodegen::Broker`] arm instead names an `Arc<dyn
//! adam::Authorization>` expression the caller already has in scope (typically
//! `adam_oauth::OAuthBroker` wired by the host). `bearer-env` and `header` auth are ported as a
//! tiny inline `Authorization` shim reading the named environment variable(s), because adam has
//! no ready-made static-token `Authorization` impl to call into from generated code.

use adam_catalog::ConnectionProtocol;
use minijinja::Environment;

const MCP_TEMPLATE: &str = include_str!("../../templates/connections/mcp.rs.jinja");
const OPENAPI_TEMPLATE: &str = include_str!("../../templates/connections/openapi.rs.jinja");

/// One static or environment-sourced header value (eve's `header` auth headers,
/// generalized to any connection that needs a static header).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderValueCodegen {
    Static(String),
    /// Read once, at connection-definition build time, from this environment variable.
    Env(String),
}

/// How the generated connection authorizes its requests (eve `ConnectionAuthSpec`, ported to
/// adam's `Authorization` trait; see the module doc for what changed and why).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ConnectionAuthCodegen {
    #[default]
    None,
    /// eve `{ kind: "bearer-env", envVar }`.
    BearerEnv { env_var: String },
    /// eve `{ kind: "header", headers: [{ header, envVar }] }`.
    Header { headers: Vec<(String, String)> },
    /// eve `{ kind: "connect", connector }`. `expression` is a Rust expression, already in
    /// scope, evaluating to `std::sync::Arc<dyn adam::Authorization>` — e.g. a broker the host
    /// wires up for this connection's scope.
    Broker { expression: String },
}

/// Inputs to [`render_connection`] (eve's `EnsureConnectionOptions` minus the filesystem/protocol
/// resolution eve does around it; [`crate::codegen::write_rendered_file`] owns the filesystem
/// half here).
#[derive(Debug, Clone)]
pub struct ConnectionCodegen {
    /// File name / connection name (eve `slug`).
    pub slug: String,
    pub protocol: ConnectionProtocol,
    pub description: String,
    /// Required when `protocol` is [`ConnectionProtocol::Mcp`].
    pub mcp_url: Option<String>,
    /// Required when `protocol` is [`ConnectionProtocol::OpenApi`].
    pub openapi_spec: Option<String>,
    pub openapi_base_url: Option<String>,
    pub headers: Vec<(String, HeaderValueCodegen)>,
    pub auth: ConnectionAuthCodegen,
}

fn rust_string_literal(value: &str) -> String {
    format!("{value:?}")
}

fn render_headers(headers: &[(String, HeaderValueCodegen)]) -> Option<String> {
    if headers.is_empty() {
        return None;
    }
    let mut lines = String::new();
    for (name, value) in headers {
        let expression = match value {
            HeaderValueCodegen::Static(value) => format!(
                "adam::HeaderValue::Static({}.to_string())",
                rust_string_literal(value)
            ),
            HeaderValueCodegen::Env(variable) => format!(
                "adam::HeaderValue::Static(std::env::var({}).expect({}))",
                rust_string_literal(variable),
                rust_string_literal(&format!("{variable} must be set"))
            ),
        };
        lines.push_str(&format!(
            "        map.insert({}.to_string(), {});\n",
            rust_string_literal(name),
            expression
        ));
    }
    Some(lines)
}

/// The generated `Authorization` shim plus the expression that constructs it, when `auth` needs
/// one (eve's `authBlock`, ported per the module doc).
struct RenderedAuth {
    /// A standalone item (struct + `impl Authorization`) placed above the connection export.
    preamble: Option<String>,
    /// The `auth:` field's value expression, e.g. `Some(std::sync::Arc::new(EnvBearerAuth))`.
    field_expression: String,
}

fn render_auth(auth: &ConnectionAuthCodegen, slug: &str) -> RenderedAuth {
    match auth {
        ConnectionAuthCodegen::None => RenderedAuth {
            preamble: None,
            field_expression: "None".to_string(),
        },
        ConnectionAuthCodegen::Broker { expression } => RenderedAuth {
            preamble: None,
            field_expression: format!(
                "Some(adam::ConnectionAuthDefinition::Provider({expression}))"
            ),
        },
        ConnectionAuthCodegen::BearerEnv { env_var } => {
            let type_name = auth_type_name(slug);
            let preamble = format!(
                "struct {type_name}(String);\n\nimpl adam::Authorization for {type_name} {{\n    fn credential_owner(&self) -> adam::CredentialOwner {{\n        adam::CredentialOwner::App\n    }}\n\n    fn get_token(\n        &self,\n        _request: adam::TokenRequest,\n    ) -> adam::BoxFuture<'_, Result<adam::TokenResult, adam::ConnectionAuthError>> {{\n        Box::pin(async move {{\n            Ok(adam::TokenResult {{\n                token: self.0.clone(),\n                expires_at: None,\n                provider_subject: None,\n            }})\n        }})\n    }}\n}}\n\nfn {slug}_auth() -> {type_name} {{\n    {type_name}(std::env::var({env_var}).expect({env_var_message}))\n}}\n",
                type_name = type_name,
                slug = slug,
                env_var = rust_string_literal(env_var),
                env_var_message = rust_string_literal(&format!("{env_var} must be set")),
            );
            RenderedAuth {
                preamble: Some(preamble),
                field_expression: format!(
                    "Some(adam::ConnectionAuthDefinition::Provider(std::sync::Arc::new({slug}_auth())))"
                ),
            }
        }
        ConnectionAuthCodegen::Header { headers } => {
            let type_name = auth_type_name(slug);
            let fields = headers
                .iter()
                .map(|(name, _)| format!("    {}: String,", header_field_name(name)))
                .collect::<Vec<_>>()
                .join("\n");
            let reads = headers
                .iter()
                .map(|(name, env_var)| {
                    format!(
                        "        {field}: std::env::var({env}).expect({message}),",
                        field = header_field_name(name),
                        env = rust_string_literal(env_var),
                        message = rust_string_literal(&format!("{env_var} must be set")),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            let preamble = format!(
                "struct {type_name} {{\n{fields}\n}}\n\nimpl adam::Authorization for {type_name} {{\n    fn credential_owner(&self) -> adam::CredentialOwner {{\n        adam::CredentialOwner::App\n    }}\n\n    fn get_token(\n        &self,\n        _request: adam::TokenRequest,\n    ) -> adam::BoxFuture<'_, Result<adam::TokenResult, adam::ConnectionAuthError>> {{\n        Box::pin(async move {{\n            Ok(adam::TokenResult {{\n                token: String::new(),\n                expires_at: None,\n                provider_subject: None,\n            }})\n        }})\n    }}\n}}\n\nfn {slug}_auth() -> {type_name} {{\n    {type_name} {{\n{reads}\n    }}\n}}\n",
            );
            RenderedAuth {
                preamble: Some(preamble),
                field_expression: format!(
                    "Some(adam::ConnectionAuthDefinition::Provider(std::sync::Arc::new({slug}_auth())))"
                ),
            }
        }
    }
}

fn auth_type_name(slug: &str) -> String {
    let mut type_name = String::new();
    let mut capitalize_next = true;
    for ch in slug.chars() {
        if ch == '-' || ch == '_' {
            capitalize_next = true;
            continue;
        }
        if capitalize_next {
            type_name.extend(ch.to_uppercase());
            capitalize_next = false;
        } else {
            type_name.push(ch);
        }
    }
    format!("{type_name}Authorization")
}

fn header_field_name(header: &str) -> String {
    header
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Renders `agent/connections/<slug>.rs` from a catalog-resolved connection (eve
/// `renderTemplate`).
pub fn render_connection(codegen: &ConnectionCodegen) -> Result<String, minijinja::Error> {
    let auth = render_auth(&codegen.auth, &codegen.slug);
    let mut env = Environment::new();
    let mut rendered = match codegen.protocol {
        ConnectionProtocol::Mcp => {
            env.add_template("connection", MCP_TEMPLATE)?;
            let mcp_url = codegen
                .mcp_url
                .as_deref()
                .expect("mcp_url is required for the mcp protocol");
            let context = minijinja::context! {
                slug => codegen.slug,
                description => codegen.description,
                mcp_url => mcp_url,
                headers => render_headers(&codegen.headers),
                auth_preamble => auth.preamble,
                auth_expression => auth.field_expression,
            };
            env.get_template("connection")?.render(context)?
        }
        ConnectionProtocol::OpenApi => {
            env.add_template("connection", OPENAPI_TEMPLATE)?;
            let spec = codegen
                .openapi_spec
                .as_deref()
                .expect("openapi_spec is required for the openapi protocol");
            let context = minijinja::context! {
                slug => codegen.slug,
                description => codegen.description,
                spec => spec,
                base_url => codegen.openapi_base_url,
                headers => render_headers(&codegen.headers),
                auth_preamble => auth.preamble,
                auth_expression => auth.field_expression,
            };
            env.get_template("connection")?.render(context)?
        }
    };
    // minijinja strips the template source's own trailing newline (Jinja2's
    // `keep_trailing_newline=False` default); this is a real `.rs` file, so restore one.
    if !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    Ok(rendered)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base(slug: &str, protocol: ConnectionProtocol) -> ConnectionCodegen {
        ConnectionCodegen {
            slug: slug.to_string(),
            protocol,
            description: "Linear issue tracker".to_string(),
            mcp_url: Some("https://mcp.linear.app/mcp".to_string()),
            openapi_spec: Some("https://api.example.com/openapi.json".to_string()),
            openapi_base_url: Some("https://api.example.com".to_string()),
            headers: Vec::new(),
            auth: ConnectionAuthCodegen::None,
        }
    }

    #[test]
    fn renders_an_mcp_connection_without_auth() {
        let rendered =
            render_connection(&base("linear", ConnectionProtocol::Mcp)).expect("renders");
        assert!(rendered.contains("adam::connection! {"));
        assert!(
            rendered
                .contains("adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {")
        );
        assert!(rendered.contains("url: \"https://mcp.linear.app/mcp\".to_string(),"));
        assert!(rendered.contains("auth: None,"));
        assert!(rendered.ends_with('\n'));
    }

    #[test]
    fn renders_an_openapi_connection_with_a_base_url() {
        let rendered =
            render_connection(&base("shopify", ConnectionProtocol::OpenApi)).expect("renders");
        assert!(
            rendered.contains(
                "adam::ConnectionDefinition::OpenApi(adam::OpenApiConnectionDefinition {"
            )
        );
        assert!(rendered.contains("base_url: Some(\"https://api.example.com\".to_string()),"));
    }

    #[test]
    fn renders_bearer_env_auth_as_an_inline_authorization_shim() {
        let mut codegen = base("linear", ConnectionProtocol::Mcp);
        codegen.auth = ConnectionAuthCodegen::BearerEnv {
            env_var: "LINEAR_API_KEY".to_string(),
        };
        let rendered = render_connection(&codegen).expect("renders");
        assert!(rendered.contains("struct LinearAuthorization(String);"));
        assert!(rendered.contains("impl adam::Authorization for LinearAuthorization"));
        assert!(rendered.contains("std::env::var(\"LINEAR_API_KEY\")"));
        assert!(rendered.contains("auth: Some(adam::ConnectionAuthDefinition::Provider(std::sync::Arc::new(linear_auth()))),"));
    }

    #[test]
    fn renders_static_and_env_headers() {
        let mut codegen = base("notion", ConnectionProtocol::OpenApi);
        codegen.headers = vec![
            (
                "Notion-Version".to_string(),
                HeaderValueCodegen::Static("2022-06-28".to_string()),
            ),
            (
                "Authorization".to_string(),
                HeaderValueCodegen::Env("NOTION_TOKEN".to_string()),
            ),
        ];
        let rendered = render_connection(&codegen).expect("renders");
        assert!(rendered.contains("map.insert(\"Notion-Version\".to_string(), adam::HeaderValue::Static(\"2022-06-28\".to_string()));"));
        assert!(rendered.contains("std::env::var(\"NOTION_TOKEN\")"));
    }

    #[test]
    fn renders_broker_backed_auth_verbatim() {
        let mut codegen = base("photon", ConnectionProtocol::Mcp);
        codegen.auth = ConnectionAuthCodegen::Broker {
            expression: "photon_broker()".to_string(),
        };
        let rendered = render_connection(&codegen).expect("renders");
        assert!(
            rendered
                .contains("auth: Some(adam::ConnectionAuthDefinition::Provider(photon_broker())),")
        );
    }
}
