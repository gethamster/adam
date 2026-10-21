//! `define_openapi_connection` (`public/definitions/connections/openapi.ts`).

use std::sync::Arc;

use adam_definitions::connection::{ConnectionAuthDefinition, ConnectionDefinition};
pub use adam_definitions::connection::{OpenApiConnectionDefinition, OpenApiSpecSource};

use crate::validate_authorization::{AuthorizationSpec, normalize_authorization_spec};

/// Defines an OpenAPI connection.
///
/// Each operation in the document becomes a connection tool the model can discover via
/// `connection_search` and call by its qualified name (e.g. `vercel__getProjects`).
pub fn define_openapi_connection(
    definition: OpenApiConnectionDefinition,
) -> Arc<ConnectionDefinition> {
    Arc::new(ConnectionDefinition::OpenApi(definition))
}

/// Validates and normalizes an authored auth spec for `define_openapi_connection`.
pub fn openapi_connection_auth(
    spec: &AuthorizationSpec,
) -> Result<ConnectionAuthDefinition, String> {
    normalize_authorization_spec(Some(spec), "defineOpenAPIConnection:", "auth")
        .map(ConnectionAuthDefinition::Provider)
}

#[cfg(test)]
mod tests {
    use adam_definitions::connection::{ConnectionProtocol, GetTokenFn, TokenResult};
    use serde_json::json;

    use super::*;

    fn definition(base_url: Option<&str>, spec: OpenApiSpecSource) -> OpenApiConnectionDefinition {
        OpenApiConnectionDefinition {
            spec,
            base_url: base_url.map(str::to_string),
            description: "Vercel".into(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            operations: None,
        }
    }

    #[test]
    fn stamps_the_openapi_protocol() {
        let connection = define_openapi_connection(definition(
            Some("https://api.vercel.com"),
            OpenApiSpecSource::Url("https://api.vercel.com/openapi.json".into()),
        ));
        assert_eq!(connection.protocol(), ConnectionProtocol::OpenApi);
    }

    #[test]
    fn keys_on_the_base_url_and_description_with_an_empty_url_for_spec_only() {
        let with_base = define_openapi_connection(definition(
            Some("https://api.vercel.com"),
            OpenApiSpecSource::Url("https://api.vercel.com/openapi.json".into()),
        ));
        assert_eq!(
            with_base.definition_key().0,
            r#"connection:["https://api.vercel.com","Vercel"]"#
        );

        let with_spec_url = define_openapi_connection(definition(
            None,
            OpenApiSpecSource::Url("https://api.vercel.com/openapi.json".into()),
        ));
        assert_eq!(
            with_spec_url.definition_key().0,
            r#"connection:["","Vercel"]"#
        );

        let inline = define_openapi_connection(definition(
            None,
            OpenApiSpecSource::Inline(json!({ "openapi": "3.0.0" })),
        ));
        assert_eq!(inline.definition_key().0, r#"connection:["","Vercel"]"#);
    }

    #[test]
    fn validates_an_authored_auth_spec() {
        let get_token: GetTokenFn = Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        });
        let Err(error) =
            openapi_connection_auth(&AuthorizationSpec::get_token(get_token).with_display_name(""))
        else {
            panic!("rejected");
        };
        assert!(error.starts_with("defineOpenAPIConnection: "), "{error}");
    }
}
