//! A key the host receives after the process started reaches the instances that name it.
#![allow(clippy::result_large_err)]
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::model_auth::host_source::install_host_key_lookup;
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_model::{ModelRequest, SharedModel};
use adam_protocol::ModelMessage;
use std::sync::Arc;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

const HOST_KEY: &str = "made-up-host-key";

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        install_host_key_lookup(None);
    }
}

fn instance(provider: &str, key: Option<&str>, api: Option<ModelApi>, url: &str) -> ModelInstance {
    ModelInstance {
        provider: provider.into(),
        model_id: "test".into(),
        base_url: Some(url.into()),
        api_key_env: key.map(Into::into),
        api,
        provider_options: None,
    }
}

/// The key a model sends, whichever header its provider reads it from.
async fn sent_key(server: &MockServer, model: SharedModel) -> String {
    server.reset().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .mount(server)
        .await;
    let _ = model
        .stream(ModelRequest::new(vec![ModelMessage::user_text("hello")]))
        .await;
    let requests = server.received_requests().await.unwrap();
    let headers = &requests
        .first()
        .expect("the model calls its server")
        .headers;
    ["authorization", "x-api-key", "api-key"]
        .into_iter()
        .find_map(|name| headers.get(name))
        .expect("the call carries a key")
        .to_str()
        .unwrap()
        .trim_start_matches("Bearer ")
        .to_owned()
}

/// One test, because the lookup belongs to the whole process.
#[tokio::test]
async fn a_key_the_host_received_later_serves_only_the_instances_that_name_it() {
    let _reset = Reset;
    let server = MockServer::start().await;
    let url = server.uri();
    let chat = Some(ModelApi::ChatCompletions);
    let named = [
        instance("openai", Some("OPENAI_API_KEY"), None, &url),
        instance("openai", Some("OPENAI_API_KEY"), chat, &url),
        instance("anthropic", Some("ANTHROPIC_API_KEY"), None, &url),
        instance("openrouter", Some("OPENROUTER_API_KEY"), chat, &url),
        instance("tuara", Some("TUARA_API_KEY"), chat, &url),
        instance("azure", Some("AZURE_API_KEY"), chat, &url),
    ];
    let keyless = DefaultModelResolver::new(EnvCredentials::default());
    let refusals = || {
        let refused = |named: &ModelInstance| match keyless.resolve_instance(named) {
            Ok(_) => panic!("{} resolved without a key", named.provider),
            Err(error) => error.to_string(),
        };
        named.iter().map(refused).collect::<Vec<_>>()
    };
    let before = refusals();
    assert!(before[0].contains("Set OPENAI_API_KEY in the server environment"));

    // A host without an answer changes nothing, and neither does an empty one.
    install_host_key_lookup(Some(Arc::new(|_| None)));
    assert_eq!(refusals(), before);
    install_host_key_lookup(Some(Arc::new(|_| Some("  ".into()))));
    assert_eq!(refusals(), before);

    install_host_key_lookup(Some(Arc::new(|_| Some(HOST_KEY.into()))));
    for named in &named {
        let model = keyless.resolve_instance(named).unwrap();
        assert_eq!(sent_key(&server, model).await, HOST_KEY, "{named:?}");
    }
    // The host is asked for the variable the instance names, and for no other.
    install_host_key_lookup(Some(Arc::new(|name| {
        (name == "OPENROUTER_API_KEY").then(|| HOST_KEY.into())
    })));
    assert!(keyless.resolve_instance(&named[0]).is_err());
    assert!(keyless.resolve_instance(&named[3]).is_ok());

    // An instance that names no variable, and a bare id, never use the host's key.
    install_host_key_lookup(Some(Arc::new(|_| Some(HOST_KEY.into()))));
    for provider in ["openai", "anthropic", "openrouter", "tuara", "azure"] {
        let unnamed = instance(provider, None, None, &url);
        assert!(keyless.resolve_instance(&unnamed).is_err(), "{provider}");
    }
    assert!(keyless.resolve_gateway_id("openai/test").is_err());

    // The key the process started with comes first.
    let keyed = DefaultModelResolver::new(EnvCredentials {
        openai_api_key: Some("made-up-start-key".into()),
        ..Default::default()
    });
    let model = keyed.resolve_instance(&named[0]).unwrap();
    assert_eq!(sent_key(&server, model).await, "made-up-start-key");
}
