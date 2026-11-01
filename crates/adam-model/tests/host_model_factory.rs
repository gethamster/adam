//! Host-owned native models cannot borrow ambient keys or change their endpoint.
// The test re-executes itself in a child process selected by an environment flag.
#![allow(clippy::disallowed_methods, clippy::result_large_err)]
use adam_definitions::agent::{ModelApi, ModelInstance};
use adam_model::{ModelError, SharedModel, providers::GoogleModel, resolve::*};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const ENDPOINT: &str = "https://aiplatform.googleapis.com/v1/projects/example-project/locations/global/publishers/google";

#[test]
fn host_model_factory_is_exclusive_and_still_uses_the_model_wrapper() {
    if std::env::var("HOST_NATIVE_MODEL_CHILD").as_deref() != Ok("1") {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "host_model_factory_is_exclusive_and_still_uses_the_model_wrapper",
            ])
            .env("HOST_NATIVE_MODEL_CHILD", "1")
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }
    let wrapped = Arc::new(AtomicUsize::new(0));
    let count = wrapped.clone();
    install_model_wrapper(Some(Arc::new(move |model| {
        count.fetch_add(1, Ordering::SeqCst);
        model
    })));
    install_host_model_factory(Some(Arc::new(|instance| {
        if instance.provider != "google.vertex.chat"
            || instance.model_id != "gemini-4-argon"
            || instance.base_url.as_deref() != Some(ENDPOINT)
            || instance.api != Some(ModelApi::Gemini)
            || instance.api_key_env.is_some()
            || instance.provider_options.is_some()
        {
            return Err(ModelError::config("Native model selection denied"));
        }
        Ok(Arc::new(
            GoogleModel::new("gemini-4-argon", "fixture-owner-token")
                .with_vertex_base_url(ENDPOINT),
        ) as SharedModel)
    })));
    let resolver = DefaultModelResolver::new(EnvCredentials {
        extra: [("GOOGLE_API_KEY".into(), "unrelated-google-key".into())].into(),
        openai_api_key: Some("unrelated-openai-key".into()),
        gateway_api_key: Some("unrelated-gateway-key".into()),
        ..Default::default()
    });
    let instance = ModelInstance {
        provider: "google.vertex.chat".into(),
        model_id: "gemini-4-argon".into(),
        base_url: Some(ENDPOINT.into()),
        api: Some(ModelApi::Gemini),
        api_key_env: None,
        provider_options: None,
    };
    assert_eq!(
        resolver.resolve_instance(&instance).unwrap().provider(),
        "google.vertex.chat"
    );
    for change in ["provider", "model", "endpoint", "key", "api"] {
        let mut invalid = instance.clone();
        match change {
            "provider" => invalid.provider = "openai".into(),
            "model" => invalid.model_id = "another-model".into(),
            "endpoint" => invalid.base_url = Some("https://other.invalid".into()),
            "key" => invalid.api_key_env = Some("GOOGLE_API_KEY".into()),
            _ => invalid.api = Some(ModelApi::ChatCompletions),
        }
        assert!(resolver.resolve_instance(&invalid).is_err());
    }
    for id in [
        "openai/gpt-6.1-sol",
        "google/gemini-4-argon",
        "eve-bootstrap-model",
    ] {
        assert!(resolver.resolve_gateway_id(id).is_err());
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let reference = reference_for_id("google.vertex.chat/gemini-4-argon");
        assert!(resolver.resolve(&reference, Some(&instance)).await.is_ok());
        assert!(resolver.resolve_id("openai/gpt-6.1-sol").await.is_err());
    });
    assert_eq!(wrapped.load(Ordering::SeqCst), 1);
}
