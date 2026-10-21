//! Chat #1005's config-over-environment defaults, with host-owned explicit environment input.

use std::collections::BTreeMap;

use base64::{Engine, engine::general_purpose::STANDARD};

use crate::{TwitchAdapterConfig, TwitchConfigOverrides};

fn environment() -> BTreeMap<String, String> {
    [
        ("TWITCH_CLIENT_ID", "client-env"),
        ("TWITCH_CLIENT_SECRET", "secret-env"),
        ("TWITCH_WEBHOOK_SECRET", "webhook-secret-env"),
        ("TWITCH_BOT_USER_ID", "7"),
        ("TWITCH_BOT_USERNAME", "helper"),
        ("TWITCH_USER_ACCESS_TOKEN", "access-env"),
        ("TWITCH_REFRESH_TOKEN", "refresh-env"),
        ("TWITCH_API_BASE_URL", "https://api.example.test/helix"),
        ("TWITCH_AUTH_BASE_URL", "https://auth.example.test/oauth2"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .chain([(
        "TWITCH_ENCRYPTION_KEY".to_string(),
        STANDARD.encode([7; 32]),
    )])
    .collect()
}

#[test]
fn resolves_all_provider_defaults_without_reading_the_process_environment() {
    let config =
        TwitchAdapterConfig::from_environment(TwitchConfigOverrides::default(), &environment())
            .unwrap();
    assert_eq!(config.client_id, "client-env");
    assert_eq!(config.client_secret, "secret-env");
    assert_eq!(config.webhook_secret, "webhook-secret-env");
    assert_eq!(config.bot_user_id, "7");
    assert_eq!(config.user_name, "helper");
    assert_eq!(config.user_access_token.as_deref(), Some("access-env"));
    assert_eq!(config.refresh_token.as_deref(), Some("refresh-env"));
    assert_eq!(
        config.api_url.as_deref(),
        Some("https://api.example.test/helix")
    );
    assert_eq!(
        config.auth_url.as_deref(),
        Some("https://auth.example.test/oauth2")
    );
    assert_eq!(config.encryption_key, Some([7; 32]));
}

#[test]
fn encryption_keys_accept_padded_and_unpadded_standard_or_url_safe_base64() {
    use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
    for engine in [STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD] {
        let config = TwitchAdapterConfig::from_environment(
            TwitchConfigOverrides {
                encryption_key: Some(engine.encode([255; 32])),
                ..Default::default()
            },
            &environment(),
        )
        .unwrap();
        assert_eq!(config.encryption_key, Some([255; 32]));
    }
}

#[test]
fn invalid_endpoint_overrides_fail_before_any_adapter_or_token_request_exists() {
    for endpoint in [
        "http://remote.example.test/helix",
        "https://user:password@example.test/helix",
        "https://example.test/helix?token=private",
        "not-a-url",
    ] {
        let error = TwitchAdapterConfig::from_environment(
            TwitchConfigOverrides {
                api_url: Some(endpoint.to_string()),
                ..Default::default()
            },
            &environment(),
        )
        .err()
        .expect("endpoint must pass native credential-transport policy");
        assert_eq!(error.to_string(), "Twitch adapter configuration is invalid");
        assert!(!error.to_string().contains("password") && !error.to_string().contains("private"));
    }
}

#[test]
fn explicit_values_override_environment_and_explicit_empty_required_values_still_fail() {
    let config = TwitchAdapterConfig::from_environment(
        TwitchConfigOverrides {
            client_id: Some("client-explicit".into()),
            bot_user_id: Some(String::new()),
            user_name: Some("other".into()),
            refresh_token: Some(String::new()),
            encryption_key: Some(STANDARD.encode([9; 32])),
            ..Default::default()
        },
        &environment(),
    )
    .unwrap();
    assert_eq!(config.client_id, "client-explicit");
    assert_eq!(config.bot_user_id, "");
    assert_eq!(config.user_name, "other");
    assert_eq!(config.refresh_token.as_deref(), Some(""));
    assert_eq!(config.encryption_key, Some([9; 32]));
    let error = TwitchAdapterConfig::from_environment(
        TwitchConfigOverrides {
            client_secret: Some(String::new()),
            ..Default::default()
        },
        &environment(),
    )
    .err()
    .expect("explicit empty secret must not fall back to ambient credentials");
    assert_eq!(error.to_string(), "Twitch adapter configuration is invalid");
}

#[test]
fn missing_credentials_bot_identity_or_invalid_encryption_keys_fail_with_redacted_errors() {
    for missing in [
        "TWITCH_CLIENT_ID",
        "TWITCH_CLIENT_SECRET",
        "TWITCH_WEBHOOK_SECRET",
    ] {
        let env = environment()
            .into_iter()
            .filter(|(key, _)| key != missing)
            .collect();
        assert!(
            TwitchAdapterConfig::from_environment(TwitchConfigOverrides::default(), &env).is_err()
        );
    }
    let env = environment()
        .into_iter()
        .filter(|(key, _)| key != "TWITCH_BOT_USER_ID" && key != "TWITCH_BOT_USERNAME")
        .collect();
    assert!(TwitchAdapterConfig::from_environment(TwitchConfigOverrides::default(), &env).is_err());
    for key in [
        String::new(),
        "not-base64-secret".into(),
        STANDARD.encode([7; 31]),
        STANDARD.encode([7; 33]),
    ] {
        let error = TwitchAdapterConfig::from_environment(
            TwitchConfigOverrides {
                encryption_key: Some(key.clone()),
                ..Default::default()
            },
            &environment(),
        )
        .err()
        .expect("key must be exactly32 decoded bytes");
        assert_eq!(error.to_string(), "Twitch adapter configuration is invalid");
        if !key.is_empty() {
            assert!(!error.to_string().contains(&key));
        }
    }
}
