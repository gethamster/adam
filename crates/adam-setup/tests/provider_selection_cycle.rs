//! Cycling through every provider choice and confirming persisted settings
//! never drift from the real credential (eve
//! `setup/flows/provider-selection-cycle.integration.test.ts`), exercised
//! across [`adam_setup::flows::provider`] and [`adam_setup::provider_settings`]
//! together rather than mocked in isolation.

use adam_setup::PlainPrompter;
use adam_setup::credentials::GatewayKeyValidation;
use adam_setup::flows::provider::{
    ProviderFlowResult, ProviderPickerChoice, ScriptedPicker, run_provider_flow,
};
use adam_setup::provider_settings::{
    ProviderSelection, provider_settings_match, read_provider_selection, write_provider_selection,
};
use adam_setup::step::Signal;

#[tokio::test]
async fn cycles_through_every_provider_choice_and_the_persisted_selection_tracks_it() {
    let dir = tempfile::tempdir().expect("tempdir");

    // ChatGPT: the provider flow only *selects*, it never persists on its
    // own (the sign-in flow does that once it actually connects) — confirm
    // the flow's outcome, then persist as the login flow would.
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
    let picker = ScriptedPicker::once(Some(ProviderPickerChoice::ChatGpt));
    let result = run_provider_flow(
        dir.path(),
        &prompter,
        picker.as_ref(),
        ProviderSelection::ChatGpt,
        false,
        &Signal::none(),
    )
    .await
    .expect("provider flow");
    assert_eq!(result, ProviderFlowResult::ChatGpt);
    write_provider_selection(dir.path(), ProviderSelection::ChatGpt, None)
        .await
        .expect("persist chatgpt");
    assert_eq!(
        read_provider_selection(dir.path()).await,
        Some(ProviderSelection::ChatGpt)
    );

    // Claude: same shape, different rung.
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
    let picker = ScriptedPicker::once(Some(ProviderPickerChoice::Claude));
    let result = run_provider_flow(
        dir.path(),
        &prompter,
        picker.as_ref(),
        ProviderSelection::ChatGpt,
        true,
        &Signal::none(),
    )
    .await
    .expect("provider flow");
    assert_eq!(result, ProviderFlowResult::Claude);
    write_provider_selection(dir.path(), ProviderSelection::Claude, None)
        .await
        .expect("persist claude");
    assert_eq!(
        read_provider_selection(dir.path()).await,
        Some(ProviderSelection::Claude)
    );

    // Gateway key: the flow itself writes the dotenv file, so the on-disk
    // key and the persisted selection must agree once the flow returns.
    let (prompter, _out) = PlainPrompter::scripted(Vec::<String>::new());
    let picker = ScriptedPicker::once(Some(ProviderPickerChoice::GatewayKey {
        key: "sk-cycle".to_string(),
        validation: GatewayKeyValidation::Valid,
    }));
    let result = run_provider_flow(
        dir.path(),
        &prompter,
        picker.as_ref(),
        ProviderSelection::Claude,
        true,
        &Signal::none(),
    )
    .await
    .expect("provider flow");
    assert_eq!(result, ProviderFlowResult::GatewayKey);
    assert_eq!(
        tokio::fs::read_to_string(dir.path().join(".env.local"))
            .await
            .expect("read env"),
        "AI_GATEWAY_API_KEY=sk-cycle\n"
    );
    write_provider_selection(
        dir.path(),
        ProviderSelection::GatewayKey,
        Some(adam_setup::provider_settings::KeySource::Environment),
    )
    .await
    .expect("persist gateway key");

    let matched = adam_setup::provider_settings::ProviderSettings {
        selected: ProviderSelection::GatewayKey,
        key_source: Some(adam_setup::provider_settings::KeySource::Environment),
    };
    assert!(provider_settings_match(dir.path(), &matched).await);
    let stale = adam_setup::provider_settings::ProviderSettings {
        selected: ProviderSelection::GatewayKey,
        key_source: Some(adam_setup::provider_settings::KeySource::Secret),
    };
    assert!(!provider_settings_match(dir.path(), &stale).await);

    // Available providers now include the gateway-key rung, since a key
    // landed on disk during the cycle.
    let env = adam_setup::env::system_env();
    let available =
        adam_setup::provider_settings::resolve_available_providers(dir.path(), env.as_ref()).await;
    assert!(available.contains(&ProviderSelection::GatewayKey));
    assert!(available.contains(&ProviderSelection::ChatGpt));
    assert!(available.contains(&ProviderSelection::Claude));
}
