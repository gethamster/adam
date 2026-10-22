//! Portable catalog/CLI behavior from immutable vercel/chat#1006.
#[test]
fn gitlab_is_discoverable_and_the_offline_registry_enters_its_native_setup() {
    let entry = adam_catalog::get_integration_entry("gitlab").expect("GitLab catalog entry");
    assert_eq!(entry.kind, adam_catalog::IntegrationKind::Channel);
    assert!(entry.surfaces.registry && entry.surfaces.scaffoldable && entry.surfaces.gallery);
    let setup = adam_setup::integrations::setup_integration("gitlab").expect("native setup");
    assert_eq!(setup.label, "GitLab");
    let registry: serde_json::Value =
        serde_json::from_str(include_str!("../../adam-registry/registry/registry.json")).unwrap();
    let item = registry["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == "channel/gitlab")
        .expect("offline registry item");
    assert_eq!(
        item["meta"]["adam"]["setup"][0]["args"],
        serde_json::json!(["integration", "setup", "gitlab"])
    );
    let modules = adam_setup::integrations::scaffolded_channels::scaffolded_channels().unwrap();
    let module = modules
        .iter()
        .find(|module| module.kind == "gitlab")
        .expect("GitLab in scaffold compile inventory");
    assert_eq!(module.channel_feature, Some("channel-gitlab"));
    assert!(module.source.contains(".into_export()"));
    assert!(!module.source.contains("std::env::set_var"));
}

#[test]
fn gitlab_picker_uses_the_native_setup_and_preserves_existing_channel_wire_ids() {
    use adam_setup::{scaffold::channels_catalog::SCAFFOLDABLE_CHANNELS, state::ChannelKind};
    let gitlab = SCAFFOLDABLE_CHANNELS
        .iter()
        .find(|channel| channel.slug == "gitlab")
        .expect("GitLab picker entry");
    assert_eq!(gitlab.kind, ChannelKind::Gitlab);
    assert_eq!(gitlab.label, "GitLab");
    assert_eq!(gitlab.registry_item, "channel/gitlab");
    assert_eq!(ChannelKind::from_slug("gitlab"), Some(gitlab.kind));
    assert_eq!(gitlab.kind.slug(), "gitlab");
    assert_eq!(gitlab.kind.label(), "GitLab");
    assert_eq!(serde_json::to_value(gitlab.kind).unwrap(), "gitlab");
    assert_eq!(
        serde_json::from_str::<ChannelKind>("\"gitlab\"").unwrap(),
        gitlab.kind
    );
    assert_eq!(serde_json::to_value(ChannelKind::Adam).unwrap(), "adam");
    assert_eq!(serde_json::to_value(ChannelKind::Github).unwrap(), "github");
}
