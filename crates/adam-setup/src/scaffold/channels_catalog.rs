//! Build-time catalog of channels used by programmatic setup and `adam add
//! channel/slack` (eve `setup/scaffold/channels-catalog.ts`).
//!
//! Channel *identity* (slug, name, whether it is scaffoldable) is owned by
//! `adam_catalog`, the cross-surface source of truth. This module overlays
//! the scaffolder-only concerns — the internal [`ChannelKind`], the picker
//! order, and the registry item — and validates that the overlay and the
//! catalog cannot drift apart.

use std::sync::LazyLock;

use adam_catalog::{IntegrationKind, catalog};

use crate::state::ChannelKind;

/// Scaffolder overlay for one catalog channel adam can scaffold.
struct ChannelScaffold {
    /// Catalog slug this overlay scaffolds. Must be a `scaffoldable` channel.
    slug: &'static str,
    /// Internal scaffolder kind; the catalog's `eve` web-chat channel is
    /// surfaced as [`ChannelKind::Adam`].
    kind: ChannelKind,
    /// Canonical item in the official registry. Wire names stay eve's, so the
    /// web-chat channel is `channel/web` even though its kind is `Adam`.
    registry_item: &'static str,
    /// Picker label.
    label: &'static str,
    /// Optional picker hint.
    hint: Option<&'static str>,
}

/// Scaffolder overlays in picker display order. Picker order is a CLI
/// concern, so it lives here rather than in the catalog. Membership is
/// validated against the catalog by [`build_scaffoldable_channels`], so the
/// catalog stays the source of truth for *which* channels are scaffoldable.
const CHANNEL_SCAFFOLDS: &[ChannelScaffold] = &[
    ChannelScaffold {
        slug: "eve",
        kind: ChannelKind::Adam,
        registry_item: "channel/web",
        label: "Web Chat",
        // eve: "Next.js app"; adam's Web Chat client is a Rust/WASM crate.
        hint: Some("Rust/WASM app"),
    },
    ChannelScaffold {
        slug: "slack",
        kind: ChannelKind::Slack,
        registry_item: "channel/slack",
        label: "Slack",
        hint: Some("Slack app mentions and DMs"),
    },
    ChannelScaffold {
        slug: "gitlab",
        kind: ChannelKind::Gitlab,
        registry_item: "channel/gitlab",
        label: "GitLab",
        hint: Some("Merge request and issue discussions"),
    },
];

/// A catalog channel adam can scaffold, paired with its picker presentation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScaffoldableChannel {
    /// Catalog slug.
    pub slug: &'static str,
    /// Internal scaffolder kind passed to `ensure_channel`.
    pub kind: ChannelKind,
    /// Canonical item in the official adam registry, e.g. `channel/slack`.
    pub registry_item: String,
    /// Picker label.
    pub label: &'static str,
    /// Optional picker hint.
    pub hint: Option<&'static str>,
}

fn build_scaffoldable_channels() -> Vec<ScaffoldableChannel> {
    let mut scaffoldable_slugs: Vec<&str> = catalog()
        .by_kind(IntegrationKind::Channel)
        .filter(|entry| entry.surfaces.scaffoldable)
        .map(|entry| entry.slug.as_str())
        .collect();

    let mut channels = Vec::with_capacity(CHANNEL_SCAFFOLDS.len());
    for scaffold in CHANNEL_SCAFFOLDS {
        let Some(position) = scaffoldable_slugs
            .iter()
            .position(|slug| *slug == scaffold.slug)
        else {
            panic!(
                "Channel overlay \"{}\" is not a scaffoldable channel in adam_catalog.",
                scaffold.slug
            );
        };
        scaffoldable_slugs.remove(position);
        channels.push(ScaffoldableChannel {
            slug: scaffold.slug,
            kind: scaffold.kind,
            registry_item: scaffold.registry_item.to_string(),
            label: scaffold.label,
            hint: scaffold.hint,
        });
    }

    if !scaffoldable_slugs.is_empty() {
        scaffoldable_slugs.sort_unstable();
        panic!(
            "Scaffoldable catalog channels missing a scaffolder overlay: {}.",
            scaffoldable_slugs.join(", ")
        );
    }

    channels
}

/// Channels adam can scaffold, in picker order. Derived from `adam_catalog`
/// (`surfaces.scaffoldable`) overlaid with `CHANNEL_SCAFFOLDS`. Panics on
/// first access if the two disagree.
pub static SCAFFOLDABLE_CHANNELS: LazyLock<Vec<ScaffoldableChannel>> =
    LazyLock::new(build_scaffoldable_channels);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covers_exactly_the_catalogs_scaffoldable_channels() {
        let mut catalog_scaffoldable: Vec<&str> = catalog()
            .by_kind(IntegrationKind::Channel)
            .filter(|entry| entry.surfaces.scaffoldable)
            .map(|entry| entry.slug.as_str())
            .collect();
        catalog_scaffoldable.sort_unstable();
        let mut overlay_slugs: Vec<&str> = SCAFFOLDABLE_CHANNELS
            .iter()
            .map(|channel| channel.slug)
            .collect();
        overlay_slugs.sort_unstable();
        assert_eq!(overlay_slugs, catalog_scaffoldable);
    }

    #[test]
    fn excludes_channels_the_catalog_marks_gallery_only() {
        let gallery_only: Vec<_> = catalog()
            .by_kind(IntegrationKind::Channel)
            .filter(|entry| !entry.surfaces.scaffoldable)
            .collect();
        assert!(!gallery_only.is_empty());
        let overlay_slugs: std::collections::HashSet<&str> = SCAFFOLDABLE_CHANNELS
            .iter()
            .map(|channel| channel.slug)
            .collect();
        for entry in gallery_only {
            assert!(!overlay_slugs.contains(entry.slug.as_str()));
        }
    }

    #[test]
    fn surfaces_the_catalogs_eve_web_chat_channel_as_scaffolder_kind_adam() {
        let eve = SCAFFOLDABLE_CHANNELS
            .iter()
            .find(|channel| channel.slug == "eve")
            .expect("eve channel");
        assert_eq!(eve.kind, ChannelKind::Adam);
    }

    #[test]
    fn maps_slack_identity_straight_through() {
        let slack = SCAFFOLDABLE_CHANNELS
            .iter()
            .find(|channel| channel.slug == "slack")
            .expect("slack channel");
        assert_eq!(slack.kind, ChannelKind::Slack);
    }

    #[test]
    fn associates_scaffoldable_channels_with_canonical_registry_items() {
        let pairs: Vec<(ChannelKind, &str)> = SCAFFOLDABLE_CHANNELS
            .iter()
            .map(|channel| (channel.kind, channel.registry_item.as_str()))
            .collect();
        assert_eq!(
            pairs,
            vec![
                (ChannelKind::Adam, "channel/web"),
                (ChannelKind::Slack, "channel/slack"),
                (ChannelKind::Gitlab, "channel/gitlab"),
            ]
        );
    }

    #[test]
    fn leads_the_picker_with_web_chat_and_its_hint() {
        let rows: Vec<(&str, Option<&str>)> = SCAFFOLDABLE_CHANNELS
            .iter()
            .map(|channel| (channel.label, channel.hint))
            .collect();
        assert_eq!(
            rows,
            vec![
                ("Web Chat", Some("Rust/WASM app")),
                ("Slack", Some("Slack app mentions and DMs")),
                ("GitLab", Some("Merge request and issue discussions")),
            ]
        );
        // The overlay label agrees with the catalog's own name for the channel.
        let eve = catalog()
            .by_kind(IntegrationKind::Channel)
            .find(|entry| entry.slug == "eve")
            .expect("catalog eve channel");
        assert_eq!(eve.name, SCAFFOLDABLE_CHANNELS[0].label);
    }
}
