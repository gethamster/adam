//! The install/hand-off split rule (`extension/classify-registry-item.ts`).
//!
//! An item that declares no setup is installed by the tool. An item that declares setup is handed
//! to the terminal whole, before anything is installed — every question a setup flow asks, and
//! every browser authorization or secret it needs, belongs to the surface built to ask.
//!
//! The rule reads catalog metadata only. It never predicts whether a particular setup would in
//! fact ask something, because a wrong prediction installs half an item and reports success.

use crate::extension::subagents::agent::tools::search_registry::CatalogEntry;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogEntryClassification {
    Installable,
    NeedsTerminal { reason: String },
}

pub fn classify_catalog_entry(entry: &CatalogEntry) -> CatalogEntryClassification {
    if entry.declares_setup == Some(true) {
        return CatalogEntryClassification::NeedsTerminal {
            reason: format!(
                "{} declares a setup flow, which can ask for credentials or open a browser authorization. Neither can be answered from a chat turn.",
                entry.address
            ),
        };
    }
    CatalogEntryClassification::Installable
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(address: &str, declares_setup: Option<bool>) -> CatalogEntry {
        CatalogEntry {
            address: address.into(),
            title: "Browserbase".into(),
            declares_setup,
            ..Default::default()
        }
    }

    #[test]
    fn installs_an_item_that_declares_no_setup() {
        assert_eq!(
            classify_catalog_entry(&entry("extension/browserbase", None)),
            CatalogEntryClassification::Installable
        );
    }

    #[test]
    fn hands_a_setup_bearing_item_to_the_terminal() {
        let CatalogEntryClassification::NeedsTerminal { reason } =
            classify_catalog_entry(&entry("channel/slack", Some(true)))
        else {
            panic!("a setup-bearing item must be handed to the terminal");
        };
        assert!(reason.contains("setup flow"), "{reason}");
        assert!(reason.starts_with("channel/slack"), "{reason}");
    }
}
