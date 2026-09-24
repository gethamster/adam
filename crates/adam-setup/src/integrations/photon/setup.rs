//! Photon integration registration (eve `setup/integrations/photon/setup.ts`).
//!
//! eve keeps this file to exactly one thing: registering the integration whose
//! prepare/apply live in `setup-flow.ts`. adam's port keeps that split, so the
//! flow itself is [`super::setup_flow`].

use crate::integrations::types::{SetupIntegration, define_setup_integration};

/// eve `PHOTON_SETUP`.
pub fn photon_setup() -> SetupIntegration {
    define_setup_integration::<super::setup_flow::PhotonSetupPlan, _, _, _, _>(
        "photon",
        "Photon",
        Some("Messages through Photon"),
        None,
        |context| async move {
            super::setup_flow::prepare_photon_setup(
                &context,
                &super::management::PhotonApi::default(),
            )
            .await
        },
        |plan, context| async move {
            super::setup_flow::apply_photon_setup(
                plan,
                &context,
                &super::management::PhotonApi::default(),
            )
            .await
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_integration_registers_under_eves_kind_and_label() {
        let integration = photon_setup();
        assert_eq!(integration.kind, "photon");
        assert_eq!(integration.label, "Photon");
        assert_eq!(integration.hint, Some("Messages through Photon"));
    }
}
