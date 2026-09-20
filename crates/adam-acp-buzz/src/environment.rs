//! Buzz's author gate and the child process environment sanitizer
//! (`eve-buzz-acp-adapter/src/environment.ts`).

use std::collections::HashMap;

/// Explicit opt-in that lets every author gate Buzz accepts share one adam authentication and
/// connection set, instead of the default owner-only containment. Renamed from eve's
/// `EVE_BUZZ_ALLOW_SHARED_PRINCIPAL`: this is an adapter-defined config key, not part of the
/// `/eve/v1` wire protocol, so it follows this crate's own naming.
pub const SHARED_PRINCIPAL_OPT_IN: &str = "ADAM_BUZZ_ALLOW_SHARED_PRINCIPAL";

/// Environment keys that exist only to configure the local Buzz connector process and must never
/// reach the spawned adam target: connector secrets, the author-gate mode itself (adam should not
/// see or branch on it), and the shared-principal opt-in (consumed here, not forwarded).
const CONNECTOR_ONLY_KEYS: &[&str] = &[
    "BUZZ_PRIVATE_KEY",
    "BUZZ_AUTH_TAG",
    "BUZZ_API_TOKEN",
    "BUZZ_ACP_PRIVATE_KEY",
    "BUZZ_ACP_API_TOKEN",
    "BUZZ_ACP_RESPOND_TO",
    "BUZZ_ACP_RESPOND_TO_ALLOWLIST",
    SHARED_PRINCIPAL_OPT_IN,
    "NOSTR_PRIVATE_KEY",
];

/// Rejects a Buzz author gate this adapter cannot safely proxy for: ACP does not carry a
/// signature-verified sender identity into adam, so any trigger that reaches the adapter runs
/// with the same adam authentication regardless of which Buzz sender caused it. `owner-only` and
/// the inert `nobody` mode are safe by construction (the containment is Buzz's ownership domain,
/// not a per-sender delegation). Anything else — `allowlist`, `anyone`, a malformed value, or a
/// missing value — is rejected unless [`SHARED_PRINCIPAL_OPT_IN`] was explicitly set, in which
/// case the caller has deliberately chosen a shared-service model.
pub fn assert_safe_buzz_author_gate(environment: &HashMap<String, String>) -> Result<(), String> {
    let mode = environment.get("BUZZ_ACP_RESPOND_TO").map(String::as_str);
    if matches!(mode, Some("owner-only") | Some("nobody")) {
        return Ok(());
    }
    if environment.get(SHARED_PRINCIPAL_OPT_IN).map(String::as_str) == Some("1") {
        return Ok(());
    }

    let configured_mode = match mode {
        Some(mode) => format!("\"{mode}\""),
        None => "not available".to_string(),
    };
    Err(format!(
        "Buzz author gate is {configured_mode}. The adam adapter requires \"owner-only\" because ACP does not carry verified sender identity into adam. Set the Buzz agent's Respond to setting to Owner only, or reinstall with --allow-shared-principal to intentionally let every accepted sender use the same adam authentication and connections."
    ))
}

/// Strips [`CONNECTOR_ONLY_KEYS`] out of `environment`, returning a fresh map: the environment the
/// spawned/target-facing adam agent may see, matching eve's `eveChildEnvironment`.
pub fn adam_child_environment(environment: &HashMap<String, String>) -> HashMap<String, String> {
    let mut child = environment.clone();
    for key in CONNECTOR_ONLY_KEYS {
        child.remove(*key);
    }
    child
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn accepts_owner_only_and_nobody_modes() {
        assert!(
            assert_safe_buzz_author_gate(&env(&[("BUZZ_ACP_RESPOND_TO", "owner-only")])).is_ok()
        );
        assert!(assert_safe_buzz_author_gate(&env(&[("BUZZ_ACP_RESPOND_TO", "nobody")])).is_ok());
    }

    #[test]
    fn rejects_shared_and_unknown_modes_by_default() {
        let allowlist = assert_safe_buzz_author_gate(&env(&[("BUZZ_ACP_RESPOND_TO", "allowlist")]))
            .unwrap_err();
        assert!(allowlist.contains("--allow-shared-principal"));
        let anyone =
            assert_safe_buzz_author_gate(&env(&[("BUZZ_ACP_RESPOND_TO", "anyone")])).unwrap_err();
        assert!(anyone.contains("gate is \"anyone\""));
        let missing = assert_safe_buzz_author_gate(&env(&[])).unwrap_err();
        assert!(missing.contains("not available"));
    }

    #[test]
    fn accepts_a_shared_or_unknown_mode_only_after_explicit_opt_in() {
        assert!(
            assert_safe_buzz_author_gate(&env(&[
                ("BUZZ_ACP_RESPOND_TO", "anyone"),
                (SHARED_PRINCIPAL_OPT_IN, "1"),
            ]))
            .is_ok()
        );
        assert!(assert_safe_buzz_author_gate(&env(&[(SHARED_PRINCIPAL_OPT_IN, "1")])).is_ok());
    }

    #[test]
    fn removes_connector_only_security_state_without_mutating_the_parent_environment() {
        let parent = env(&[
            ("BUZZ_PRIVATE_KEY", "private"),
            ("BUZZ_AUTH_TAG", "auth"),
            ("BUZZ_API_TOKEN", "token"),
            ("BUZZ_ACP_RESPOND_TO", "owner-only"),
            ("BUZZ_ACP_RESPOND_TO_ALLOWLIST", "sender"),
            (SHARED_PRINCIPAL_OPT_IN, "1"),
            ("BUZZ_RELAY_URL", "wss://relay.example.com"),
            ("PATH", "/bin"),
        ]);

        let child = adam_child_environment(&parent);
        assert_eq!(
            child,
            env(&[
                ("BUZZ_RELAY_URL", "wss://relay.example.com"),
                ("PATH", "/bin"),
            ])
        );
        assert_eq!(parent.get("BUZZ_PRIVATE_KEY").unwrap(), "private");
    }
}
