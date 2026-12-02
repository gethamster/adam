---
title: "Team Playbooks"
description: "Part 6 of the Build an Agent tutorial. Load the caller's team playbook with a dynamic skill keyed on the principal."
---

The glossary from [Step 5](./remember-definitions.md) is per-session. But your teams have standing
analysis conventions for the analytics assistant (Growth groups revenue by date, Finance
reconciles customer totals), and those shouldn't bleed across tenants. Load the right team's
playbook for whoever is asking.

A skill is an on-demand procedure. The model pulls it in with `load_skill` only when a turn needs
it. Make it dynamic and the skill gets decided at runtime instead of baked in. A
`dynamic!(skills |ctx| async move { .. })` resolver reads the session and returns a skill (or nothing). Here you key
that decision on the caller's identity in the session's auth.

## A playbook per principal

The session's current caller (`Option<SessionAuthContext>`) holds the most recent caller, or
`None` if there isn't one. Its `attributes` are the claims your auth layer stamped on, including
the team. Read the team, look up that team's playbook, and emit a skill for it:

```rust title="agent/skills/team_playbook.rs"
use adam::{DynamicResolveContext, DynamicSkillResult, SkillDefinition};

struct Playbook {
    title: &'static str,
    markdown: &'static str,
}

fn playbook_for(team: &str) -> Option<Playbook> {
    match team {
        "growth" => Some(Playbook {
            title: "Growth analysis playbook",
            markdown: "When analyzing sample orders, group revenue by order date, report dollars, \
                and compare customers by plan.",
        }),
        "finance" => Some(Playbook {
            title: "Finance analysis playbook",
            markdown: "Reconcile total order revenue against the daily and customer totals. \
                Report dollars and label this as gross order revenue; the dataset has no refunds.",
        }),
        _ => None,
    }
}

adam::dynamic!(skills |ctx: DynamicResolveContext| async move {
        let team = ctx.session.auth.current.as_ref()
            .and_then(|auth| auth.attributes.get("team"))
            .and_then(|value| match value {
                adam_protocol::AuthAttributeValue::One(team) => Some(team.clone()),
                adam_protocol::AuthAttributeValue::Many(teams) => teams.first().cloned(),
            });
        let Some(playbook) = team.as_deref().and_then(playbook_for) else {
            return Ok::<_, anyhow::Error>(DynamicSkillResult::None);
        };
        Ok(DynamicSkillResult::Single(SkillDefinition {
            description: format!(
                "Use when answering analysis questions for the {} team. \
                 Contains that team's standing conventions.",
                team.unwrap()
            ),
            license: None,
            markdown: format!("# {}\n\n{}", playbook.title, playbook.markdown),
            metadata: None,
            files: None,
        }))
    });
```

(Same `dynamic!(skills |ctx| async move { .. })` shape already compile-checked in
[Dynamic capabilities](../guides/dynamic-capabilities.md#dynamic-skills) — see
`docs/snippets/src/guides/dynamic_capabilities.rs`, module `dynamic_team_playbook`, for the
verified version of this exact pattern.)

`session.started` fires once per session. The resolver reads the team once, and the resulting
skill stays available for every turn that follows. Returning `DynamicSkillResult::None` produces
no skill, so a caller with no team gets no playbook.

## See it route

The team comes from authenticated claims, which the auth layer stamps on in
[Step 8](./ship-it.md). Until then the session's current auth has no `team` attribute, so the
resolver returns `None` and no playbook loads. To verify routing now, stamp a team in local dev.
Add a dev-only entry to `agent/channels/eve.rs` ahead of `local_dev()`, and remove it before Step 8
wires real auth:

```rust title="agent/channels/eve.rs"
use std::collections::BTreeMap;
use adam::channels::auth::{AuthFn, local_dev, placeholder_auth};
use adam_protocol::SessionAuthContext;
use adam::channels::eve::channel::eve_channel;
use adam::channels::eve::types::EveChannelInput;

// Dev-only: stamp a team so Step 6's playbook resolver has something to read.
// Remove before Step 8.
fn dev_team() -> AuthFn {
    AuthFn::new(|_request| async move {
        if std::env::var("ADAM_ENV").as_deref() == Ok("production") {
            return Ok(None);
        }
        Ok(Some(SessionAuthContext {
            attributes: BTreeMap::from([(
                "team".to_string(),
                adam_protocol::AuthAttributeValue::One("growth".to_string()),
            )]),
            authenticator: "dev-team".to_string(),
            issuer: None,
            principal_id: "dev".to_string(),
            principal_type: "user".to_string(),
            subject: None,
        }))
    })
}

adam::export!(
    eve_channel(EveChannelInput::new(vec![dev_team(), local_dev(), placeholder_auth()]))
        .into_export()
);
```

Restart the server and ask "Summarize May 2026 revenue using our team's playbook." The model calls
`load_skill`, queries the sample data, and applies Growth's daily and plan groupings. Switch the
stamped team to `"finance"`, restart, and start a new session before asking again. The resolver
runs at `session.started`, so changing the team does not replace the playbook in an existing
session. The same question in the new session uses Finance's reconciliation rules.

Because the team comes from authenticated claims, not from the message, one tenant can't borrow
another's playbook through the message content.

The same `dynamic!` macro drives dynamic tools and instructions too. For the full mechanism, see
[Dynamic capabilities](../guides/dynamic-capabilities.md).

→ Next: [Guard the spend](./guard-the-spend.md)

Learn more: [Skills](../skills.md) · [Dynamic capabilities](../guides/dynamic-capabilities.md)
