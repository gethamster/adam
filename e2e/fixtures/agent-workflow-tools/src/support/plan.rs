//! `agent/lib/plan.ts`: deploy plan text and its durable digest.

use sha2::{Digest, Sha256};

/// `describePlan` (`agent/lib/plan.ts`).
pub fn describe_plan(service: &str) -> String {
    format!("deploy {service}")
}

/// `hashPlan` (`agent/lib/plan.ts`): eve marks this `"use step"`; adam has no separate step
/// primitive inside a workflow tool body (see the gap note in `agent/tools/authorize_service.rs`),
/// so it runs as an ordinary function call within the tool's durable body.
pub fn hash_plan(plan: &str) -> String {
    let digest = Sha256::digest(plan.as_bytes());
    hex::encode(digest)[..12].to_string()
}
