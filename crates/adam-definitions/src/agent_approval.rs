//! Composition of an agent's request policy with each executable entry's own policy.

use std::sync::Arc;

use crate::approval::{Approval, ApprovalPolicy, ApprovalStatus};

fn rank(status: &ApprovalStatus) -> u8 {
    match status {
        ApprovalStatus::Denied { .. } => 3,
        ApprovalStatus::UserApproval | ApprovalStatus::UserApprovalWithMemory(_) => 2,
        ApprovalStatus::Approved { .. } => 1,
        ApprovalStatus::NotApplicable => 0,
    }
}

/// Evaluates policies in order, keeping the last equally strict decision and stopping on denial.
/// Opaque asks are retained intact so only the winning policy's request can remember consent.
pub fn strictest_approval(policies: Vec<ApprovalPolicy>) -> ApprovalPolicy {
    Arc::new(move |context| {
        let policies = policies.clone();
        Box::pin(async move {
            let mut strictest = ApprovalStatus::NotApplicable;
            for policy in policies {
                let status = policy(context.clone()).await?;
                if rank(&status) >= rank(&strictest) {
                    strictest = status;
                }
                if matches!(strictest, ApprovalStatus::Denied { .. }) {
                    break;
                }
            }
            Ok(strictest)
        })
    })
}

/// Applies an agent request policy without changing an entry's responder authorization.
pub fn with_agent_approval(
    agent: Option<&ApprovalPolicy>,
    own: Option<&Approval>,
) -> Option<Approval> {
    let Some(agent) = agent else {
        return own.cloned();
    };
    Some(match own {
        None => Approval::Policy(agent.clone()),
        Some(own) => Approval::Configured {
            request: strictest_approval(vec![agent.clone(), own.request_policy().clone()]),
            response: own.response_policy().cloned(),
        },
    })
}
