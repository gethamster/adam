//! `harness/session-usage-limits.ts`.

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SessionUsageAmounts {
    pub cost_usd: Option<f64>,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionRuntimeUsageLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SessionUsageLimitViolation {
    Input { limit: u64, used_tokens: u64 },
    Output { limit: u64, used_tokens: u64 },
    TokenCost { limit_usd: f64, used_cost_usd: f64 },
}

impl SessionUsageLimitViolation {
    pub fn kind(&self) -> &'static str {
        match self {
            SessionUsageLimitViolation::Input { .. } => "input",
            SessionUsageLimitViolation::Output { .. } => "output",
            SessionUsageLimitViolation::TokenCost { .. } => "token-cost",
        }
    }
    /// The configured window that was exhausted.
    pub fn window(&self) -> f64 {
        match self {
            SessionUsageLimitViolation::Input { limit, .. }
            | SessionUsageLimitViolation::Output { limit, .. } => *limit as f64,
            SessionUsageLimitViolation::TokenCost { limit_usd, .. } => *limit_usd,
        }
    }
}

/// Per-axis lifetime ceilings, preferring a previously granted ceiling.
pub fn resolve_runtime_usage_limits(
    configured: &SessionRuntimeUsageLimits,
    stored: Option<&SessionRuntimeUsageLimits>,
) -> SessionRuntimeUsageLimits {
    SessionRuntimeUsageLimits {
        cost_usd: stored.and_then(|s| s.cost_usd).or(configured.cost_usd),
        input_tokens: stored
            .and_then(|s| s.input_tokens)
            .or(configured.input_tokens),
        output_tokens: stored
            .and_then(|s| s.output_tokens)
            .or(configured.output_tokens),
    }
}

/// Grants one full configured window from the current lifetime usage.
pub fn grant_runtime_usage_limits(
    configured: &SessionRuntimeUsageLimits,
    usage: &SessionUsageAmounts,
) -> SessionRuntimeUsageLimits {
    SessionRuntimeUsageLimits {
        cost_usd: configured
            .cost_usd
            .map(|limit| usage.cost_usd.unwrap_or(0.0) + limit),
        input_tokens: configured
            .input_tokens
            .map(|limit| usage.input_tokens + limit),
        output_tokens: configured
            .output_tokens
            .map(|limit| usage.output_tokens + limit),
    }
}

/// The unspent quota for each capped axis (`None` marks an uncapped axis).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RemainingUsageQuota {
    pub cost_usd: Option<f64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

pub fn remaining_runtime_usage_quota(
    runtime: &SessionRuntimeUsageLimits,
    usage: &SessionUsageAmounts,
) -> RemainingUsageQuota {
    RemainingUsageQuota {
        cost_usd: runtime
            .cost_usd
            .map(|limit| (limit - usage.cost_usd.unwrap_or(0.0)).max(0.0)),
        input_tokens: runtime
            .input_tokens
            .map(|limit| limit.saturating_sub(usage.input_tokens)),
        output_tokens: runtime
            .output_tokens
            .map(|limit| limit.saturating_sub(usage.output_tokens)),
    }
}

/// The first exhausted axis: input tokens, output tokens, then token cost.
pub fn find_runtime_usage_limit_violation(
    configured: &SessionRuntimeUsageLimits,
    runtime: &SessionRuntimeUsageLimits,
    usage: &SessionUsageAmounts,
) -> Option<SessionUsageLimitViolation> {
    if let (Some(runtime_limit), Some(limit)) = (runtime.input_tokens, configured.input_tokens)
        && usage.input_tokens >= runtime_limit
    {
        return Some(SessionUsageLimitViolation::Input {
            limit,
            used_tokens: usage.input_tokens,
        });
    }
    if let (Some(runtime_limit), Some(limit)) = (runtime.output_tokens, configured.output_tokens)
        && usage.output_tokens >= runtime_limit
    {
        return Some(SessionUsageLimitViolation::Output {
            limit,
            used_tokens: usage.output_tokens,
        });
    }
    if let (Some(runtime_limit), Some(limit_usd)) = (runtime.cost_usd, configured.cost_usd)
        && usage.cost_usd.unwrap_or(0.0) >= runtime_limit
    {
        return Some(SessionUsageLimitViolation::TokenCost {
            limit_usd,
            used_cost_usd: usage.cost_usd.unwrap_or(0.0),
        });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIGURED: SessionRuntimeUsageLimits = SessionRuntimeUsageLimits {
        cost_usd: Some(1.5),
        input_tokens: Some(100),
        output_tokens: Some(50),
    };

    fn usage(cost_usd: Option<f64>, input_tokens: u64, output_tokens: u64) -> SessionUsageAmounts {
        SessionUsageAmounts {
            cost_usd,
            input_tokens,
            output_tokens,
        }
    }

    #[test]
    fn resolves_configured_and_granted_ceilings() {
        let cases = [
            (
                SessionRuntimeUsageLimits::default(),
                None,
                SessionRuntimeUsageLimits::default(),
            ),
            (CONFIGURED, None, CONFIGURED),
            (
                CONFIGURED,
                Some(SessionRuntimeUsageLimits {
                    cost_usd: Some(3.0),
                    input_tokens: Some(250),
                    output_tokens: None,
                }),
                SessionRuntimeUsageLimits {
                    cost_usd: Some(3.0),
                    input_tokens: Some(250),
                    output_tokens: Some(50),
                },
            ),
        ];
        for (configured, stored, expected) in cases {
            assert_eq!(
                resolve_runtime_usage_limits(&configured, stored.as_ref()),
                expected
            );
        }
    }

    #[test]
    fn grants_one_full_window_from_current_usage() {
        let cases = [
            (CONFIGURED, usage(Some(0.0), 0, 0), CONFIGURED),
            (
                CONFIGURED,
                usage(Some(1.75), 350, 120),
                SessionRuntimeUsageLimits {
                    cost_usd: Some(3.25),
                    input_tokens: Some(450),
                    output_tokens: Some(170),
                },
            ),
            (
                SessionRuntimeUsageLimits {
                    cost_usd: None,
                    input_tokens: Some(100),
                    output_tokens: None,
                },
                usage(None, 40, 999),
                SessionRuntimeUsageLimits {
                    cost_usd: None,
                    input_tokens: Some(140),
                    output_tokens: None,
                },
            ),
        ];
        for (configured, amounts, expected) in cases {
            assert_eq!(grant_runtime_usage_limits(&configured, &amounts), expected);
        }
    }

    #[test]
    fn computes_remaining_quota_without_negative_values() {
        let cases = [
            (
                SessionRuntimeUsageLimits::default(),
                usage(Some(2.0), 1_000, 1_000),
                RemainingUsageQuota::default(),
            ),
            (
                CONFIGURED,
                usage(Some(0.5), 40, 10),
                RemainingUsageQuota {
                    cost_usd: Some(1.0),
                    input_tokens: Some(60),
                    output_tokens: Some(40),
                },
            ),
            (
                CONFIGURED,
                usage(Some(2.0), 150, 80),
                RemainingUsageQuota {
                    cost_usd: Some(0.0),
                    input_tokens: Some(0),
                    output_tokens: Some(0),
                },
            ),
        ];
        for (runtime, amounts, expected) in cases {
            assert_eq!(remaining_runtime_usage_quota(&runtime, &amounts), expected);
        }
    }

    #[test]
    fn finds_the_first_exhausted_axis() {
        let cost_only = SessionRuntimeUsageLimits {
            cost_usd: Some(1.5),
            input_tokens: None,
            output_tokens: None,
        };
        let input_zero = SessionRuntimeUsageLimits {
            cost_usd: None,
            input_tokens: Some(0),
            output_tokens: None,
        };
        let cases = [
            (CONFIGURED, CONFIGURED, usage(Some(1.49), 99, 49), None),
            (
                CONFIGURED,
                CONFIGURED,
                usage(Some(1.5), 100, 50),
                Some(SessionUsageLimitViolation::Input {
                    limit: 100,
                    used_tokens: 100,
                }),
            ),
            (
                CONFIGURED,
                CONFIGURED,
                usage(Some(1.5), 0, 50),
                Some(SessionUsageLimitViolation::Output {
                    limit: 50,
                    used_tokens: 50,
                }),
            ),
            (
                cost_only,
                cost_only,
                usage(Some(1.5), 0, 0),
                Some(SessionUsageLimitViolation::TokenCost {
                    limit_usd: 1.5,
                    used_cost_usd: 1.5,
                }),
            ),
            (
                input_zero,
                input_zero,
                usage(None, 0, 0),
                Some(SessionUsageLimitViolation::Input {
                    limit: 0,
                    used_tokens: 0,
                }),
            ),
            (
                CONFIGURED,
                SessionRuntimeUsageLimits {
                    cost_usd: Some(3.0),
                    input_tokens: Some(200),
                    output_tokens: Some(100),
                },
                usage(Some(2.0), 200, 0),
                Some(SessionUsageLimitViolation::Input {
                    limit: 100,
                    used_tokens: 200,
                }),
            ),
        ];
        for (configured, runtime, amounts, expected) in cases {
            assert_eq!(
                find_runtime_usage_limit_violation(&configured, &runtime, &amounts),
                expected
            );
        }
    }
}
