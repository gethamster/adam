//! Host-selected installation admission policy; credentials remain a separate configuration.

use crate::{BoxError, env::ChannelEnv, github_channel::GitHubChannelConfig};

pub(crate) const MAX_INSTALLATION_ID: i64 = 9_007_199_254_740_991;

/// GitHub JSON numbers share JavaScript's positive safe-integer contract. Integral decimal
/// encodings such as `55.0` are numbers too; strings never acquire installation authority.
pub(crate) fn installation_id(value: &serde_json::Value) -> Option<i64> {
    let number = value.as_f64()?;
    (number >= 1.0 && number <= MAX_INSTALLATION_ID as f64 && number.fract() == 0.0)
        .then_some(number as i64)
}

impl GitHubChannelConfig {
    /// Opts into `GITHUB_INSTALLATION_ID` from a host-selected environment snapshot.
    ///
    /// An explicit typed `installation_id` wins. An absent or blank environment value keeps
    /// multi-installation admission. Other values must be positive decimal safe integers.
    /// This method reads no credentials and does not change their selection; a token provider
    /// can therefore retain its existing behavior while the host independently sets scope.
    /// Callers that do not opt in retain their current admission policy.
    pub fn with_installation_scope_from_environment(
        self,
        environment: &dyn ChannelEnv,
    ) -> Result<Self, BoxError> {
        let installation_id = match self.installation_id {
            Some(id) => Some(id),
            None => match environment.var("GITHUB_INSTALLATION_ID") {
                Some(value) if !value.trim().is_empty() => {
                    let value = value.trim();
                    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                        return Err(invalid_scope());
                    }
                    Some(value.parse::<i64>().map_err(|_| invalid_scope())?)
                }
                _ => None,
            },
        };
        if installation_id.is_some_and(|id| !(1..=MAX_INSTALLATION_ID).contains(&id)) {
            return Err(invalid_scope());
        }
        Ok(Self {
            installation_id,
            ..self
        })
    }
}

fn invalid_scope() -> BoxError {
    "githubChannel: installation scope must be a positive decimal safe integer".into()
}
