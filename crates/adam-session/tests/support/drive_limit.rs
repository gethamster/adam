/// Only notices a hang: a busy build machine can need far more than a step's usual seconds.
pub const DRIVE_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);
