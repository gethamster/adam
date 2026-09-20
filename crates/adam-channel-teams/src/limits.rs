//! Teams Adaptive Card size limits used by the HITL renderers (`public/channels/teams/limits.ts`).

/// Maximum Teams Adaptive Card text block length used by adam renderers.
pub const TEAMS_ADAPTIVE_CARD_TEXT_MAX_LENGTH: usize = 4000;

/// Maximum Teams Adaptive Card button title length used by adam renderers.
pub const TEAMS_ADAPTIVE_CARD_ACTION_TITLE_MAX_LENGTH: usize = 80;

/// Maximum Teams Adaptive Card choice title length used by adam renderers.
pub const TEAMS_ADAPTIVE_CARD_CHOICE_TITLE_MAX_LENGTH: usize = 100;

/// Maximum number of direct Adaptive Card actions rendered for one request.
pub const TEAMS_ADAPTIVE_CARD_ACTION_LIMIT: usize = 6;
