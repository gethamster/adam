//! Port of eve's `setup/flows/model-login-options.ts`.
//!
//! The five connections `/login <command>` can name, and the lookups `prompt_command_handler`
//! and `setup_commands` need: which connection a command token selects, the hint listing every
//! valid token, and the label a connection renders as once selected.

/// One connection `/login` can select (eve's `ModelConnection`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoginConnection {
    /// `/login vercel`.
    Vercel,
    /// `/login vercel-api-key`.
    AiGatewayKey,
    /// `/login chatgpt`.
    ChatGpt,
    /// `/login openai-api-key`.
    OpenAi,
    /// `/login anthropic-api-key`.
    Anthropic,
}

struct LoginConnectionOption {
    command: &'static str,
    value: LoginConnection,
    label: &'static str,
}

/// eve's `LOGIN_CONNECTION_OPTIONS`, in the table's declared order (not `commandOrder`).
const LOGIN_CONNECTION_OPTIONS: &[LoginConnectionOption] = &[
    LoginConnectionOption {
        command: "vercel",
        value: LoginConnection::Vercel,
        label: "Vercel Account",
    },
    LoginConnectionOption {
        command: "vercel-api-key",
        value: LoginConnection::AiGatewayKey,
        label: "Vercel AI Gateway API Key",
    },
    LoginConnectionOption {
        command: "chatgpt",
        value: LoginConnection::ChatGpt,
        label: "ChatGPT Subscription",
    },
    LoginConnectionOption {
        command: "openai-api-key",
        value: LoginConnection::OpenAi,
        label: "OpenAI API Key",
    },
    LoginConnectionOption {
        command: "anthropic-api-key",
        value: LoginConnection::Anthropic,
        label: "Anthropic API Key",
    },
];

/// eve's `loginConnectionForCommand`.
#[must_use]
pub fn login_connection_for_command(command: &str) -> Option<LoginConnection> {
    LOGIN_CONNECTION_OPTIONS
        .iter()
        .find(|option| option.command == command)
        .map(|option| option.value)
}

/// eve's `LOGIN_CONNECTION_COMMAND_HINT`: every valid `/login` token, `commandOrder`-sorted
/// (vercel, chatgpt, vercel-api-key, openai-api-key, anthropic-api-key) and joined with `|`.
pub const LOGIN_CONNECTION_COMMAND_HINT: &str =
    "vercel|chatgpt|vercel-api-key|openai-api-key|anthropic-api-key";

/// eve's `LOGIN_CONNECTION_OPTIONS.find(option => option.value === connection)?.label`.
#[must_use]
pub fn login_connection_label(connection: LoginConnection) -> &'static str {
    LOGIN_CONNECTION_OPTIONS
        .iter()
        .find(|option| option.value == connection)
        .map(|option| option.label)
        .expect("every LoginConnection variant has a matching option")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_every_command_token() {
        assert_eq!(
            login_connection_for_command("vercel"),
            Some(LoginConnection::Vercel)
        );
        assert_eq!(
            login_connection_for_command("vercel-api-key"),
            Some(LoginConnection::AiGatewayKey)
        );
        assert_eq!(
            login_connection_for_command("chatgpt"),
            Some(LoginConnection::ChatGpt)
        );
        assert_eq!(
            login_connection_for_command("openai-api-key"),
            Some(LoginConnection::OpenAi)
        );
        assert_eq!(
            login_connection_for_command("anthropic-api-key"),
            Some(LoginConnection::Anthropic)
        );
        assert_eq!(login_connection_for_command("other"), None);
    }

    #[test]
    fn labels_every_connection() {
        assert_eq!(
            login_connection_label(LoginConnection::OpenAi),
            "OpenAI API Key"
        );
        assert_eq!(
            login_connection_label(LoginConnection::Anthropic),
            "Anthropic API Key"
        );
    }
}
