//! `twiml.ts`: TwiML response rendering.
//!
//! eve delegates the actual TwiML string building to the un-vendored `@chat-adapter/twilio`
//! package (`voice.js`: `emptyTwilioResponse`, `escapeXml`, `gatherSpeechTwilioResponse`,
//! `sayTwilioResponse`, `twilioResponse`). That package's source is not available in this shallow
//! checkout. The shape below is reconstructed from:
//! - `twilioChannel.test.ts`'s literal assertions (ground truth): the wrapped response is
//!   exactly `<Response>{twiml}</Response>` with **no** XML declaration (confirmed by
//!   `expect(await response.text()).toBe("<Response></Response>")`), and the nested `<Say>`
//!   attribute order inside `<Gather>` is `voice` then `language`
//!   (`toContain('<Say voice="Polly.Joanna-Neural" language="en-US">')`), and the apostrophe
//!   entity used is the standard XML predefined entity `&apos;`
//!   (`toContain("Thanks. I&apos;ll follow up by text.")`) rather than a numeric `&#39;`.
//! - Twilio's publicly documented `<Gather input="speech">` / `<Say>` TwiML verbs for the
//!   remaining attribute names and shapes not pinned by a test assertion.
//!
//! Byte-for-byte parity with the real `@chat-adapter/twilio` package beyond what the tests above
//! pin cannot be verified without its source.

use adam_channel::http::ChannelResponse;
use http::StatusCode;

/// Escapes the five predefined XML entities: `&`, `<`, `>`, `"`, `'`.
pub fn escape_xml(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

/// Wraps a TwiML fragment string in a `<Response>` document and returns it as a `text/xml`
/// `200 OK`.
pub fn twiml_response(twiml: &str) -> ChannelResponse {
    let body = format!("<Response>{twiml}</Response>");
    let mut response = ChannelResponse::new(StatusCode::OK).with_body(body.into_bytes());
    response = response.with_header("content-type", "text/xml");
    response
}

/// Acknowledges an inbound webhook with no reply.
pub fn empty_twilio_response() -> ChannelResponse {
    twiml_response("")
}

/// Renders a bare `<Say>` TwiML response.
pub fn say_twilio_response(text: &str) -> ChannelResponse {
    twiml_response(&format!("<Say>{}</Say>", escape_xml(text)))
}

/// One or more `<Gather hints>` phrases.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TwilioHints {
    One(String),
    Many(Vec<String>),
}

impl TwilioHints {
    fn joined(&self) -> String {
        match self {
            TwilioHints::One(value) => value.clone(),
            TwilioHints::Many(values) => values.join(","),
        }
    }
}

impl From<&str> for TwilioHints {
    fn from(value: &str) -> Self {
        TwilioHints::One(value.to_string())
    }
}

impl From<String> for TwilioHints {
    fn from(value: String) -> Self {
        TwilioHints::One(value)
    }
}

impl From<Vec<String>> for TwilioHints {
    fn from(values: Vec<String>) -> Self {
        TwilioHints::Many(values)
    }
}

/// Options for rendering a Twilio `<Gather input="speech">` TwiML response.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TwilioGatherTwimlOptions {
    /// Absolute `<Gather action>` URL Twilio should post the transcription callback to.
    pub action_url: String,
    pub hints: Option<TwilioHints>,
    pub language: Option<String>,
    pub profanity_filter: Option<bool>,
    /// Prompt spoken before Twilio starts speech recognition.
    pub prompt: String,
    pub speech_model: Option<String>,
    pub speech_timeout: Option<String>,
    pub timeout_seconds: Option<u32>,
    pub voice: Option<String>,
}

fn push_attr(out: &mut String, name: &str, value: Option<&str>) {
    if let Some(value) = value {
        out.push(' ');
        out.push_str(name);
        out.push_str("=\"");
        out.push_str(&escape_xml(value));
        out.push('"');
    }
}

/// Renders a `<Gather input="speech">` TwiML response with a nested `<Say>` prompt.
pub fn gather_speech_twilio_response(options: &TwilioGatherTwimlOptions) -> ChannelResponse {
    let mut gather = String::from("<Gather input=\"speech\"");
    push_attr(&mut gather, "action", Some(options.action_url.as_str()));
    push_attr(&mut gather, "language", options.language.as_deref());
    if let Some(profanity_filter) = options.profanity_filter {
        push_attr(
            &mut gather,
            "profanityFilter",
            Some(if profanity_filter { "true" } else { "false" }),
        );
    }
    push_attr(&mut gather, "speechModel", options.speech_model.as_deref());
    push_attr(
        &mut gather,
        "speechTimeout",
        options.speech_timeout.as_deref(),
    );
    if let Some(timeout_seconds) = options.timeout_seconds {
        push_attr(&mut gather, "timeout", Some(&timeout_seconds.to_string()));
    }
    if let Some(hints) = &options.hints {
        let joined = hints.joined();
        push_attr(&mut gather, "hints", Some(joined.as_str()));
    }
    gather.push('>');

    gather.push_str("<Say");
    push_attr(&mut gather, "voice", options.voice.as_deref());
    push_attr(&mut gather, "language", options.language.as_deref());
    gather.push('>');
    gather.push_str(&escape_xml(&options.prompt));
    gather.push_str("</Say></Gather>");

    twiml_response(&gather)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_the_five_predefined_entities() {
        assert_eq!(
            escape_xml(r#"a & b < c > d "e" f'g"#),
            "a &amp; b &lt; c &gt; d &quot;e&quot; f&apos;g"
        );
    }

    #[test]
    fn empty_response_has_no_xml_declaration() {
        let response = empty_twilio_response();
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.header("content-type"), Some("text/xml"));
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert_eq!(body, "<Response></Response>");
    }

    #[test]
    fn say_response_escapes_text() {
        let response = say_twilio_response("Thanks. I'll follow up by text.");
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert_eq!(
            body,
            "<Response><Say>Thanks. I&apos;ll follow up by text.</Say></Response>"
        );
    }

    #[test]
    fn gather_speech_response_default_shape() {
        let response = gather_speech_twilio_response(&TwilioGatherTwimlOptions {
            action_url: "https://public.example.com/eve/v1/twilio/voice/transcription".to_string(),
            prompt: "Please say your message after the tone.".to_string(),
            speech_timeout: Some("auto".to_string()),
            ..Default::default()
        });
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("<Gather input=\"speech\""));
        assert!(
            body.contains(
                "action=\"https://public.example.com/eve/v1/twilio/voice/transcription\""
            )
        );
        assert!(body.contains("speechTimeout=\"auto\""));
        assert!(body.contains("<Say>Please say your message after the tone.</Say>"));
    }

    #[test]
    fn gather_speech_response_with_voice_options() {
        let response = gather_speech_twilio_response(&TwilioGatherTwimlOptions {
            action_url: "https://public.example.com/eve/v1/twilio/voice/transcription".to_string(),
            language: Some("en-US".to_string()),
            prompt: "How can I help?".to_string(),
            speech_model: Some("phone_call".to_string()),
            speech_timeout: Some("2".to_string()),
            voice: Some("Polly.Joanna-Neural".to_string()),
            ..Default::default()
        });
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("language=\"en-US\""));
        assert!(body.contains("speechModel=\"phone_call\""));
        assert!(body.contains("speechTimeout=\"2\""));
        assert!(body.contains("<Say voice=\"Polly.Joanna-Neural\" language=\"en-US\">"));
        assert!(body.contains("How can I help?"));
    }

    #[test]
    fn gather_speech_response_renders_profanity_filter_and_timeout_and_hints() {
        let response = gather_speech_twilio_response(&TwilioGatherTwimlOptions {
            action_url: "https://example.com/action".to_string(),
            hints: Some(TwilioHints::Many(vec!["yes".to_string(), "no".to_string()])),
            profanity_filter: Some(true),
            prompt: "Say yes or no.".to_string(),
            timeout_seconds: Some(5),
            ..Default::default()
        });
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        assert!(body.contains("profanityFilter=\"true\""));
        assert!(body.contains("timeout=\"5\""));
        assert!(body.contains("hints=\"yes,no\""));
    }

    #[test]
    fn snapshot_default_gather_response() {
        let response = gather_speech_twilio_response(&TwilioGatherTwimlOptions {
            action_url: "https://example.com/eve/v1/twilio/voice/transcription".to_string(),
            prompt: "Please say your message after the tone.".to_string(),
            speech_timeout: Some("auto".to_string()),
            ..Default::default()
        });
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        insta::assert_snapshot!(body);
    }

    #[test]
    fn snapshot_gather_response_with_full_voice_options() {
        let response = gather_speech_twilio_response(&TwilioGatherTwimlOptions {
            action_url: "https://example.com/eve/v1/twilio/voice/transcription".to_string(),
            hints: Some(TwilioHints::Many(vec!["yes".to_string(), "no".to_string()])),
            language: Some("en-US".to_string()),
            profanity_filter: Some(false),
            prompt: "How can I help?".to_string(),
            speech_model: Some("phone_call".to_string()),
            speech_timeout: Some("2".to_string()),
            timeout_seconds: Some(5),
            voice: Some("Polly.Joanna-Neural".to_string()),
        });
        let body = String::from_utf8(response.body_bytes().to_vec()).unwrap();
        insta::assert_snapshot!(body);
    }

    #[test]
    fn snapshot_empty_and_say_responses() {
        let empty = String::from_utf8(empty_twilio_response().body_bytes().to_vec()).unwrap();
        insta::assert_snapshot!("empty_twilio_response", empty);
        let say = String::from_utf8(
            say_twilio_response("Thanks. I'll follow up by text.")
                .body_bytes()
                .to_vec(),
        )
        .unwrap();
        insta::assert_snapshot!("say_twilio_response", say);
    }
}
