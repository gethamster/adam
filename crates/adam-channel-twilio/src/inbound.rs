//! `inbound.ts`: Twilio inbound webhook parsing and the `<twilio_context>` model block.
//!
//! eve delegates the actual field-shape parsing to the un-vendored `@chat-adapter/twilio`
//! package (`parseTwilioWebhookBody`, `parseTwilioVoiceCall`, `parseTwilioVoiceTranscription`).
//! The original port reconstructed the field mapping from Twilio's webhook parameters
//! (`From`, `To`, `Body`, `MessageSid`, `AccountSid`, `NumMedia`/`MediaUrl{n}`/
//! `MediaContentType{n}`, `CallSid`, `SpeechResult`, `Confidence`, `TranscriptionText`,
//! `TranscriptionSid`, `TranscriptionData`/`Final`) and from the exact call sites and test
//! fixtures in `twilioChannel.ts` / `twilioChannel.test.ts`. Current pinned-source review and
//! remaining adapter behavior are tracked in `docs/upstream-channels.md`.

use adam_channel::http::ChannelRequest;
use url::Url;

/// An ordered, possibly-duplicate-key parameter bag equivalent to a JS `URLSearchParams`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TwilioParams(Vec<(String, String)>);

impl TwilioParams {
    /// Parses `application/x-www-form-urlencoded` body text.
    pub fn from_form(body: &str) -> Self {
        Self(
            url::form_urlencoded::parse(body.as_bytes())
                .into_owned()
                .collect(),
        )
    }

    /// Takes a URL's own query string as params (used for signed `GET` webhooks, whose fields
    /// live in the query string rather than a body).
    pub fn from_query(url: &Url) -> Self {
        Self(url.query_pairs().into_owned().collect())
    }

    /// Builds params directly from an iterator of pairs (mainly for tests).
    pub fn from_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Self {
        Self(pairs.into_iter().collect())
    }

    /// The first value for `key`, if present.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Entries sorted by key using a stable sort (matches JS `Array.prototype.sort`'s stability;
    /// key comparison is plain lexicographic byte order, equivalent to UTF-16 code unit order for
    /// the ASCII parameter names Twilio sends).
    pub fn sorted_by_key(&self) -> Vec<(&str, &str)> {
        let mut entries: Vec<(&str, &str)> = self.iter().collect();
        entries.sort_by(|a, b| a.0.cmp(b.0));
        entries
    }

    /// Re-serializes as `application/x-www-form-urlencoded` text (test/debug helper; inbound
    /// verification returns the request's own raw body text rather than this reconstruction).
    pub fn to_form_string(&self) -> String {
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(self.0.iter())
            .finish()
    }
}

/// MMS media metadata parsed from Twilio's `MediaUrl*` / `MediaContentType*` webhook fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TwilioMediaPayload {
    pub content_type: String,
    pub url: String,
}

/// Channel-owned representation of one inbound Twilio text or media message.
#[derive(Clone, Debug, PartialEq)]
pub struct TwilioTextMessage {
    pub from: String,
    pub to: Option<String>,
    pub body: String,
    pub message_sid: Option<String>,
    pub account_sid: Option<String>,
    /// MMS media metadata parsed from Twilio's `MediaUrl*` webhook fields.
    pub media: Vec<TwilioMediaPayload>,
    pub raw: TwilioParams,
}

/// Channel-owned representation of one inbound Twilio voice call.
#[derive(Clone, Debug, PartialEq)]
pub struct TwilioVoiceCall {
    pub from: String,
    pub to: Option<String>,
    pub call_sid: Option<String>,
    pub account_sid: Option<String>,
    pub raw: TwilioParams,
}

/// Channel-owned representation of one inbound Twilio voice transcription.
#[derive(Clone, Debug, PartialEq)]
pub struct TwilioVoiceTranscription {
    pub from: String,
    pub to: Option<String>,
    pub call_sid: Option<String>,
    pub text: String,
    pub confidence: Option<f64>,
    pub transcription_sid: Option<String>,
    pub raw: TwilioParams,
}

const TWILIO_SMS_RESPONSE_INSTRUCTIONS: &str = "Reply for SMS in plain text. Keep the response \
concise and avoid Markdown formatting, tables, headings, code fences, and long lists. Ask at \
most one short follow-up question when more information is needed.";

/// Inbound identity fields for the model-visible `<twilio_context>` block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TwilioInboundContext {
    pub from: String,
    pub to: Option<String>,
    pub message_sid: Option<String>,
    pub call_sid: Option<String>,
    pub channel: TwilioInboundChannel,
}

/// Which Twilio surface produced the inbound turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TwilioInboundChannel {
    Text,
    Voice,
}

impl TwilioInboundChannel {
    fn as_str(self) -> &'static str {
        match self {
            TwilioInboundChannel::Text => "text",
            TwilioInboundChannel::Voice => "voice",
        }
    }
}

/// Parses Twilio's incoming-message webhook fields into an inbound text payload. Returns `None`
/// when `From` is missing (not a Twilio message webhook).
pub fn parse_twilio_text_message(params: &TwilioParams) -> Option<TwilioTextMessage> {
    let from = non_empty(params.get("From"))?;
    let num_media: usize = params
        .get("NumMedia")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut media = Vec::with_capacity(num_media);
    for index in 0..num_media {
        let url = params.get(&format!("MediaUrl{index}"));
        let content_type = params.get(&format!("MediaContentType{index}"));
        if let (Some(url), Some(content_type)) = (url, content_type) {
            media.push(TwilioMediaPayload {
                content_type: content_type.to_string(),
                url: url.to_string(),
            });
        }
    }

    Some(TwilioTextMessage {
        account_sid: params.get("AccountSid").map(str::to_string),
        body: params.get("Body").unwrap_or_default().to_string(),
        from: from.to_string(),
        media,
        message_sid: params.get("MessageSid").map(str::to_string),
        raw: params.clone(),
        to: params.get("To").map(str::to_string),
    })
}

/// Parses Twilio's incoming-call webhook fields into an inbound voice call. Returns `None` when
/// `From` is missing (not a Twilio voice webhook).
pub fn parse_twilio_voice_call(params: &TwilioParams) -> Option<TwilioVoiceCall> {
    let from = non_empty(params.get("From"))?;
    Some(TwilioVoiceCall {
        account_sid: params.get("AccountSid").map(str::to_string),
        call_sid: params.get("CallSid").map(str::to_string),
        from: from.to_string(),
        raw: params.clone(),
        to: params.get("To").map(str::to_string),
    })
}

/// Parses Twilio speech callbacks.
///
/// Supports `<Gather input="speech">` action callbacks (`SpeechResult`/`Confidence`), recording
/// transcription callbacks (`TranscriptionText`/`TranscriptionSid`), and real-time transcription
/// callbacks (`TranscriptionData`/`Final`). Real-time partial results (`Final != "true"`) are
/// ignored, returning `None` so the caller re-prompts with another `<Gather>`.
pub fn parse_twilio_voice_transcription(params: &TwilioParams) -> Option<TwilioVoiceTranscription> {
    if let Some(speech) = non_empty(params.get("SpeechResult")) {
        let from = non_empty(params.get("From"))?;
        return Some(TwilioVoiceTranscription {
            call_sid: params.get("CallSid").map(str::to_string),
            confidence: params
                .get("Confidence")
                .and_then(|value| value.parse().ok()),
            from: from.to_string(),
            raw: params.clone(),
            text: speech.to_string(),
            to: params.get("To").map(str::to_string),
            transcription_sid: params.get("TranscriptionSid").map(str::to_string),
        });
    }

    if let Some(text) = non_empty(params.get("TranscriptionText")) {
        let from = non_empty(params.get("From"))?;
        return Some(TwilioVoiceTranscription {
            call_sid: params.get("CallSid").map(str::to_string),
            confidence: None,
            from: from.to_string(),
            raw: params.clone(),
            text: text.to_string(),
            to: params.get("To").map(str::to_string),
            transcription_sid: params.get("TranscriptionSid").map(str::to_string),
        });
    }

    if let Some(data) = non_empty(params.get("TranscriptionData")) {
        let is_final = params.get("Final") == Some("true");
        if !is_final {
            return None;
        }
        let parsed: serde_json::Value = serde_json::from_str(data).ok()?;
        let text = parsed.get("transcript")?.as_str()?.to_string();
        let from = non_empty(params.get("From"))?;
        return Some(TwilioVoiceTranscription {
            call_sid: params.get("CallSid").map(str::to_string),
            confidence: parsed.get("confidence").and_then(|value| value.as_f64()),
            from: from.to_string(),
            raw: params.clone(),
            text,
            to: params.get("To").map(str::to_string),
            transcription_sid: params.get("TranscriptionSid").map(str::to_string),
        });
    }

    None
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.filter(|value| !value.is_empty())
}

/// Renders a deterministic `<twilio_context>` block for the model.
pub fn format_twilio_context_block(context: &TwilioInboundContext) -> String {
    let mut lines = vec![
        "<twilio_context>".to_string(),
        format!("channel: {}", context.channel.as_str()),
        "response_medium: sms".to_string(),
        format!("response_instructions: {TWILIO_SMS_RESPONSE_INSTRUCTIONS}"),
        format!("from: {}", context.from),
    ];
    if let Some(to) = &context.to {
        lines.push(format!("to: {to}"));
    }
    if let Some(message_sid) = &context.message_sid {
        lines.push(format!("message_sid: {message_sid}"));
    }
    if let Some(call_sid) = &context.call_sid {
        lines.push(format!("call_sid: {call_sid}"));
    }
    lines.push("</twilio_context>".to_string());
    lines.join("\n")
}

/// Reads the raw text body of a request and parses it as Twilio params, mirroring what
/// [`crate::verify::verify_twilio_request`] returns (test/debug helper for callers that already
/// trust the request, e.g. after out-of-band verification).
pub fn twilio_params_from_request(request: &ChannelRequest) -> TwilioParams {
    let body_text = String::from_utf8_lossy(&request.body);
    if body_text.is_empty() {
        TwilioParams::from_query(&request.url)
    } else {
        TwilioParams::from_form(&body_text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, &str)]) -> TwilioParams {
        TwilioParams::from_pairs(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())))
    }

    #[test]
    fn parses_text_message_with_media() {
        let params = params(&[
            ("Body", "see attached"),
            ("From", "+15551234567"),
            ("To", "+15557654321"),
            ("NumMedia", "1"),
            ("MediaUrl0", "https://api.twilio.com/media/ME123"),
            ("MediaContentType0", "image/png"),
        ]);
        let message = parse_twilio_text_message(&params).unwrap();
        assert_eq!(message.body, "see attached");
        assert_eq!(message.from, "+15551234567");
        assert_eq!(message.to.as_deref(), Some("+15557654321"));
        assert_eq!(
            message.media,
            vec![TwilioMediaPayload {
                content_type: "image/png".to_string(),
                url: "https://api.twilio.com/media/ME123".to_string(),
            }]
        );
    }

    #[test]
    fn text_message_requires_from() {
        let params = params(&[("Body", "hi")]);
        assert!(parse_twilio_text_message(&params).is_none());
    }

    #[test]
    fn parses_voice_call() {
        let params = params(&[
            ("CallSid", "CA123"),
            ("From", "+15551234567"),
            ("To", "+15557654321"),
        ]);
        let call = parse_twilio_voice_call(&params).unwrap();
        assert_eq!(call.call_sid.as_deref(), Some("CA123"));
        assert_eq!(call.from, "+15551234567");
    }

    #[test]
    fn parses_gather_speech_transcription() {
        let params = params(&[
            ("CallSid", "CA123"),
            ("From", "+15551234567"),
            ("To", "+15557654321"),
            ("SpeechResult", "book a table"),
            ("Confidence", "0.91"),
        ]);
        let transcription = parse_twilio_voice_transcription(&params).unwrap();
        assert_eq!(transcription.text, "book a table");
        assert_eq!(transcription.confidence, Some(0.91));
    }

    #[test]
    fn ignores_real_time_partial_transcription_callbacks() {
        let params = params(&[
            ("CallSid", "CA123"),
            ("From", "+15551234567"),
            ("To", "+15557654321"),
            ("Final", "false"),
            ("TranscriptionData", r#"{"transcript":"partial words"}"#),
        ]);
        assert!(parse_twilio_voice_transcription(&params).is_none());
    }

    #[test]
    fn accepts_final_real_time_transcription_callbacks() {
        let params = params(&[
            ("CallSid", "CA123"),
            ("From", "+15551234567"),
            ("Final", "true"),
            (
                "TranscriptionData",
                r#"{"transcript":"final words","confidence":0.8}"#,
            ),
        ]);
        let transcription = parse_twilio_voice_transcription(&params).unwrap();
        assert_eq!(transcription.text, "final words");
        assert_eq!(transcription.confidence, Some(0.8));
    }

    #[test]
    fn formats_twilio_context_block() {
        let block = format_twilio_context_block(&TwilioInboundContext {
            from: "+15551234567".to_string(),
            to: Some("+15557654321".to_string()),
            message_sid: Some("SM123".to_string()),
            call_sid: None,
            channel: TwilioInboundChannel::Text,
        });
        assert!(block.contains("<twilio_context>"));
        assert!(block.contains("channel: text"));
        assert!(block.contains("response_medium: sms"));
        assert!(block.contains("Reply for SMS in plain text."));
        assert!(block.contains("avoid Markdown formatting"));
        assert!(block.contains("from: +15551234567"));
        assert!(block.contains("to: +15557654321"));
        assert!(block.contains("message_sid: SM123"));
        assert!(!block.contains("call_sid"));
        assert!(block.trim_end().ends_with("</twilio_context>"));
    }

    #[test]
    fn params_sort_stably_by_key() {
        let params = params(&[("b", "2"), ("a", "1"), ("a", "0")]);
        assert_eq!(
            params.sorted_by_key(),
            vec![("a", "1"), ("a", "0"), ("b", "2")]
        );
    }
}
