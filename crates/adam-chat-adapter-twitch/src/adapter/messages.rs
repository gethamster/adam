//! EventSub message normalization, including the immediate parent supplied on chat replies.
use super::*;
use adam_chat_adapter::{Author, FormattedContent, IsBot, MessageMetadata};
use chrono::{DateTime, Duration};

fn required<'a>(event: &'a Value, name: &str) -> Result<&'a str, TwitchError> {
    event[name].as_str().ok_or(TwitchError::InvalidResponse)
}

fn message_id(value: &str) -> Result<&str, TwitchError> {
    if value.is_empty() || value.len() > 512 || value.chars().any(char::is_control) {
        return Err(TwitchError::InvalidResponse);
    }
    Ok(value)
}

struct Fields<'a> {
    author: Author,
    id: &'a str,
    text: &'a str,
    thread_id: String,
}

impl TwitchAdapter {
    fn author(&self, id: &str, login: &str, display_name: &str) -> Result<Author, TwitchError> {
        if !identifier(id) {
            return Err(TwitchError::InvalidResponse);
        }
        let is_me = id == self.config.bot_user_id;
        let user_name = if is_me {
            self.config.user_name.as_str()
        } else if login.is_empty() {
            id
        } else {
            login
        };
        Ok(Author {
            user_id: id.into(),
            user_name: user_name.into(),
            full_name: if display_name.is_empty() {
                user_name
            } else {
                display_name
            }
            .into(),
            is_me,
            is_bot: IsBot::Known(is_me),
            ..Default::default()
        })
    }

    pub(super) fn parse_provider_message(&self, raw: &Value) -> Result<Message, TwitchError> {
        let event = &raw["event"];
        let whisper = match raw["kind"].as_str() {
            Some("chat") => false,
            Some("whisper") => true,
            _ => return Err(TwitchError::InvalidResponse),
        };
        let Fields {
            author,
            id,
            text,
            thread_id,
        } = if whisper {
            self.whisper_fields(event)?
        } else {
            self.chat_fields(event)?
        };
        thread(&thread_id)?;
        let mention = !whisper
            && !author.is_me
            && (event["reply"]["parent_user_id"] == self.config.bot_user_id
                || event["message"]["fragments"]
                    .as_array()
                    .is_some_and(|fragments| {
                        fragments.iter().any(|fragment| {
                            fragment["type"] == "mention"
                                && fragment["mention"]["user_id"] == self.config.bot_user_id
                        })
                    }));
        let date_sent = raw["receivedAt"]
            .as_str()
            .and_then(|date| DateTime::parse_from_rfc3339(date).ok())
            .map(|date| date.with_timezone(&Utc))
            .unwrap_or_else(Utc::now);
        let reply_to = if !whisper && !event["reply"].is_null() {
            Some(Box::new(self.reply_parent(event, &thread_id, date_sent)?))
        } else {
            None
        };
        Ok(Message {
            id: message_id(id)?.into(),
            thread_id,
            author,
            text: text.into(),
            formatted: FormattedContent(text.into()),
            is_mention: mention.then_some(true),
            reply_to,
            raw: raw.clone(),
            metadata: MessageMetadata {
                date_sent,
                edited: false,
            },
            ..Default::default()
        })
    }

    fn chat_fields<'a>(&self, event: &'a Value) -> Result<Fields<'a>, TwitchError> {
        Ok(Fields {
            author: self.author(
                required(event, "chatter_user_id")?,
                event["chatter_user_login"].as_str().unwrap_or_default(),
                event["chatter_user_name"].as_str().unwrap_or_default(),
            )?,
            id: required(event, "message_id")?,
            text: event["message"]["text"]
                .as_str()
                .ok_or(TwitchError::InvalidResponse)?,
            thread_id: format!("twitch:{}", required(event, "broadcaster_user_id")?),
        })
    }

    fn whisper_fields<'a>(&self, event: &'a Value) -> Result<Fields<'a>, TwitchError> {
        let sender = required(event, "from_user_id")?;
        let peer = if sender == self.config.bot_user_id {
            required(event, "to_user_id")?
        } else {
            sender
        };
        Ok(Fields {
            author: self.author(
                sender,
                event["from_user_login"].as_str().unwrap_or_default(),
                event["from_user_name"].as_str().unwrap_or_default(),
            )?,
            id: required(event, "whisper_id")?,
            text: event["whisper"]["text"]
                .as_str()
                .ok_or(TwitchError::InvalidResponse)?,
            thread_id: format!("twitch:whisper:{peer}"),
        })
    }

    fn reply_parent(
        &self,
        event: &Value,
        thread_id: &str,
        child_date: DateTime<Utc>,
    ) -> Result<Message, TwitchError> {
        let reply = &event["reply"];
        let id = message_id(required(reply, "parent_message_id")?)?;
        let text = required(reply, "parent_message_body")?;
        let author = self.author(
            required(reply, "parent_user_id")?,
            reply["parent_user_login"].as_str().unwrap_or_default(),
            reply["parent_user_name"].as_str().unwrap_or_default(),
        )?;
        let raw = json!({"kind":"chat","event":{
            "broadcaster_user_id":event["broadcaster_user_id"],
            "broadcaster_user_login":event["broadcaster_user_login"],
            "broadcaster_user_name":event["broadcaster_user_name"],
            "chatter_user_id":reply["parent_user_id"],
            "chatter_user_login":reply["parent_user_login"],
            "chatter_user_name":reply["parent_user_name"],
            "message_id":id,"message":{"text":text,"fragments":[{"type":"text","text":text}]},"reply":null
        }});
        Ok(Message {
            id: id.into(),
            thread_id: thread_id.into(),
            author,
            text: text.into(),
            formatted: FormattedContent(text.into()),
            raw,
            metadata: MessageMetadata {
                date_sent: child_date
                    .checked_sub_signed(Duration::milliseconds(1))
                    .ok_or(TwitchError::InvalidResponse)?,
                edited: false,
            },
            ..Default::default()
        })
    }
}
