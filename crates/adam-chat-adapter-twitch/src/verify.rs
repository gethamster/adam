use adam_channel::http::ChannelRequest;
use chrono::DateTime;
use hmac::{Hmac, Mac};
use sha2::Sha256;

/// Verifies Twitch's raw-body EventSub HMAC and ten-minute delivery window. Future timestamps
/// are bounded too, so a signed message cannot remain replayable indefinitely.
pub fn verify_eventsub_at(request: &ChannelRequest, secret: &str, now: i64) -> bool {
    let Some(id) = request
        .header("twitch-eventsub-message-id")
        .filter(|id| !id.is_empty())
    else {
        return false;
    };
    let Some(timestamp) = request.header("twitch-eventsub-message-timestamp") else {
        return false;
    };
    let Ok(date) = DateTime::parse_from_rfc3339(timestamp) else {
        return false;
    };
    if now.abs_diff(date.timestamp()) > 600 {
        return false;
    }
    let Some(signature) = request
        .header("twitch-eventsub-message-signature")
        .and_then(|s| s.strip_prefix("sha256="))
    else {
        return false;
    };
    if signature.len() != 64 || !signature.bytes().all(|c| c.is_ascii_hexdigit()) {
        return false;
    }
    let signature = (0..32)
        .map(|i| u8::from_str_radix(&signature[i * 2..i * 2 + 2], 16))
        .collect::<Result<Vec<_>, _>>();
    let Ok(signature) = signature else {
        return false;
    };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(id.as_bytes());
    mac.update(timestamp.as_bytes());
    mac.update(&request.body);
    mac.verify_slice(&signature).is_ok()
}
