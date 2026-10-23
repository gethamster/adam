//! Frozen Chat emoji names, Slack aliases and Unicode for GitLab (#1006).
const EMOJI: &[(&str, &[&str], &str)] = &[
    ("thumbs_up", &["+1", "thumbsup"], "👍"),
    ("thumbs_down", &["-1", "thumbsdown"], "👎"),
    ("clap", &["clap"], "👏"),
    ("wave", &["wave"], "👋"),
    ("pray", &["pray"], "🙏"),
    ("muscle", &["muscle"], "💪"),
    ("ok_hand", &["ok_hand"], "👌"),
    ("point_up", &["point_up"], "👆"),
    ("point_down", &["point_down"], "👇"),
    ("point_left", &["point_left"], "👈"),
    ("point_right", &["point_right"], "👉"),
    ("raised_hands", &["raised_hands"], "🙌"),
    ("shrug", &["shrug"], "🤷"),
    ("facepalm", &["facepalm"], "🤦"),
    ("heart", &["heart"], "❤️"),
    ("smile", &["smile", "slightly_smiling_face"], "😊"),
    ("laugh", &["laughing", "satisfied", "joy"], "😂"),
    ("thinking", &["thinking_face"], "🤔"),
    ("sad", &["cry", "sad", "white_frowning_face"], "😢"),
    ("cry", &["sob"], "😭"),
    ("angry", &["angry"], "😠"),
    ("love_eyes", &["heart_eyes"], "😍"),
    ("cool", &["sunglasses"], "😎"),
    ("wink", &["wink"], "😉"),
    ("surprised", &["open_mouth"], "😮"),
    ("worried", &["worried"], "😟"),
    ("confused", &["confused"], "😕"),
    ("neutral", &["neutral_face"], "😐"),
    ("sleeping", &["sleeping"], "😴"),
    ("sick", &["nauseated_face"], "🤢"),
    ("mind_blown", &["exploding_head"], "🤯"),
    ("relieved", &["relieved"], "😌"),
    ("grimace", &["grimacing"], "😬"),
    ("rolling_eyes", &["rolling_eyes"], "🙄"),
    ("hug", &["hugging_face"], "🤗"),
    ("zany", &["zany_face"], "🤪"),
    ("check", &["white_check_mark", "heavy_check_mark"], "✅"),
    ("x", &["x", "heavy_multiplication_x"], "❌"),
    ("question", &["question"], "❓"),
    ("exclamation", &["exclamation"], "❗"),
    ("warning", &["warning"], "⚠️"),
    ("stop", &["octagonal_sign"], "🛑"),
    ("info", &["information_source"], "ℹ️"),
    ("100", &["100"], "💯"),
    ("fire", &["fire"], "🔥"),
    ("star", &["star"], "⭐"),
    ("sparkles", &["sparkles"], "✨"),
    ("lightning", &["zap"], "⚡"),
    ("boom", &["boom"], "💥"),
    ("eyes", &["eyes"], "👀"),
    ("green_circle", &["large_green_circle"], "🟢"),
    ("yellow_circle", &["large_yellow_circle"], "🟡"),
    ("red_circle", &["red_circle"], "🔴"),
    ("blue_circle", &["large_blue_circle"], "🔵"),
    ("white_circle", &["white_circle"], "⚪"),
    ("black_circle", &["black_circle"], "⚫"),
    ("rocket", &["rocket"], "🚀"),
    ("party", &["tada", "partying_face"], "🎉"),
    ("confetti", &["confetti_ball"], "🎊"),
    ("balloon", &["balloon"], "🎈"),
    ("gift", &["gift"], "🎁"),
    ("trophy", &["trophy"], "🏆"),
    ("medal", &["first_place_medal"], "🥇"),
    ("lightbulb", &["bulb"], "💡"),
    ("gear", &["gear"], "⚙️"),
    ("wrench", &["wrench"], "🔧"),
    ("hammer", &["hammer"], "🔨"),
    ("bug", &["bug"], "🐛"),
    ("link", &["link"], "🔗"),
    ("lock", &["lock"], "🔒"),
    ("unlock", &["unlock"], "🔓"),
    ("key", &["key"], "🔑"),
    ("pin", &["pushpin"], "📌"),
    ("memo", &["memo"], "📝"),
    ("clipboard", &["clipboard"], "📋"),
    ("calendar", &["calendar"], "📅"),
    ("clock", &["clock1"], "🕐"),
    ("hourglass", &["hourglass"], "⏳"),
    ("bell", &["bell"], "🔔"),
    ("megaphone", &["mega"], "📢"),
    ("speech_bubble", &["speech_balloon"], "💬"),
    ("email", &["email"], "📧"),
    ("inbox", &["inbox_tray"], "📥"),
    ("outbox", &["outbox_tray"], "📤"),
    ("package", &["package"], "📦"),
    ("folder", &["file_folder"], "📁"),
    ("file", &["page_facing_up"], "📄"),
    ("chart_up", &["chart_with_upwards_trend"], "📈"),
    ("chart_down", &["chart_with_downwards_trend"], "📉"),
    ("coffee", &["coffee"], "☕"),
    ("pizza", &["pizza"], "🍕"),
    ("beer", &["beer"], "🍺"),
    ("arrow_up", &["arrow_up"], "⬆️"),
    ("arrow_down", &["arrow_down"], "⬇️"),
    ("arrow_left", &["arrow_left"], "⬅️"),
    ("arrow_right", &["arrow_right"], "➡️"),
    ("refresh", &["arrows_counterclockwise"], "🔄"),
    ("sun", &["sunny"], "☀️"),
    ("cloud", &["cloud"], "☁️"),
    ("rain", &["rain_cloud"], "🌧️"),
    ("snow", &["snowflake"], "❄️"),
    ("rainbow", &["rainbow"], "🌈"),
];

fn known(name: &str) -> Option<(&'static str, &'static [&'static str], &'static str)> {
    EMOJI.iter().copied().find(|row| row.0 == name)
}
fn normalized(name: &str) -> Option<&'static str> {
    let name = name.trim_matches(':');
    EMOJI
        .iter()
        .find(|row| row.1.iter().any(|alias| alias.eq_ignore_ascii_case(name)))
        .map(|row| row.0)
}
fn override_name(name: &str) -> Option<&'static str> {
    match name {
        "thumbs_up" => Some("thumbsup"),
        "thumbs_down" => Some("thumbsdown"),
        "facepalm" => Some("face_palm"),
        "thinking" => Some("thinking"),
        "hug" => Some("hugging"),
        "medal" => Some("first_place"),
        "memo" => Some("pencil"),
        "email" => Some("e-mail"),
        "green_circle" => Some("green_circle"),
        "yellow_circle" => Some("yellow_circle"),
        "rain" => Some("cloud_rain"),
        _ => None,
    }
}
pub(crate) fn award_name(reaction: &str) -> String {
    // A normalized name wins over a conflicting Slack alias (notably cry).
    let name = if known(reaction).is_some() {
        reaction
    } else {
        normalized(reaction).unwrap_or(reaction)
    };
    override_name(name)
        .or_else(|| known(name).map(|row| row.1[0]))
        .unwrap_or(name)
        .into()
}
pub(crate) fn canonical(reaction: &str) -> String {
    EMOJI
        .iter()
        .find(|row| override_name(row.0) == Some(reaction))
        .map(|row| row.0)
        .or_else(|| normalized(reaction))
        .unwrap_or(reaction)
        .into()
}
pub(crate) fn placeholders(body: &str) -> String {
    let mut result = String::new();
    let mut tail = body;
    while let Some(start) = tail.to_ascii_lowercase().find("{{emoji:") {
        result.push_str(&tail[..start]);
        let name_start = start + 8;
        let Some(end) = tail[name_start..].find("}}") else {
            result.push_str(&tail[start..]);
            return result;
        };
        let name = &tail[name_start..name_start + end];
        if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            result.push_str(known(name).map(|row| row.2).unwrap_or(name));
        } else {
            result.push_str(&tail[start..name_start + end + 2]);
        }
        tail = &tail[name_start + end + 2..];
    }
    result.push_str(tail);
    result
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn complete_frozen_map_resolves_placeholders_and_all_aliases() {
        for &(name, aliases, glyph) in EMOJI {
            assert_eq!(placeholders(&format!("{{{{emoji:{name}}}}}")), glyph);
            let expected = override_name(name).unwrap_or(aliases[0]);
            assert_eq!(award_name(name), expected);
            for alias in aliases {
                if known(alias).is_none() {
                    assert_eq!(award_name(alias), expected);
                }
            }
            assert_eq!(canonical(expected), name);
        }
        assert_eq!(
            placeholders("{{emoji:custom}} {{emoji:bad-name}} {{emoji:rocket"),
            "custom {{emoji:bad-name}} {{emoji:rocket"
        );
        assert_eq!(award_name("unknown"), "unknown");
        assert_eq!(canonical("unknown"), "unknown");
    }
}
