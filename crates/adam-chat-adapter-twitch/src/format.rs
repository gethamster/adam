use adam_chat_adapter::{AdapterPostableMessage, CardChild};
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};

fn children(nodes: &[CardChild]) -> String {
    nodes
        .iter()
        .filter_map(|node| match node {
            CardChild::Text { content } if !content.is_empty() => Some(content.as_str()),
            // Twitch cannot receive callback-button interactions. Its source renderer
            // retains only link buttons, which this native Card surface does not expose.
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" · ")
}

pub(crate) fn render(message: &AdapterPostableMessage, limit: usize) -> String {
    let text = match message {
        AdapterPostableMessage::Markdown { markdown } => render_markdown(markdown),
        AdapterPostableMessage::Card(card) => children(&card.children),
    };
    let line = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    truncate(&emoji_placeholders(&line), limit)
}

fn render_markdown(source: &str) -> String {
    let mut events = Parser::new_ext(
        source,
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH,
    );
    let mut text = String::new();
    let mut links = Vec::new();
    while let Some(event) = events.next() {
        if matches!(event, Event::Start(Tag::Table(_))) {
            text.push_str(&render_table(&mut events));
            text.push('\n');
        } else {
            append_event(event, &mut text, &mut links);
        }
    }
    text
}

fn append_event(event: Event<'_>, text: &mut String, links: &mut Vec<(usize, String)>) {
    match event {
        Event::Text(value) | Event::Code(value) => text.push_str(&value),
        Event::SoftBreak | Event::HardBreak => text.push('\n'),
        Event::Start(Tag::Link { dest_url, .. }) => {
            links.push((text.len(), dest_url.to_string()));
        }
        Event::End(TagEnd::Link) => {
            if let Some((start, url)) = links.pop()
                && text[start..] != url
            {
                text.push_str(&format!(" ({url})"));
            }
        }
        Event::Start(Tag::Item) => text.push_str("\n• "),
        Event::End(TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::CodeBlock) => {
            text.push('\n');
        }
        _ => {}
    }
}

fn render_table<'a>(events: &mut impl Iterator<Item = Event<'a>>) -> String {
    let mut headers = Vec::new();
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut cell = String::new();
    let mut links = Vec::new();
    for event in events {
        match event {
            Event::End(TagEnd::Table) => break,
            Event::End(TagEnd::TableHead) => headers = std::mem::take(&mut row),
            Event::End(TagEnd::TableRow) => rows.push(std::mem::take(&mut row)),
            Event::End(TagEnd::TableCell) => row.push(std::mem::take(&mut cell)),
            _ => append_event(event, &mut cell, &mut links),
        }
    }
    rows.iter()
        .map(|row| table_row(&headers, row))
        .filter(|row| !row.is_empty())
        .collect::<Vec<_>>()
        .join(" · ")
}

fn table_row(headers: &[String], row: &[String]) -> String {
    row.iter()
        .enumerate()
        .filter_map(|(index, cell)| {
            let value = cell.trim();
            if value.is_empty() {
                return None;
            }
            let header = headers.get(index).map(|header| header.trim()).unwrap_or("");
            Some(if header.is_empty() {
                value.to_string()
            } else {
                format!("{header}: {value}")
            })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn emoji_placeholders(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let mut cursor = 0;
    let mut copied = 0;
    while let Some(offset) = text[cursor..].find("{{") {
        let start = cursor + offset;
        cursor = start + 1;
        if !text
            .get(start..start + 8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("{{emoji:"))
        {
            continue;
        }
        let tail = &text[start + 8..];
        let length = tail
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
            .count();
        if length == 0 || tail.get(length..length + 2) != Some("}}") {
            continue;
        }
        let name = &tail[..length];
        let replacement = DEFAULT_EMOJI
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, unicode)| *unicode)
            .unwrap_or(name);
        output.push_str(&text[copied..start]);
        output.push_str(replacement);
        cursor = start + 8 + length + 2;
        copied = cursor;
    }
    output.push_str(&text[copied..]);
    output
}

// Chat #1005's default outbound Unicode values at f635dbeed499112be4a7433028b1436e7d5c088c.
// Names are case-sensitive; aliases and custom resolver configuration are not inferred.
const DEFAULT_EMOJI: &[(&str, &str)] = &[
    ("thumbs_up", "👍"),
    ("thumbs_down", "👎"),
    ("clap", "👏"),
    ("wave", "👋"),
    ("pray", "🙏"),
    ("muscle", "💪"),
    ("ok_hand", "👌"),
    ("point_up", "👆"),
    ("point_down", "👇"),
    ("point_left", "👈"),
    ("point_right", "👉"),
    ("raised_hands", "🙌"),
    ("shrug", "🤷"),
    ("facepalm", "🤦"),
    ("heart", "❤️"),
    ("smile", "😊"),
    ("laugh", "😂"),
    ("thinking", "🤔"),
    ("sad", "😢"),
    ("cry", "😭"),
    ("angry", "😠"),
    ("love_eyes", "😍"),
    ("cool", "😎"),
    ("wink", "😉"),
    ("surprised", "😮"),
    ("worried", "😟"),
    ("confused", "😕"),
    ("neutral", "😐"),
    ("sleeping", "😴"),
    ("sick", "🤢"),
    ("mind_blown", "🤯"),
    ("relieved", "😌"),
    ("grimace", "😬"),
    ("rolling_eyes", "🙄"),
    ("hug", "🤗"),
    ("zany", "🤪"),
    ("check", "✅"),
    ("x", "❌"),
    ("question", "❓"),
    ("exclamation", "❗"),
    ("warning", "⚠️"),
    ("stop", "🛑"),
    ("info", "ℹ️"),
    ("100", "💯"),
    ("fire", "🔥"),
    ("star", "⭐"),
    ("sparkles", "✨"),
    ("lightning", "⚡"),
    ("boom", "💥"),
    ("eyes", "👀"),
    ("green_circle", "🟢"),
    ("yellow_circle", "🟡"),
    ("red_circle", "🔴"),
    ("blue_circle", "🔵"),
    ("white_circle", "⚪"),
    ("black_circle", "⚫"),
    ("rocket", "🚀"),
    ("party", "🎉"),
    ("confetti", "🎊"),
    ("balloon", "🎈"),
    ("gift", "🎁"),
    ("trophy", "🏆"),
    ("medal", "🥇"),
    ("lightbulb", "💡"),
    ("gear", "⚙️"),
    ("wrench", "🔧"),
    ("hammer", "🔨"),
    ("bug", "🐛"),
    ("link", "🔗"),
    ("lock", "🔒"),
    ("unlock", "🔓"),
    ("key", "🔑"),
    ("pin", "📌"),
    ("memo", "📝"),
    ("clipboard", "📋"),
    ("calendar", "📅"),
    ("clock", "🕐"),
    ("hourglass", "⏳"),
    ("bell", "🔔"),
    ("megaphone", "📢"),
    ("speech_bubble", "💬"),
    ("email", "📧"),
    ("inbox", "📥"),
    ("outbox", "📤"),
    ("package", "📦"),
    ("folder", "📁"),
    ("file", "📄"),
    ("chart_up", "📈"),
    ("chart_down", "📉"),
    ("coffee", "☕"),
    ("pizza", "🍕"),
    ("beer", "🍺"),
    ("arrow_up", "⬆️"),
    ("arrow_down", "⬇️"),
    ("arrow_left", "⬅️"),
    ("arrow_right", "➡️"),
    ("refresh", "🔄"),
    ("sun", "☀️"),
    ("cloud", "☁️"),
    ("rain", "🌧️"),
    ("snow", "❄️"),
    ("rainbow", "🌈"),
];

fn truncate(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.into();
    }
    let kept = text
        .chars()
        .take(limit.saturating_sub(1))
        .collect::<String>();
    let space = kept
        .char_indices()
        .rfind(|(_, c)| *c == ' ')
        .map(|(i, _)| i);
    let cut = space
        .filter(|i| kept[..*i].chars().count() >= limit / 2)
        .unwrap_or(kept.len());
    format!("{}…", kept[..cut].trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn truncation_counts_unicode_scalars_and_preserves_words() {
        assert_eq!(truncate(&"😀".repeat(501), 500).chars().count(), 500);
        assert_eq!(truncate("hello world again", 14), "hello world…");
        assert_eq!(
            render(&AdapterPostableMessage::markdown("one  two\n three"), 500),
            "one  two three"
        );
    }

    // Default names/first Unicode values from Chat's frozen emoji.ts at
    // f635dbeed499112be4a7433028b1436e7d5c088c, not derived from native rendering.
    const SOURCE_DEFAULT_EMOJI: &[(&str, &str)] = &[
        ("thumbs_up", "👍"),
        ("thumbs_down", "👎"),
        ("clap", "👏"),
        ("wave", "👋"),
        ("pray", "🙏"),
        ("muscle", "💪"),
        ("ok_hand", "👌"),
        ("point_up", "👆"),
        ("point_down", "👇"),
        ("point_left", "👈"),
        ("point_right", "👉"),
        ("raised_hands", "🙌"),
        ("shrug", "🤷"),
        ("facepalm", "🤦"),
        ("heart", "❤️"),
        ("smile", "😊"),
        ("laugh", "😂"),
        ("thinking", "🤔"),
        ("sad", "😢"),
        ("cry", "😭"),
        ("angry", "😠"),
        ("love_eyes", "😍"),
        ("cool", "😎"),
        ("wink", "😉"),
        ("surprised", "😮"),
        ("worried", "😟"),
        ("confused", "😕"),
        ("neutral", "😐"),
        ("sleeping", "😴"),
        ("sick", "🤢"),
        ("mind_blown", "🤯"),
        ("relieved", "😌"),
        ("grimace", "😬"),
        ("rolling_eyes", "🙄"),
        ("hug", "🤗"),
        ("zany", "🤪"),
        ("check", "✅"),
        ("x", "❌"),
        ("question", "❓"),
        ("exclamation", "❗"),
        ("warning", "⚠️"),
        ("stop", "🛑"),
        ("info", "ℹ️"),
        ("100", "💯"),
        ("fire", "🔥"),
        ("star", "⭐"),
        ("sparkles", "✨"),
        ("lightning", "⚡"),
        ("boom", "💥"),
        ("eyes", "👀"),
        ("green_circle", "🟢"),
        ("yellow_circle", "🟡"),
        ("red_circle", "🔴"),
        ("blue_circle", "🔵"),
        ("white_circle", "⚪"),
        ("black_circle", "⚫"),
        ("rocket", "🚀"),
        ("party", "🎉"),
        ("confetti", "🎊"),
        ("balloon", "🎈"),
        ("gift", "🎁"),
        ("trophy", "🏆"),
        ("medal", "🥇"),
        ("lightbulb", "💡"),
        ("gear", "⚙️"),
        ("wrench", "🔧"),
        ("hammer", "🔨"),
        ("bug", "🐛"),
        ("link", "🔗"),
        ("lock", "🔒"),
        ("unlock", "🔓"),
        ("key", "🔑"),
        ("pin", "📌"),
        ("memo", "📝"),
        ("clipboard", "📋"),
        ("calendar", "📅"),
        ("clock", "🕐"),
        ("hourglass", "⏳"),
        ("bell", "🔔"),
        ("megaphone", "📢"),
        ("speech_bubble", "💬"),
        ("email", "📧"),
        ("inbox", "📥"),
        ("outbox", "📤"),
        ("package", "📦"),
        ("folder", "📁"),
        ("file", "📄"),
        ("chart_up", "📈"),
        ("chart_down", "📉"),
        ("coffee", "☕"),
        ("pizza", "🍕"),
        ("beer", "🍺"),
        ("arrow_up", "⬆️"),
        ("arrow_down", "⬇️"),
        ("arrow_left", "⬅️"),
        ("arrow_right", "➡️"),
        ("refresh", "🔄"),
        ("sun", "☀️"),
        ("cloud", "☁️"),
        ("rain", "🌧️"),
        ("snow", "❄️"),
        ("rainbow", "🌈"),
    ];

    #[test]
    fn upstream_twitch_card_omits_callback_actions_and_keeps_plain_text() {
        use adam_chat_adapter::{Button, Card};
        let message = AdapterPostableMessage::Card(Card {
            children: vec![
                CardChild::Text {
                    content: "Inside **literal**".into(),
                },
                CardChild::Actions {
                    children: vec![CardChild::Button {
                        button: Button {
                            id: "a".into(),
                            label: "A".into(),
                            style: None,
                            value: None,
                        },
                    }],
                },
                CardChild::Text {
                    content: "Last".into(),
                },
            ],
        });
        assert_eq!(render(&message, 500), "Inside **literal** · Last");
    }

    #[test]
    fn upstream_twitch_callback_only_card_has_no_rendered_text() {
        use adam_chat_adapter::{Button, Card};
        let message = AdapterPostableMessage::Card(Card {
            children: vec![CardChild::Actions {
                children: vec![CardChild::Button {
                    button: Button {
                        id: "a".into(),
                        label: "A".into(),
                        style: None,
                        value: None,
                    },
                }],
            }],
        });
        assert_eq!(render(&message, 500), "");
    }

    #[test]
    fn upstream_twitch_converts_every_default_emoji_to_its_first_unicode_value() {
        assert_eq!(SOURCE_DEFAULT_EMOJI.len(), 102);
        for (name, expected) in SOURCE_DEFAULT_EMOJI {
            let input = format!("{{{{emoji:{name}}}}}");
            assert_eq!(
                render(&AdapterPostableMessage::markdown(input), 500),
                *expected,
                "{name}"
            );
        }
    }

    #[test]
    fn upstream_twitch_emoji_prefix_case_does_not_change_name_lookup_case() {
        for (input, expected) in [
            ("GG {{emoji:fire}}", "GG 🔥"),
            ("{{EMOJI:fire}} {{eMoJi:heart}}", "🔥 ❤️"),
            ("{{emoji:FIRE}} {{emoji:Fire}}", "FIRE Fire"),
            (
                "{{emoji:unknown_emoji}} {{emoji:thumbsup}}",
                "unknown_emoji thumbsup",
            ),
            (
                "{{emoji:bad-name}} {{emoji:}} {{emoji:fire",
                "{{emoji:bad-name}} {{emoji:}} {{emoji:fire",
            ),
            ("{{emoji:bad{{emoji:fire}}", "{{emoji:bad🔥"),
            ("{{{emoji:fire}}", "{🔥"),
            ("{{{{emoji:fire}}", "{{🔥"),
            ("`{{emoji:fire}}` {{emoji:fire}}}}", "🔥 🔥}}"),
        ] {
            assert_eq!(
                render(&AdapterPostableMessage::markdown(input), 500),
                expected,
                "{input}"
            );
        }
    }

    #[test]
    fn upstream_twitch_converts_emoji_before_unicode_scalar_truncation() {
        let prefix = "x".repeat(499);
        assert_eq!(
            render(
                &AdapterPostableMessage::markdown(format!("{prefix}{{{{emoji:fire}}}}")),
                500
            ),
            format!("{prefix}🔥")
        );
        assert_eq!(
            render(&AdapterPostableMessage::markdown("x{{emoji:heart}}y"), 4),
            "x❤️y"
        );
        assert_eq!(
            render(&AdapterPostableMessage::markdown("x{{emoji:heart}}yz"), 4),
            "x❤️…"
        );
    }

    #[test]
    fn upstream_twitch_markdown_tables_label_body_cells_and_skip_empty_values() {
        for (input, expected) in [
            (
                "| Game | Votes |\n| --- | --- |\n| Celeste | 42 |\n| Hades | 17 |",
                "Game: Celeste, Votes: 42 · Game: Hades, Votes: 17",
            ),
            (
                "| Name | Link |\n| --- | --- |\n| **Clip** | [watch](https://clips.twitch.tv/abc) |",
                "Name: Clip, Link: watch (https://clips.twitch.tv/abc)",
            ),
            (
                "| Game | Notes |\n| --- | --- |\n| Celeste |  |\n| Hades | fun |",
                "Game: Celeste · Game: Hades, Notes: fun",
            ),
            (
                "|  |  |\n| --- | --- |\n| Celeste | 42 |\n| Hades |  |",
                "Celeste, 42 · Hades",
            ),
        ] {
            assert_eq!(
                render(&AdapterPostableMessage::markdown(input), 500),
                expected,
                "{input}"
            );
        }
    }

    #[test]
    fn upstream_twitch_table_rendering_preserves_surrounding_text_and_scalar_limit() {
        let table = "| Game | Votes |\n| --- | --- |\n| {{emoji:fire}} | 42 |";
        assert_eq!(
            render(
                &AdapterPostableMessage::markdown(format!("Before.\n\n{table}\n\nAfter.")),
                500
            ),
            "Before. Game: 🔥, Votes: 42 After."
        );
        assert_eq!(
            render(&AdapterPostableMessage::markdown("| Game |\n| --- |"), 500),
            ""
        );
        assert_eq!(
            render(
                &AdapterPostableMessage::markdown("| Game |\n| --- |\n| xxxxxxxxxxxxxxxxxxxx |"),
                12
            ),
            "Game: xxxxx…"
        );
    }
}
