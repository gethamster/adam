use super::*;
use serde_json::json;

fn parse_layout(blocks: Value) -> Option<SlackLayoutBody> {
    layout_block_body(&json!({"blocks":blocks}))
}

#[test]
fn layout_preserves_literal_objects_and_visible_block_order() {
    let body = parse_layout(json!([
        {"type":"header","text":{"type":"plain_text","text":" Deploy *prod* "}},
        {"type":"section","text":{"type":"mrkdwn","text":"*Status:* succeeded"},"fields":[
            {"type":"mrkdwn","text":"*Region:* iad1"},
            {"type":"plain_text","text":"Duration: 2m"}
        ]},
        {"type":"divider"},
        {"type":"context","elements":[{"type":"mrkdwn","text":"Triggered by CI"}]}
    ]))
    .unwrap();
    assert_eq!(body.items.len(), 5);
    assert_eq!(
        body.markdown(),
        "Deploy \\*prod\\*\n\n**Status:** succeeded\n\n**Region:** iad1\n\nDuration: 2m\n\nTriggered by CI"
    );
}

#[test]
fn layout_requires_supported_blocks_and_actual_visible_text() {
    for blocks in [
        json!([]),
        json!([{"type":"actions","elements":[{"type":"button","text":{"type":"plain_text","text":"Open"}}]}]),
        json!([{"type":"image","alt_text":"Hidden description"}]),
        json!([{"type":"section","text":{"type":"mrkdwn","text":" "}}]),
        json!([{"type":"section","text":{"type":"mrkdwn","text":"Header"}},{"type":"rich_text","elements":[]}]),
        json!([{"type":"section","text":{"type":"mrkdwn","text":"Header"}},{"type":"markdown","text":"Content from fallback"}]),
        json!([{"type":"table","rows":[[{"type":"raw_text","text":"data"}]]}]),
    ] {
        assert!(parse_layout(blocks).is_none());
    }
}

#[test]
fn layout_images_use_titles_and_never_alt_or_interactive_labels() {
    let body = parse_layout(json!([
        {"type":"image","title":{"type":"plain_text","text":"Latency this week"},"alt_text":"p95 description"},
        {"type":"image","alt_text":"Another description"},
        {"type":"section","text":{"type":"mrkdwn","text":"Back under 200ms"},"accessory":{"type":"button","text":{"type":"plain_text","text":"Do not include"}}},
        {"type":"context","elements":[{"type":"image","alt_text":"Context description"}]},
        {"type":"actions","elements":[{"type":"button","text":{"type":"plain_text","text":"Do not include either"}}]}
    ])).unwrap();
    assert_eq!(body.markdown(), "Latency this week\n\nBack under 200ms");
}

#[test]
fn layout_literal_entities_controls_and_line_breaks_render_literally() {
    let body = parse_layout(json!([
        {"type":"header","text":{"type":"plain_text","text":"A &amp; B <c> <@U_BOT>"}},
        {"type":"section","text":{"type":"plain_text","text":"line one\nline two\n\nnew paragraph"}}
    ]))
    .unwrap();
    assert_eq!(
        body.markdown(),
        "A &amp;amp; B \\<c\\> \\<@U\\_BOT\\>\n\nline one  \nline two\n\nnew paragraph"
    );
}

#[test]
fn layout_links_come_only_from_the_rendered_mrkdwn_parts() {
    let event = json!({
        "text":"Notification <https://fallback.example.com>",
        "blocks":[
            {"type":"section","text":{"type":"mrkdwn","text":"See <https://status.example.com|status> and <https://status.example.com|again>"}},
            {"type":"header","text":{"type":"plain_text","text":"<https://literal.example.com>"}}
        ]
    });
    let body = layout_block_body(&event).unwrap();
    assert_eq!(body.link_urls(), vec!["https://status.example.com"]);
    assert!(
        body.markdown()
            .contains("[status](https://status.example.com)")
    );
    assert!(!body.markdown().contains("fallback.example.com"));
}

#[test]
fn tables_stay_between_layout_parts_with_safe_cells_and_header_policy() {
    let body = parse_layout(json!([
        {"type":"section","text":{"type":"mrkdwn","text":"Summary"}},
        {"type":"data_table","rows":[
            [{"type":"raw_text","text":"Region"},{"type":"raw_text","text":"Owner"}],
            [{"type":"raw_text","text":"us-east"},{"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"user","user_id":"U777"}]}]}]
        ]},
        {"type":"section","text":{"type":"mrkdwn","text":"Footer note"}}
    ])).unwrap();
    assert!(matches!(
        &body.items[1],
        SlackLayoutItem::Table {
            headerless: false,
            ..
        }
    ));
    assert_eq!(
        body.markdown(),
        "Summary\n\n| Region | Owner |\n| --- | --- |\n| us-east | @U777 |\n\nFooter note"
    );
    let raw = parse_layout(json!([
        {"type":"header","text":{"type":"plain_text","text":"Raw table"}},
        {"type":"table","rows":[[{"type":"raw_text","text":"<@U_BOT>"},{"type":"raw_number","value":3}]]}
    ])).unwrap();
    assert!(matches!(
        &raw.items[1],
        SlackLayoutItem::Table {
            headerless: true,
            ..
        }
    ));
    assert!(raw.markdown().contains("\\<@U\\_BOT\\>"));
}

#[test]
fn mention_resolution_maps_real_references_without_reinterpreting_literal_objects() {
    let body = parse_layout(json!([
        {"type":"header","text":{"type":"plain_text","text":"<@U_LITERAL>"}},
        {"type":"section","text":{"type":"mrkdwn","text":"<@U_BOT> please check"}},
        {"type":"table","rows":[[
            {"type":"raw_text","text":"<@U_LITERAL_CELL>"},
            {"type":"rich_text","elements":[{"type":"rich_text_section","elements":[{"type":"user","user_id":"U777"}]}]}
        ]]}
    ])).unwrap();
    let calls = std::cell::RefCell::new(Vec::new());
    let resolved = body.map_mrkdwn(|text| {
        calls.borrow_mut().push(text.to_string());
        text.replace("<@U_BOT>", "@Test Bot")
            .replace("<@U777>", "@User")
    });
    assert_eq!(*calls.borrow(), vec!["<@U_BOT> please check", "<@U777>"]);
    assert!(resolved.markdown().contains("@Test Bot please check"));
    assert!(resolved.markdown().contains("@User"));
    assert!(resolved.markdown().contains("\\<@U\\_LITERAL\\>"));
    assert!(body.markdown().contains("@U_BOT please check"));
}

#[test]
fn native_card_round_trip_reads_body_fields_and_excludes_interactive_or_alt_text() {
    use crate::card::{CardElement, actions, button, card_text, field, fields, image};
    let card = CardElement {
        title: Some("Order shipped".into()),
        subtitle: None,
        children: vec![
            card_text("Your order is on its way."),
            fields(vec![field("Tracking", "ABC123"), field("ETA", "Dec 25")]),
            image("https://example.com/box.png", "Package photo"),
            actions(vec![
                button("track", "Track package"),
                button("cancel", "Cancel order"),
            ]),
        ],
    };
    let body =
        parse_layout(serde_json::to_value(crate::blocks::card_to_blocks(&card)).unwrap()).unwrap();
    let markdown = body.markdown();
    for content in [
        "Order shipped",
        "Your order is on its way.",
        "Tracking",
        "ABC123",
        "ETA",
        "Dec 25",
    ] {
        assert!(markdown.contains(content), "{markdown}");
    }
    for control in ["Track package", "Cancel order", "Package photo"] {
        assert!(!markdown.contains(control));
    }
}

#[test]
fn literal_block_prefixes_cannot_become_markdown_structure() {
    let body = parse_layout(json!([
        {"type":"section","text":{"type":"plain_text","text":"1. item\n- item\n# title\n    spaced"}}
    ])).unwrap();
    assert_eq!(
        body.markdown(),
        "1\\. item  \n\\- item  \n\\# title  \n&#32;&#32;&#32;&#32;spaced"
    );
}

#[test]
fn literal_table_pipes_and_backslashes_cannot_create_extra_columns() {
    let body = parse_layout(json!([
        {"type":"header","text":{"type":"plain_text","text":"Example"}},
        {"type":"data_table","rows":[
            [{"type":"raw_text","text":"Header"}],
            [{"type":"raw_text","text":"a|b\\c"}]
        ]}
    ]))
    .unwrap();
    assert!(
        body.markdown().contains("| a\\|b\\\\c |"),
        "{}",
        body.markdown()
    );
}
