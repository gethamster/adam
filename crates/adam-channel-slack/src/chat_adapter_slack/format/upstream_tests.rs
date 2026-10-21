//! Complete changed formatting scenarios from Chat #957/#960 and the frozen Eve consumer.
use super::slack_mrkdwn_to_markdown as format;

#[test]
fn literal_emphasis_contacts_and_masked_delimiters_follow_the_source_formatter() {
    for (input, expected) in [
        (
            "cost is 2 * 3 seats and 4 * 5 licenses",
            "cost is 2 * 3 seats and 4 * 5 licenses",
        ),
        ("run `rm -rf *` then 5 * 3", "run `rm -rf *` then 5 * 3"),
        ("keep `*star*` literal", "keep `*star*` literal"),
        ("*bold*", "**bold**"),
        ("*a* and *b c*", "**a** and **b c**"),
        ("*x*", "**x**"),
        ("~done~ and ~a b~", "~~done~~ and ~~a b~~"),
        ("space ~ not ~ strike", "space ~ not ~ strike"),
        ("*before `*code*` after*", "**before `*code*` after**"),
        ("~before `~code~` after~", "~~before `~code~` after~~"),
        (
            "`first\n*bold*` and *next*",
            "`first\n**bold**` and **next**",
        ),
        (
            "`first\r*bold*` and *next*",
            "`first\r**bold**` and **next**",
        ),
        (
            "mail <mailto:a@b.com|a@b.com> please",
            "mail [a@b.com](mailto:a@b.com) please",
        ),
        (
            "call <tel:+15551234567|555-123-4567> now",
            "call [555-123-4567](tel:+15551234567) now",
        ),
        (
            "mail <mailto:a@b.com> please",
            "mail [a@b.com](mailto:a@b.com) please",
        ),
        (
            "call <tel:+15551234567> now",
            "call [+15551234567](tel:+15551234567) now",
        ),
        (
            "<mailto:a@b.com|https://example.com>",
            "[https://example.com](mailto:a@b.com)",
        ),
        (
            "<tel:+15551234567|https://example.com>",
            "[https://example.com](tel:+15551234567)",
        ),
        (
            "*<mailto:a*b*c@example.com|email>*",
            "**[email](mailto:a*b*c@example.com)**",
        ),
        (
            "<mailto:a~b~c@example.com|email>",
            "[email](mailto:a~b~c@example.com)",
        ),
        (
            "<https://example.com/*path*|docs>",
            "[docs](https://example.com/*path*)",
        ),
        (
            "<mailto:user@example.com|support ] desk>",
            "[support \\] desk](mailto:user@example.com)",
        ),
        (
            "<mailto:user@example.com?subject=(help)|support>",
            "[support](mailto:user@example.com?subject=\\(help\\))",
        ),
        (
            "See <https://example.com|docs> and <https://example.com>",
            "See [docs](https://example.com) and https://example.com",
        ),
        (
            "nope <javascript:alert(1)|x>",
            "nope <javascript:alert(1)|x>",
        ),
    ] {
        assert_eq!(format(input), expected, "input: {input}");
    }
    for input in ["**bold**", "~~done~~", "***", "~~~", "****", "~~~~"] {
        assert_eq!(format(input), input);
    }
    for input in ["<".repeat(40_000), "`*x*` ".repeat(6000)] {
        assert_eq!(format(&input), input);
    }
}

#[test]
fn special_mentions_respect_code_angle_boundaries_and_escaped_literals() {
    for (input, expected) in [
        (
            "<!here> <!channel> <!everyone|everyone> <!subteam^S123|@devs> <!subteam^S456>",
            "@here @channel @everyone @devs @S456",
        ),
        (
            "`<!here>` <!channel> `<!everyone>` <!subteam^S123|@devs>",
            "`<!here>` @channel `<!everyone>` @devs",
        ),
        ("use ` then <!here>", "use ` then @here"),
        ("`first\n<!here> `last", "`first\n@here `last"),
        ("&lt;!here&gt; <!channel>", "<!here> @channel"),
        (
            "<https://example.com|`label> <!here> `open",
            "[`label](https://example.com) @here `open",
        ),
        (
            "*before `<!here>` after* <!channel>",
            "**before `<!here>` after** @channel",
        ),
    ] {
        assert_eq!(format(input), expected, "input: {input}");
    }
    for token in [
        "<!here>",
        "<!channel>",
        "<!everyone|everyone>",
        "<!subteam^S123|@devs>",
        "<!subteam^S456>",
    ] {
        assert_eq!(
            format(&format!("<!here> `{token}` <!channel>")),
            format!("@here `{token}` @channel")
        );
        assert_eq!(
            format(&format!("<!here> ```{token}``` <!channel>")),
            format!("@here \n```\n{token}\n```\n @channel")
        );
    }
}

#[test]
fn modern_channel_labels_retain_identifiers_without_changing_thread_identity() {
    assert_eq!(
        format("see <#C1|general> and <#C2>"),
        "see #general (C1) and #C2"
    );
    assert_eq!(
        crate::mrkdwn::slack_mrkdwn_to_gfm("see <#C1|general> and <#C2>"),
        "see #general (C1) and #C2"
    );
}

#[test]
fn standalone_fence_normalization_preserves_literals_and_defuses_moved_block_markers() {
    for (input, expected) in [
        (
            "```first line\nsecond line```",
            "```\nfirst line\nsecond line\n```",
        ),
        (
            "before ```*literal*``` after",
            "before \n```\n*literal*\n```\n after",
        ),
        ("```x```# heading", "```\nx\n```\n\\# heading"),
        ("```x```    12. item", "```\nx\n```\n 12\\. item"),
        ("```x``` &gt; quote", "```\nx\n```\n \\> quote"),
        ("unpaired ``` *bold*", "unpaired ``` **bold**"),
        ("`use ``` here`", "`use ``` here`"),
        ("<https://x.com|```code```>", "[```code```](https://x.com)"),
        ("```int *a = *b;```", "```\nint *a = *b;\n```"),
        ("```keep ~x~ raw```", "```\nkeep ~x~ raw\n```"),
        ("```ping <@U123|jane>```", "```\nping @jane\n```"),
        (
            "see ```x```\tresult is 5",
            "see \n```\nx\n```\n result is 5",
        ),
        ("&gt; ```*bold*```", "> ```**bold**```"),
        (
            "&gt; ```quoted```\n```code```",
            "> ```quoted```\n```\ncode\n```",
        ),
        (
            "<https://example.com/```|docs>",
            "[docs](https://example.com/```)",
        ),
    ] {
        assert_eq!(format(input), expected, "input: {input}");
    }
    let dense = format!("{}{}", " ".repeat(20_000), "```x``` ".repeat(5_000));
    let rendered = format(&dense);
    assert_eq!(rendered.matches("```\nx\n```").count(), 5_000);
    // The Eve consumer deliberately keeps complete code segments unchanged, matching its
    // own frozen source instead of exposing this standalone primitive's fence normalization.
    assert_eq!(
        crate::mrkdwn::slack_mrkdwn_to_gfm("before ```*literal*``` after"),
        "before ```*literal*``` after"
    );
}
