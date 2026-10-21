//! Source-derived Chat #1028 message, edit and native chunk label scenarios.
use super::*;
use crate::TEAMS_MESSAGE_TEXT_MAX_LENGTH;

fn labeled_body(card: bool, enabled: Option<bool>) -> TeamsMessageBody {
    let mut value = if card {
        json!({"attachments":[{"contentType":"application/vnd.microsoft.card.adaptive",
            "content":{"type":"AdaptiveCard","version":"1.5","body":[]}}]})
    } else {
        json!({"text":"Generated answer","textFormat":"markdown"})
    };
    if let Some(enabled) = enabled {
        value["aiGenerated"] = json!(enabled);
    }
    serde_json::from_value(value).unwrap()
}

fn assert_label(body: &Value, expected: bool) {
    assert!(
        body.get("aiGenerated").is_none(),
        "option must not leak to Connector"
    );
    let labels: Vec<_> = body["entities"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entity| entity["additionalType"] == json!(["AIGeneratedContent"]))
        .collect();
    assert_eq!(labels.len(), usize::from(expected), "{body}");
    if expected {
        assert_eq!(labels[0]["type"], "https://schema.org/Message");
        assert_eq!(labels[0]["@type"], "Message");
        assert_eq!(labels[0]["@context"], "https://schema.org");
    }
}

#[tokio::test]
async fn label_opt_in_reaches_text_card_roots_replies_and_edits_without_sticking() {
    for card in [false, true] {
        for enabled in [None, Some(false), Some(true)] {
            let server = connector("ROOT").await;
            let harness = defaults_harness(
                &server,
                json!({
                    "conversationId":"CONV", "conversationType":"channel", "tenantId":"TENANT"
                }),
            );
            let sent = harness
                .channel
                .channel
                .teams
                .post_channel_message(labeled_body(card, enabled))
                .await
                .unwrap();
            sent.thread.post(labeled_body(card, enabled)).await.unwrap();
            sent.edit(labeled_body(card, enabled)).await.unwrap();
            sent.edit("Static edit").await.unwrap();
            let outgoing = requests(&server).await;
            assert_eq!(outgoing.len(), 4);
            for (_, _, body) in &outgoing[..3] {
                assert_label(body, enabled == Some(true));
            }
            assert_label(&outgoing[3].2, false);
            assert!(
                outgoing.iter().all(
                    |(_, _, body)| body["channelData"]["tenant"]["id"] == "TENANT"
                        || body.get("channelData").is_none()
                )
            );
        }
    }
}

#[test]
fn normalized_labeled_messages_round_trip_with_mentions_and_without_duplicate_entities() {
    let body: TeamsMessageBody = serde_json::from_value(json!({
        "text":"<at>Ada</at>", "aiGenerated":true,
        "entities":[{"type":"mention","text":"<at>Ada</at>","mentioned":{"id":"USER"}}]
    }))
    .unwrap();
    let body = normalize_teams_post_input(body.into());
    let wire = serde_json::to_value(&body).unwrap();
    assert_label(&wire, true);
    assert_eq!(wire["entities"].as_array().unwrap().len(), 2);
    assert_eq!(wire["entities"][0]["mentioned"]["id"], "USER");
    let recovered: TeamsMessageBody = serde_json::from_value(wire.clone()).unwrap();
    let recovered = normalize_teams_post_input(recovered.into());
    assert_eq!(serde_json::to_value(recovered).unwrap(), wire);
}

#[tokio::test]
async fn native_completed_chunks_preserve_explicit_label_opt_in() {
    for enabled in [None, Some(false), Some(true)] {
        let server = connector("CHUNK").await;
        let harness = event_harness(
            &TeamsChannelConfig {
                credentials: Some(credentials()),
                ai_generated: enabled,
                ..Default::default()
            },
            json!({"conversationId":"CONV", "serviceUrl":server.uri(), "conversationType":"personal"}),
        );
        (default_events().message_completed.unwrap())(
            event(json!({"sequence":1,"stepIndex":0,"turnId":"turn-1","finishReason":"stop","message":"x".repeat(TEAMS_MESSAGE_TEXT_MAX_LENGTH + 1)})),
            harness.channel.clone(), harness.session.clone()
        ).await.unwrap();
        harness
            .channel
            .channel
            .thread
            .post("Static status")
            .await
            .unwrap();
        let outgoing = requests(&server).await;
        assert_eq!(outgoing.len(), 3);
        for (_, _, body) in &outgoing[..2] {
            assert_label(body, enabled == Some(true));
        }
        assert_label(&outgoing[2].2, false);
    }
}

#[tokio::test]
async fn low_level_activity_apis_also_consume_the_option_before_serialization() {
    let server = connector("ACTIVITY").await;
    let api = crate::TeamsApiOptions {
        credentials: Some(crate::TeamsCredentials {
            token_provider: Some(token_provider()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let activity: crate::TeamsOutboundActivity = serde_json::from_value(json!({
        "type":"message","text":"Generated","aiGenerated":true
    }))
    .unwrap();
    crate::send_teams_activity(&server.uri(), "CONV", &activity, &api)
        .await
        .unwrap();
    crate::reply_to_teams_activity(&server.uri(), "CONV", "ROOT", &activity, &api)
        .await
        .unwrap();
    crate::update_teams_activity(&server.uri(), "CONV", "ACTIVITY", &activity, &api)
        .await
        .unwrap();
    for (_, _, body) in requests(&server).await {
        assert_label(&body, true);
    }
}

#[test]
fn entity_union_keeps_legacy_mentions_and_rejects_noncanonical_ai_shapes() {
    let mention = json!({"type":"mention","text":"<at>Ada</at>","mentioned":{"id":"USER"}});
    let value: crate::TeamsMessageEntity = serde_json::from_value(mention.clone()).unwrap();
    assert_eq!(serde_json::to_value(value).unwrap(), mention);
    assert!(
        serde_json::from_value::<crate::TeamsMessageEntity>(json!({
            "type":"https://schema.org/Message","@type":"Message","@context":"https://schema.org",
            "additionalType":["arbitrary"]
        }))
        .is_err()
    );
}
