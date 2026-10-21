//! Source-derived regressions from vercel/chat#1020 (oldest-first Slack replies + native cursors).
use crate::chat_adapter_slack::api::{
    SlackApiOptions, SlackThreadRepliesOptions, fetch_slack_thread_replies,
};
use serde_json::{Value, json};
use std::sync::Arc;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};
fn options(server: &MockServer, limit: u32) -> SlackThreadRepliesOptions {
    SlackThreadRepliesOptions {
        api: SlackApiOptions {
            token: Arc::new(|| Box::pin(async { Ok("test-token".into()) })),
            base_url: format!("{}/api", server.uri()),
            client: reqwest::Client::new(),
            retry: Default::default(),
            sleeper: crate::clock::tokio_sleeper(),
        },
        channel: "C123".into(),
        ts: "1000.000000".into(),
        limit,
    }
}
fn params(request: &Request) -> Value {
    crate::api_encoding::decode_slack_api_body(
        std::str::from_utf8(&request.body).unwrap(),
        Some("application/x-www-form-urlencoded"),
    )
}
fn history(count: usize) -> Vec<Value> {
    (0..count).map(|index|json!({"type":"message","channel":"C123","user":"U1","text":format!("message {index}"),"ts":format!("{}.000000",1000+index)})).collect()
}
async fn mount_history(server: &MockServer, messages: Vec<Value>, page_size: usize) {
    Mock::given(method("POST")).and(path("/api/conversations.replies")).respond_with(move|request:&Request|{
  let options=params(request);let limit=options["limit"].as_str().unwrap().parse::<usize>().unwrap();let offset=options["cursor"].as_str().unwrap_or("0").parse::<usize>().unwrap();let latest=options["latest"].as_str();
  let eligible=messages.iter().filter(|m|latest.is_none_or(|latest|m["ts"].as_str().unwrap()<latest)).cloned().collect::<Vec<_>>();let end=(offset+limit.min(page_size)).min(eligible.len());
  ResponseTemplate::new(200).set_body_json(json!({"ok":true,"messages":&eligible[offset..end],"has_more":end<eligible.len(),"response_metadata":{"next_cursor":if end<eligible.len(){end.to_string()}else{String::new()}}}))
 }).mount(server).await;
}
#[tokio::test]
async fn thread_refresh_reads_the_actual_newest_replies_across_native_api_pages() {
    for (count, page_size) in [(425, 200), (1205, 200), (425, 15)] {
        let server = MockServer::start().await;
        let messages = history(count);
        mount_history(&server, messages.clone(), page_size).await;
        let result = fetch_slack_thread_replies(&options(&server, 50))
            .await
            .unwrap();
        assert_eq!(
            result.iter().map(|m| m["ts"].clone()).collect::<Vec<_>>(),
            messages[count - 50..]
                .iter()
                .map(|m| m["ts"].clone())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            count.div_ceil(page_size)
        );
    }
}

#[tokio::test]
async fn backward_timestamp_pages_have_no_gaps_duplicates_or_false_terminal_cursor() {
    use crate::chat_adapter_slack::api::fetch_slack_thread_replies_before;
    let server = MockServer::start().await;
    let messages = history(425);
    mount_history(&server, messages.clone(), 15).await;
    let options = options(&server, 50);
    let newest = fetch_slack_thread_replies_before(&options, None)
        .await
        .unwrap();
    assert_eq!(newest.next_cursor.as_deref(), Some("1375.000000"));
    let older = fetch_slack_thread_replies_before(&options, newest.next_cursor.as_deref())
        .await
        .unwrap();
    assert_eq!(
        older
            .messages
            .iter()
            .map(|m| m["ts"].clone())
            .collect::<Vec<_>>(),
        messages[325..375]
            .iter()
            .map(|m| m["ts"].clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(older.next_cursor.as_deref(), Some("1325.000000"));
    let terminal = fetch_slack_thread_replies_before(&options, Some("1025.000000"))
        .await
        .unwrap();
    assert_eq!(terminal.messages.len(), 25);
    assert_eq!(terminal.messages[0]["ts"], "1000.000000");
    assert!(terminal.next_cursor.is_none());
}
#[tokio::test]
async fn repeated_thread_parents_remain_unique_in_newest_and_older_reads() {
    use crate::chat_adapter_slack::api::fetch_slack_thread_replies_before;
    for limit in [3, 5] {
        let server = MockServer::start().await;
        let messages = history(4);
        let fixture = messages.clone();
        Mock::given(method("POST")).respond_with(move|request:&Request|{
   let params=params(request);let latest=params["latest"].as_str();let offset=params["cursor"].as_str().unwrap_or("0").parse::<usize>().unwrap();let eligible=fixture[1..].iter().filter(|m|latest.is_none_or(|latest|m["ts"].as_str().unwrap()<latest)).cloned().collect::<Vec<_>>();let end=(offset+2).min(eligible.len());let mut page=vec![fixture[0].clone()];page.extend_from_slice(&eligible[offset..end]);
   ResponseTemplate::new(200).set_body_json(json!({"ok":true,"messages":page,"response_metadata":{"next_cursor":if end<eligible.len(){end.to_string()}else{String::new()}}}))
  }).mount(&server).await;
        let options = options(&server, limit);
        let newest = fetch_slack_thread_replies_before(&options, None)
            .await
            .unwrap();
        assert_eq!(newest.messages.len(), (limit as usize).min(4));
        assert_eq!(newest.messages.last().unwrap()["ts"], "1003.000000");
        assert_eq!(
            newest.next_cursor.as_deref(),
            if limit == 3 {
                Some("1001.000000")
            } else {
                None
            }
        );
        let oldest = fetch_slack_thread_replies_before(&options, Some("1001.000000"))
            .await
            .unwrap();
        assert_eq!(oldest.messages.len(), 1);
        assert_eq!(oldest.messages[0]["ts"], "1000.000000");
        assert!(oldest.next_cursor.is_none());
        assert!(
            fetch_slack_thread_replies_before(&options, Some("1000.000000"))
                .await
                .unwrap()
                .messages
                .is_empty()
        );
    }
}
#[tokio::test]
async fn empty_pages_with_continuation_are_followed_but_later_failures_discard_partial_history() {
    use crate::chat_adapter_slack::api::fetch_slack_thread_replies_before;
    for error_later in [false, true] {
        let server = MockServer::start().await;
        Mock::given(method("POST")).respond_with(move|request:&Request|{
   let request=params(request);
   let response=if request["cursor"].is_null(){json!({"ok":true,"messages":if error_later{history(1)}else{vec![]},"response_metadata":{"next_cursor":"continue"}})}else if error_later{json!({"ok":false,"error":"history_unavailable"})}else{json!({"ok":true,"messages":history(1),"response_metadata":{"next_cursor":""}})};
   ResponseTemplate::new(200).set_body_json(response)
  }).mount(&server).await;
        let result = fetch_slack_thread_replies_before(&options(&server, 50), None).await;
        if error_later {
            assert!(result.is_err());
        } else {
            let result = result.unwrap();
            assert_eq!(result.messages.len(), 1);
            assert!(result.next_cursor.is_none());
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
}
#[tokio::test]
async fn cyclic_continuations_and_foreign_channels_fail_without_returning_partial_messages() {
    use crate::chat_adapter_slack::api::fetch_slack_thread_replies_before;
    for foreign in [false, true] {
        let server = MockServer::start().await;
        let mut messages = history(1);
        if foreign {
            messages[0]["channel"] = json!("OTHER");
        }
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(
                json!({"ok":true,"messages":messages,"response_metadata":{"next_cursor":"loop"}}),
            ))
            .mount(&server)
            .await;
        assert!(
            fetch_slack_thread_replies_before(&options(&server, 50), None)
                .await
                .is_err()
        );
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            if foreign { 1 } else { 2 }
        );
    }
}

#[tokio::test]
async fn bound_thread_history_keeps_its_owner_and_recent_cache_while_reading_older_pages() {
    let server = MockServer::start().await;
    mount_history(&server, history(425), 200).await;
    let binding = crate::api::build_slack_binding(crate::api::SlackBindingInput {
        bot_token: Some("test-token".into()),
        channel_id: "C123".into(),
        thread_ts: "1000.000000".into(),
        transport: crate::testing::test_transport(&server),
        ..Default::default()
    });
    binding.thread.refresh().await;
    assert_eq!(binding.thread.recent_messages()[0].ts, "1375.000000");
    let older = binding
        .thread
        .history_before(Some("1375.000000"), 50)
        .await
        .unwrap();
    assert_eq!(older.messages[0].ts, "1325.000000");
    assert_eq!(older.next_cursor.as_deref(), Some("1325.000000"));
    assert_eq!(binding.thread.recent_messages()[0].ts, "1375.000000");
    let forward = binding.thread.history_forward(None, 20).await.unwrap();
    assert_eq!(forward.messages[0].ts, "1000.000000");
    assert_eq!(forward.messages.len(), 20);
    assert_eq!(binding.thread.recent_messages()[0].ts, "1375.000000");
}

#[tokio::test]
async fn forward_history_reads_one_native_page_per_call() {
    use crate::chat_adapter_slack::api::fetch_slack_thread_replies_forward;
    let server = MockServer::start().await;
    mount_history(&server, history(425), 15).await;
    let options = options(&server, 20);
    let first = fetch_slack_thread_replies_forward(&options, None)
        .await
        .unwrap();
    assert_eq!(first.messages.len(), 15);
    assert_eq!(first.messages[0]["ts"], "1000.000000");
    assert_eq!(first.next_cursor.as_deref(), Some("15"));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    let second = fetch_slack_thread_replies_forward(&options, first.next_cursor.as_deref())
        .await
        .unwrap();
    assert_eq!(second.messages[0]["ts"], "1015.000000");
    assert_eq!(second.next_cursor.as_deref(), Some("30"));
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}
