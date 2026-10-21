//! Signing in through `/login` and streaming the very first model response
//! with the entered key, end to end (eve
//! `setup/flows/login-first-response.integration.test.ts`).
//!
//! eve's version runs `runModelLogin`, then constructs its public `openai()`
//! model helper and streams a real response, asserting the request carries
//! the entered key as a bearer token, the request body never contains the
//! raw key, and the streamed text assembles correctly. adam has no
//! catalog-backed model helper equivalent to eve's `openai()` (`/login`
//! saves a keyring secret; `adam_model::providers::OpenAiResponsesModel` is
//! the model that reads it), so this port reads the key `run_model_login`
//! just saved straight out of the fake keyring and builds the model from it
//! directly — otherwise the same login-then-stream sequence, the same
//! assertions, and the same fixture SSE events as eve's test.

use adam_model::LanguageModel;
use adam_model::collect_stream;
use adam_model::model_auth::available_models::DirectModelProvider;
use adam_model::providers::openai_responses::OpenAiResponsesModel;
use adam_model::types::{GeneratedPart, ModelRequest};
use adam_oauth::vault::{TokenVault, VaultKey};
use adam_protocol::ModelMessage;
use adam_setup::credentials::{CredentialKeyring, FakeKeyring, KEYRING_SERVICE};
use adam_setup::env::{FixedClock, MapEnv};
use adam_setup::flows::model_login::{ModelLoginInput, ModelLoginResult, run_model_login};
use adam_setup::model_auth_store::model_secret_account;
use adam_setup::prompter::PlainPrompter;
use adam_setup::step::Signal;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn models(_provider: DirectModelProvider, _key: &str) -> Result<Vec<String>, String> {
    Ok(vec!["gpt-5.6-luna-fast".to_string()])
}

/// eve: "logs in and streams the first response without exposing the
/// entered key".
#[tokio::test]
async fn logs_in_and_streams_the_first_response_without_exposing_the_entered_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keyring = FakeKeyring::new();
    let pool = adam_oauth::db::open_in_memory().await.expect("pool");
    let vault = TokenVault::new(pool, VaultKey::derive("test-secret"));
    let clock = FixedClock(chrono::DateTime::from_timestamp(1_800_000_000, 0).expect("timestamp"));
    let env = MapEnv::new();
    let signal = Signal::none();
    let (prompter, transcript) = PlainPrompter::scripted(["openai", "fixture-key"]);

    let result = run_model_login(ModelLoginInput {
        project_root: dir.path(),
        prompter: &prompter,
        automatic: false,
        signal: &signal,
        keyring: &keyring,
        vault: &vault,
        clock: &clock,
        env: &env,
        validate_gateway_key: None,
        home: None,
        chatgpt: None,
        list_direct_models: Some(models),
    })
    .await
    .expect("login");
    assert_eq!(result, ModelLoginResult::Ready { reload: true });
    assert!(!transcript.contents().contains("fixture-key"));

    let key = keyring
        .get_password(
            KEYRING_SERVICE,
            &model_secret_account(dir.path(), "openai-key"),
        )
        .expect("read")
        .expect("key saved");
    assert_eq!(key, "fixture-key");

    let events = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[]}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"delta\":\"Hello Alice.\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[]}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"created_at\":0,\"model\":\"gpt-5.6-luna-fast\",\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":3}}}\n\n",
    );

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .and(header("authorization", "Bearer fixture-key"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(events),
        )
        .expect(1)
        .mount(&server)
        .await;

    let model =
        OpenAiResponsesModel::new("gpt-5.6-luna-fast", key.as_str()).with_base_url(server.uri());
    let request = ModelRequest::new(vec![ModelMessage::user_text("Hello")]);
    let generated = collect_stream(model.stream(request).await.expect("stream"))
        .await
        .expect("collect");

    let text: String = generated
        .content
        .iter()
        .filter_map(|part| match part {
            GeneratedPart::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Hello Alice.");

    // The request body never carries the raw key (it travels only as the
    // bearer header the `authorization` matcher above already required).
    let received = server.received_requests().await.expect("received");
    assert_eq!(received.len(), 1);
    let body = String::from_utf8_lossy(&received[0].body);
    assert!(!body.contains("fixture-key"));
}
