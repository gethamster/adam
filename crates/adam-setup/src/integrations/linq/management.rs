//! The Linq partner management API (eve
//! `setup/integrations/linq/management.ts`).

use serde::Deserialize;

use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// The partner endpoint that lists a token's phone numbers.
pub const LINQ_PARTNER_API_URL: &str = "https://api.linqapp.com/api/partner/v3/phone_numbers";

#[derive(Debug, Clone, Deserialize)]
struct PhoneNumber {
    phone_number: String,
}

#[derive(Debug, Clone, Deserialize)]
struct PhoneNumbersPayload {
    phone_numbers: Vec<PhoneNumber>,
}

/// Parses the partner API's phone-number payload, refusing an empty or
/// malformed one the way eve's schema does.
pub fn parse_phone_numbers(body: &str) -> SetupResult<Vec<String>> {
    let payload: PhoneNumbersPayload = serde_json::from_str(body)
        .map_err(|_| SetupError::message("Linq returned invalid phone number data."))?;
    let numbers: Vec<String> = payload
        .phone_numbers
        .into_iter()
        .map(|entry| entry.phone_number)
        .filter(|number| !number.is_empty())
        .collect();
    if numbers.is_empty() {
        return Err(SetupError::message(
            "No phone numbers are assigned to this Linq partner API token.",
        ));
    }
    Ok(numbers)
}

/// Lists the phone numbers assigned to a Linq partner API token.
pub async fn list_linq_phone_numbers(api_token: &str, signal: &Signal) -> SetupResult<Vec<String>> {
    signal.throw_if_aborted()?;
    let response = reqwest::Client::new()
        .get(LINQ_PARTNER_API_URL)
        .header("accept", "application/json")
        .header("authorization", format!("Bearer {api_token}"))
        .send()
        .await
        .map_err(|error| SetupError::message(format!("Could not reach Linq: {error}")))?;
    let status = response.status();
    if !status.is_success() {
        return Err(SetupError::message(format!(
            "Could not fetch Linq phone numbers ({}). Confirm the partner API token is valid.",
            status.as_u16()
        )));
    }
    let body = response
        .text()
        .await
        .map_err(|_| SetupError::message("Linq returned invalid phone number data."))?;
    signal.throw_if_aborted()?;
    parse_phone_numbers(&body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_partner_payload() {
        let numbers = parse_phone_numbers(
            r#"{"phone_numbers":[{"phone_number":"+15551234567"},{"phone_number":"+15557654321"}]}"#,
        )
        .expect("parse");
        assert_eq!(numbers, vec!["+15551234567", "+15557654321"]);
    }

    #[test]
    fn refuses_a_token_with_no_phone_numbers() {
        let error = parse_phone_numbers(r#"{"phone_numbers":[]}"#).expect_err("empty");
        assert!(error.to_string().contains("No phone numbers"));
    }

    #[test]
    fn refuses_a_malformed_payload() {
        assert!(parse_phone_numbers("not json").is_err());
        assert!(parse_phone_numbers(r#"{"other":[]}"#).is_err());
    }

    #[tokio::test]
    async fn honours_an_aborted_signal_before_the_request() {
        let (signal, aborter) = Signal::new();
        aborter.abort();
        let error = list_linq_phone_numbers("token", &signal)
            .await
            .expect_err("cancelled");
        assert!(error.is_cancellation());
    }
}
