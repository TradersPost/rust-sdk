//! Runs the client against the mock TradersPost API (contract/server.js). Set CONTRACT_BASE_URL to its address;
//! without it the tests print a notice and pass without running, so a plain local test run stays green. CI sets it and fails if
//! it is missing.

use serde_json::Value;
use traderspost::apis::account_api::{self, AccountGetError};
use traderspost::apis::configuration::Configuration;
use traderspost::apis::strategies_api;
use traderspost::apis::Error;
use traderspost::models::StrategiesEnableOutcome;

const TOKEN: &str = "contract-test-token";

fn base_url() -> Option<String> {
    match std::env::var("CONTRACT_BASE_URL") {
        Ok(url) if !url.is_empty() => Some(url.trim_end_matches('/').to_string()),
        _ => {
            eprintln!("SKIPPED: CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to run the contract tests");
            None
        }
    }
}

fn config(base_url: &str, token: &str) -> Configuration {
    let mut configuration = Configuration::new();
    configuration.base_path = base_url.to_string();
    configuration.bearer_access_token = Some(token.to_string());
    configuration
}

async fn get_json(base_url: &str, path: &str) -> Value {
    reqwest::get(format!("{base_url}{path}")).await.unwrap().json().await.unwrap()
}

// The tests share one mock server and its request log, so each one holds this lock for its whole run.
static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn account_get_with_the_right_token_parses_the_account() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let account = account_api::account_get(&config(base_url, TOKEN)).await.unwrap();

    assert_eq!(account.id, "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26");
    assert_eq!(account.name, "Wage Capital");
    assert!(account.is_active);
    assert_eq!(account.timezone, "America/New_York");

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1);
    assert_eq!(seen[0]["headers"]["authorization"], format!("Bearer {TOKEN}"));
    let user_agent = seen[0]["headers"]["user-agent"].as_str().unwrap_or_default();
    assert!(user_agent.starts_with("traderspost-rust/"), "unexpected user agent: {user_agent}");
}

#[tokio::test]
async fn account_get_with_a_wrong_token_raises_the_typed_api_error() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let error = account_api::account_get(&config(base_url, "wrong-token")).await.unwrap_err();

    match error {
        Error::ResponseError(response) => {
            assert_eq!(response.status.as_u16(), 401);
            match response.entity {
                Some(AccountGetError::Status401(problem)) => assert_eq!(problem.code, "invalid_token"),
                other => panic!("expected the typed 401 problem, got {other:?}"),
            }
        }
        other => panic!("expected a response error, got {other:?}"),
    }
}

#[tokio::test]
async fn strategies_enable_sends_the_idempotency_key_and_parses_the_result() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let outcome = strategies_api::strategies_enable(&config(base_url, TOKEN), "strat-1", Some("key-123"), None)
        .await
        .unwrap();

    match outcome {
        StrategiesEnableOutcome::StrategiesEnableWritten(written) => {
            assert!(!written.dry_run);
            assert!(written.result.enabled);
            assert!(written.result.changed);
        }
        other => panic!("expected the written outcome, got {other:?}"),
    }

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1);
    assert_eq!(seen[0]["method"], "POST");
    assert_eq!(seen[0]["path"], "/v1/strategies/strat-1/enable");
    assert_eq!(seen[0]["headers"]["idempotency-key"], "key-123");
    assert_eq!(seen[0]["headers"]["authorization"], format!("Bearer {TOKEN}"));
}

#[tokio::test]
async fn strategies_enable_dry_run_answers_the_previewed_outcome() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let outcome = strategies_api::strategies_enable(&config(base_url, TOKEN), "strat-1", None, Some(true))
        .await
        .unwrap();

    match outcome {
        StrategiesEnableOutcome::StrategiesEnablePreviewed(previewed) => {
            assert!(previewed.dry_run);
            assert_eq!(previewed.result, None);
            assert_eq!(previewed.preview.would_change.len(), 1);
            assert_eq!(previewed.preview.would_change[0].id, "b80bb774-0288-4fda-81f2-01890375a60c");
            assert_eq!(previewed.preview.would_change[0].name, "Momentum");
        }
        other => panic!("expected the previewed outcome, got {other:?}"),
    }

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1);
    assert_eq!(seen[0]["method"], "POST");
    assert_eq!(seen[0]["path"], "/v1/strategies/strat-1/enable");
    assert_eq!(seen[0]["query"]["dry_run"], "true");
}
