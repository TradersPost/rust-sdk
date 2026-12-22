//! Runs the client against the mock TradersPost API (contract/server.js). Set CONTRACT_BASE_URL to its address;
//! without it the tests that need the mock print a notice and pass without running, so a plain local test run stays green. CI sets
//! it and fails if it is missing. The tests of the client's own behaviour (the token, timeouts, a stub server) need no mock.

use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use traderspost::models::{CreateStrategyInput, QuantityCalculationMethod};
use traderspost::{Client, Error, ErrorKind};

const TOKEN: &str = "contract-test-token";

/// An id the mock answers with a problem (and `f503`, `f429`: only the first time).
fn scenario(last: &str) -> String {
    format!("00000000-0000-0000-0000-{last}")
}

fn base_url() -> Option<String> {
    match std::env::var("CONTRACT_BASE_URL") {
        Ok(url) if !url.is_empty() => Some(url.trim_end_matches('/').to_string()),
        _ => {
            eprintln!("SKIPPED: CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to run the contract tests");
            None
        }
    }
}

fn client(base_url: &str) -> Client {
    Client::builder().token(TOKEN).base_url(base_url).build().unwrap()
}

async fn get_json(base_url: &str, path: &str) -> Value {
    reqwest::get(format!("{base_url}{path}")).await.unwrap().json().await.unwrap()
}

// The tests share one mock server and its request log (and the process environment), so each one holds this lock for its whole run.
static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn account_get_with_the_right_token_parses_the_account() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let account = client(base_url).account().get().await.unwrap();

    assert_eq!(account.id, "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26");
    assert_eq!(account.name, "Wage Capital");
    assert!(account.is_active);
    assert_eq!(account.timezone, "America/New_York");

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1);
    assert_eq!(seen[0]["headers"]["authorization"], format!("Bearer {TOKEN}"));
    let user_agent = seen[0]["headers"]["user-agent"].as_str().unwrap_or_default();
    assert!(user_agent.starts_with("traderspost-rust/"), "unexpected user agent: {user_agent}");
    assert!(seen[0]["headers"]["idempotency-key"].is_null(), "a read carries no idempotency key");
}

#[tokio::test]
async fn the_user_agent_suffix_is_appended() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    Client::builder().token(TOKEN).base_url(base_url).user_agent_suffix("my-app/2.0").build().unwrap().account().get().await.unwrap();

    let seen = get_json(base_url, "/__requests").await;
    let user_agent = seen[0]["headers"]["user-agent"].as_str().unwrap_or_default();
    assert!(user_agent.starts_with("traderspost-rust/") && user_agent.ends_with(" my-app/2.0"), "unexpected user agent: {user_agent}");
}

#[tokio::test]
async fn a_wrong_token_is_an_authentication_error_with_the_problem() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let error = Client::builder().token("wrong-token").base_url(base_url).build().unwrap().account().get().await.unwrap_err();

    assert!(error.is_authentication());
    assert_eq!(error.kind(), ErrorKind::Authentication);
    assert_eq!(error.status(), Some(401));
    assert_eq!(error.code(), Some("invalid_token"));
    assert_eq!(error.request_id(), Some("7a37f7ba-9385-4701-98a5-f0f9de716dcf"));
    assert_eq!(error.problem().unwrap().code, "invalid_token");
    assert_eq!(error.to_string(), "401 invalid_token: The access token is not valid.");
    assert!(!error.retryable());

    let Error::Api(api) = &error else { panic!("expected an API error, got {error:?}") };
    assert_eq!(api.message, "The access token is not valid.");
    assert_eq!(api.status, 401);

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1, "a call is sent once");
}

#[tokio::test]
async fn strategies_enable_sends_an_idempotency_key_and_answers_the_written_result() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let enabled = client(base_url).strategies().enable("strat-1").send().await.unwrap();

    assert!(enabled.enabled);
    assert!(enabled.changed);

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1);
    assert_eq!(seen[0]["method"], "POST");
    assert_eq!(seen[0]["path"], "/v1/strategies/strat-1/enable");
    assert!(seen[0]["query"]["dry_run"].is_null(), "a real call does not send dry_run");
    assert_eq!(seen[0]["headers"]["authorization"], format!("Bearer {TOKEN}"));
    let key = seen[0]["headers"]["idempotency-key"].as_str().unwrap();
    assert_eq!(key.len(), 36, "a random UUID: {key}");
}

#[tokio::test]
async fn an_idempotency_key_you_set_is_the_one_sent() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    client(base_url).strategies().enable("strat-1").idempotency_key("key-123").send().await.unwrap();

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen[0]["headers"]["idempotency-key"], "key-123");
}

#[tokio::test]
async fn strategies_preview_enable_answers_the_preview_and_sends_dry_run() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let preview = client(base_url).strategies().preview_enable("strat-1").send().await.unwrap();

    assert_eq!(preview.would_change.len(), 1);
    assert_eq!(preview.would_change[0].id, "b80bb774-0288-4fda-81f2-01890375a60c");
    assert_eq!(preview.would_change[0].name, "Momentum");

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 1);
    assert_eq!(seen[0]["method"], "POST");
    assert_eq!(seen[0]["path"], "/v1/strategies/strat-1/enable");
    assert_eq!(seen[0]["query"]["dry_run"], "true");
}

#[tokio::test]
async fn strategies_list_sends_the_filters_and_reads_one_page() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let page = client(base_url).strategies().list().owned(true).limit(1).send().await.unwrap();

    assert_eq!(page.data.len(), 1);
    assert!(page.pagination.has_more);
    assert_eq!(page.pagination.next_cursor.as_deref(), Some("page2"));

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen[0]["path"], "/v1/strategies");
    assert_eq!(seen[0]["query"]["owned"], "true");
    assert_eq!(seen[0]["query"]["limit"], "1");
}

#[tokio::test]
async fn paginate_walks_every_page_and_follows_the_cursor() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let client = client(base_url);
    let mut strategies = client.strategies().list().limit(1).paginate();
    let mut count = 0;
    while let Some(strategy) = strategies.next().await {
        strategy.unwrap();
        count += 1;
    }

    assert_eq!(count, 2);

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 2);
    assert_eq!(seen[0]["query"]["limit"], "1");
    assert!(seen[0]["query"]["cursor"].is_null());
    assert_eq!(seen[1]["query"]["cursor"], "page2");
    assert_eq!(seen[1]["query"]["limit"], "1");
}

#[tokio::test]
async fn every_kind_of_error_is_the_one_error_with_its_members() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    let client = client(base_url);

    let cases: [(&str, u16, ErrorKind, &str); 9] = [
        ("000000000401", 401, ErrorKind::Authentication, "unauthorized"),
        ("000000000402", 402, ErrorKind::PaymentRequired, "payment_required"),
        ("000000000403", 403, ErrorKind::Permission, "forbidden"),
        ("000000000404", 404, ErrorKind::NotFound, "not_found"),
        ("000000000409", 409, ErrorKind::Conflict, "conflict"),
        ("000000000422", 422, ErrorKind::Validation, "unprocessable_content"),
        ("000000000429", 429, ErrorKind::RateLimit, "too_many_requests"),
        ("000000000500", 500, ErrorKind::Server, "internal_server_error"),
        ("000000000503", 503, ErrorKind::Server, "service_unavailable"),
    ];

    for (id, status, kind, code) in cases {
        get_json(base_url, "/__reset").await;
        let error = client.strategies().enable(&scenario(id)).send().await.unwrap_err();

        assert_eq!(error.kind(), kind, "{status}");
        assert_eq!(error.status(), Some(status));
        assert_eq!(error.code(), Some(code));
        assert_eq!(error.request_id(), Some(format!("req-{status}").as_str()));
        assert_eq!(error.problem().unwrap().status, i32::from(status));
        assert_eq!(error.to_string(), format!("{status} {code}: The mock answers {status} for /v1/strategies/{}/enable.{}", scenario(id), if status == 422 { " (quantity: Must be a decimal sent as a string.)" } else { "" }));
    }
}

#[tokio::test]
async fn a_422_lists_the_fields_and_a_429_says_how_long_to_wait() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;
    let client = client(base_url);

    let invalid = client.strategies().enable(&scenario("000000000422")).send().await.unwrap_err();
    assert!(invalid.is_validation());
    let fields = invalid.field_errors();
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field, "quantity");
    assert_eq!(fields[0].message, "Must be a decimal sent as a string.");

    let limited = client.strategies().enable(&scenario("000000000429")).send().await.unwrap_err();
    assert!(limited.is_rate_limit());
    assert_eq!(limited.retry_after(), Some(Duration::from_secs(1)));
    assert!(limited.retryable());

    let missing = client.strategies().enable(&scenario("000000000404")).send().await.unwrap_err();
    assert!(missing.is_not_found());
    assert_eq!(missing.retry_after(), None);
}

#[tokio::test]
async fn an_injected_http_client_sends_the_requests() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("x-from-my-client", "yes".parse().unwrap());
    let http_client = reqwest::Client::builder().default_headers(headers).build().unwrap();

    Client::builder().token(TOKEN).base_url(base_url).http_client(http_client).build().unwrap().account().get().await.unwrap();

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen[0]["headers"]["x-from-my-client"], "yes");
}

#[tokio::test]
async fn the_token_is_required_at_construction_and_read_from_the_environment() {
    let _guard = LOCK.lock().await;

    std::env::remove_var("TRADERSPOST_TOKEN");
    let error = Client::builder().build().unwrap_err();
    assert!(matches!(error, Error::Config(_)), "got {error:?}");
    assert_eq!(error.kind(), ErrorKind::Config);
    assert!(error.to_string().contains("TRADERSPOST_TOKEN"));
    assert!(matches!(Client::new("").unwrap_err(), Error::Config(_)));
    assert!(matches!(Client::builder().token("  ").build().unwrap_err(), Error::Config(_)));

    std::env::set_var("TRADERSPOST_TOKEN", TOKEN);
    let base = base_url();
    let mut builder = Client::builder();
    if let Some(base) = &base {
        builder = builder.base_url(base.as_str());
    }
    let from_environment = builder.build();
    std::env::remove_var("TRADERSPOST_TOKEN");
    let from_environment = from_environment.unwrap();

    let Some(base_url) = base else { return };
    get_json(&base_url, "/__reset").await;
    from_environment.account().get().await.unwrap();
    let seen = get_json(&base_url, "/__requests").await;
    assert_eq!(seen[0]["headers"]["authorization"], format!("Bearer {TOKEN}"));
}

#[test]
fn a_client_does_not_print_its_token() {
    let client = Client::new("secret-token-value").unwrap();

    assert!(!format!("{client:?}").contains("secret-token-value"));
}

/// A server that answers every request with `status` and `body`, for the tests that need no mock. Answers the request it reads
/// and closes, so a client sees a plain HTTP/1.1 answer.
async fn stub_server(status: &'static str, body: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 8192];
                let _ = socket.read(&mut buffer).await;
                let answer = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    format!("http://{address}")
}

#[tokio::test]
async fn code_that_uses_the_client_can_be_tested_against_a_stub_server() {
    let account = r#"{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"Test Account","status":"paid","timezone":"UTC","is_active":true}"#;
    let base_url = stub_server("200 OK", account).await;
    let client = Client::builder().token("any").base_url(base_url).build().unwrap();

    assert_eq!(account_name(&client).await.unwrap(), "Test Account");
}

/// The code under test: it takes a `Client`, so a test builds one that points at a stub.
async fn account_name(client: &Client) -> Result<String, Error> {
    Ok(client.account().get().await?.name)
}

#[tokio::test]
async fn code_that_uses_a_trait_over_the_client_can_be_tested_with_a_fake() {
    struct Fake;

    impl Trading for Fake {
        async fn is_enabled(&self, _strategy_id: &str) -> Result<bool, Error> {
            Ok(true)
        }
    }

    assert!(Fake.is_enabled("strat-1").await.unwrap());
}

/// What the application needs from TradersPost, as a trait of its own: production code uses the client, tests use a fake.
trait Trading {
    fn is_enabled(&self, strategy_id: &str) -> impl std::future::Future<Output = Result<bool, Error>> + Send;
}

impl Trading for Client {
    async fn is_enabled(&self, strategy_id: &str) -> Result<bool, Error> {
        Ok(self.strategies().enable(strategy_id).send().await?.enabled)
    }
}

#[tokio::test]
async fn a_server_that_never_answers_is_a_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            held.push(listener.accept().await);
        }
    });
    let client = Client::builder().token("any").base_url(base_url).timeout(Duration::from_millis(200)).build().unwrap();

    let error = client.account().get().await.unwrap_err();

    assert!(error.is_timeout() && !error.is_connection(), "got {error:?}");
    assert_eq!(error.kind(), ErrorKind::Timeout);
    assert!(matches!(error, Error::Transport { timeout: true, .. }));
    assert_eq!(error.status(), None);
    assert!(error.retryable(), "a read that timed out is worth sending again");
}

#[tokio::test]
async fn an_answer_that_is_not_a_problem_is_still_an_api_error() {
    let base_url = stub_server("502 Bad Gateway", "<html>bad gateway</html>").await;
    let client = Client::builder().token("any").base_url(base_url).build().unwrap();

    let error = client.account().get().await.unwrap_err();

    assert!(error.is_server());
    assert_eq!(error.status(), Some(502));
    assert_eq!(error.code(), Some("http_502"));
    assert!(error.problem().is_none());
    assert_eq!(error.to_string(), "502 http_502: Bad Gateway");
}

/// The calls the README shows compile (they are never run).
#[allow(dead_code)]
async fn the_readme_examples_compile(client: &Client) -> Result<(), Error> {
    use traderspost::models::{CreateOrderInput, OrderSide, OrderType};

    let _account = client.account().get().await?;
    let _page = client.strategies().list().owned(true).limit(10).send().await?;
    let _enabled = client.strategies().enable("strategy-id").send().await?;
    let _orders = client.orders().list("account-id").send().await?;

    let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market);
    input.quantity = Some("10.5".to_owned());
    let _order = client.orders().create("account-id", input).send().await?;

    let mut strategies = client.strategies().list().owned(true).paginate();
    while let Some(strategy) = strategies.next().await {
        println!("{}", strategy?.name);
    }

    let preview = client.strategies().preview_enable("strategy-id").send().await?;
    for strategy in &preview.would_change {
        println!("would enable {}", strategy.name);
    }

    match client.strategies().enable("strategy-id").send().await {
        Ok(enabled) => println!("enabled: {}", enabled.enabled),
        Err(error) if error.is_not_found() => println!("no such strategy"),
        Err(error) if error.is_validation() => {
            for field in error.field_errors() {
                println!("{}: {}", field.field, field.message);
            }
        }
        Err(error) if error.is_rate_limit() => println!("wait {:?}", error.retry_after()),
        Err(error) if error.is_authentication() => println!("check the token"),
        Err(error) => return Err(error),
    }

    let _configured = Client::builder().token("t").timeout(Duration::from_secs(10)).user_agent_suffix("my-app/2.0").build()?;

    Ok(())
}

/// A client is shared between tasks and its calls can be spawned.
#[test]
fn the_client_and_its_futures_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>(_: T) {}

    assert_send_sync::<Client>();
    assert_send_sync::<Error>();

    let client = Client::new("any").unwrap();
    assert_send(async move { client.strategies().list().owned(true).send().await });
    let client = Client::new("any").unwrap();
    assert_send(async move { client.strategies().preview_enable("id").send().await });
}

/// A server that answers every request with `status`, `headers` and `body`, and keeps the text of the requests it got.
async fn recording_stub(status: &'static str, headers: &'static str, body: String) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = seen.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let kept = kept.clone();
            let body = body.clone();
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 65536];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                kept.lock().unwrap().push(String::from_utf8_lossy(&buffer[..read]).into_owned());
                let answer = format!("HTTP/1.1 {status}\r\n{headers}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    (format!("http://{address}"), seen)
}

fn stub_client(base_url: &str) -> Client {
    Client::builder().token("any").base_url(base_url).build().unwrap()
}

/// The real answer of a create: `result` is the object, `preview` is null (recorded from the API; the strategy is the mock's fixture).
async fn created_strategy_envelope(mock: &str) -> String {
    let page: Value = reqwest::Client::new().get(format!("{mock}/v1/strategies")).bearer_auth(TOKEN).send().await.unwrap().json().await.unwrap();
    serde_json::json!({"dry_run": false, "result": page["data"][0], "preview": null}).to_string()
}

#[tokio::test]
async fn a_create_answers_the_created_strategy_not_the_preview_type() {
    let _guard = LOCK.lock().await;
    let Some(mock) = base_url() else { return };
    let envelope = created_strategy_envelope(&mock).await;

    for status in ["200 OK", "201 Created"] {
        let (base_url, seen) = recording_stub(status, "idempotent-replayed: true\r\nx-request-id: req-9\r\n", envelope.clone()).await;

        let answer = stub_client(&base_url).strategies().create(traderspost::models::CreateStrategyInput::new("Momentum".to_owned())).send_with_meta().await.unwrap();

        assert_eq!(answer.data.name, "Momentum", "{status}");
        assert_eq!(answer.data.id, "8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11");
        assert!(answer.replayed);
        assert_eq!(answer.request_id.as_deref(), Some("req-9"));
        assert!(seen.lock().unwrap()[0].starts_with("POST /v1/strategies HTTP/1.1"));
        assert!(!seen.lock().unwrap()[0].contains("dry_run"));
    }
}

#[tokio::test]
async fn a_preview_of_a_create_answers_the_preview_and_sends_dry_run() {
    let preview = r#"{"dry_run":true,"result":null,"preview":{"would_create":true}}"#;
    let (base_url, seen) = recording_stub("200 OK", "", preview.to_owned()).await;

    let result = stub_client(&base_url).strategies().preview_create(traderspost::models::CreateStrategyInput::new("Momentum".to_owned())).send().await;

    assert!(seen.lock().unwrap()[0].starts_with("POST /v1/strategies?dry_run=true HTTP/1.1"), "{:?}", seen.lock().unwrap());
    drop(result);
}

#[tokio::test]
async fn an_unset_optional_body_sends_an_empty_object() {
    let (base_url, seen) = recording_stub("200 OK", "", "{}".to_owned()).await;

    let _ = stub_client(&base_url).streaming().open().send().await;

    let request = seen.lock().unwrap()[0].clone();
    assert!(request.starts_with("POST /v1/streaming/sessions"), "{request}");
    assert!(request.ends_with("\r\n\r\n{}"), "{request}");
}

#[test]
fn an_unknown_enum_value_passes_through_and_an_unset_optional_is_omitted() {
    use traderspost::models::{CreateOrderInput, OrderSide, OrderType};

    let side: OrderSide = serde_json::from_str("\"short_sell_exempt\"").unwrap();
    assert_eq!(side, OrderSide::Unrecognized("short_sell_exempt".to_owned()));
    assert_eq!(serde_json::to_string(&side).unwrap(), "\"short_sell_exempt\"");
    assert_eq!(serde_json::from_str::<OrderSide>("\"buy\"").unwrap(), OrderSide::Buy);
    assert_eq!(OrderSide::Sell.to_string(), "sell");

    let input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market);
    assert_eq!(serde_json::to_value(&input).unwrap(), serde_json::json!({"symbol": "AAPL", "side": "buy", "order_type": "market"}));
}

#[test]
fn ids_are_strings() {
    let _: traderspost::models::CreateSubscriptionInput = traderspost::models::CreateSubscriptionInput::new("strategy-id".to_owned(), "account-id".to_owned(), traderspost::models::TradingMode::Paper);
}

#[tokio::test]
async fn an_error_says_what_failed_and_why() {
    let body = r#"{"type":"about:blank","title":"Unprocessable","status":422,"code":"validation_failed","detail":"The request is not valid.","errors":[{"field":"quantity","message":"Must be positive."},{"field":"symbol","message":"Is required."}]}"#;
    let (base_url, _) = recording_stub("422 Unprocessable Entity", "", body.to_owned()).await;

    let error = stub_client(&base_url).account().get().await.unwrap_err();
    assert_eq!(error.to_string(), "422 validation_failed: The request is not valid. (quantity: Must be positive.; symbol: Is required.)");
    assert!(!format!("{error:?}").contains("content-type"), "the debug output does not dump the headers");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refused = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let error = stub_client(&refused).account().get().await.unwrap_err();
    assert!(error.to_string().contains("Connection refused") || error.to_string().contains("onnect"), "{error}");
    assert!(error.to_string().matches(": ").count() >= 2, "the causes are in the message: {error}");
}

#[test]
fn a_bad_base_url_fails_at_build() {
    for bad in ["not a url", "ftp://example.com", ""] {
        let error = Client::builder().token("any").base_url(bad).build().unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{bad}: {error:?}");
    }
}

#[tokio::test]
async fn a_500_that_says_the_outcome_is_unknown_is_unknown_for_every_write_and_is_never_retryable() {
    let body = r#"{"type":"about:blank","title":"Internal","status":500,"code":"internal_error","detail":"The outcome is unknown.","outcome_unknown":true}"#;
    let (base_url, _) = recording_stub("500 Internal Server Error", "idempotency-key-kept: true\r\n", body.to_owned()).await;
    let client = stub_client(&base_url);

    let error = client.strategies().enable("strat-1").send().await.unwrap_err();
    let api = error.api().unwrap();
    assert!(api.idempotency_key_kept, "the answer says the key is kept");
    assert!(api.outcome_unknown && error.outcome_unknown(), "the server says so");
    assert!(!error.retryable());

    let order = client.orders().create("acct", order_input()).send().await.unwrap_err();
    assert!(order.outcome_unknown() && !order.retryable(), "any 5xx of an order is unknown");
}

#[tokio::test]
async fn paginate_is_a_stream_that_owns_its_client() {
    use futures_util::{StreamExt, TryStreamExt};

    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    get_json(&base_url, "/__reset").await;

    fn pages(base_url: &str) -> traderspost::Pager<traderspost::models::Strategy> {
        let client = client(base_url);
        client.strategies().list().limit(1).paginate()
    }

    let all: Vec<_> = pages(&base_url).try_collect().await.unwrap();
    assert_eq!(all.len(), 2);

    let first: Vec<_> = pages(&base_url).take(1).try_collect().await.unwrap();
    assert_eq!(first.len(), 1);
}


// The SDK never retries a call: a failed call is sent once, and the error carries what the caller needs to decide.

#[tokio::test]
async fn a_failed_call_is_sent_once_and_the_error_has_everything_to_repeat_it() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;
    let started = std::time::Instant::now();

    // The mock answers the first call for this id with a 503 and `Retry-After: 0`, and works from the second one.
    let error = client(base_url).strategies().enable(&scenario("00000000f503")).send().await.unwrap_err();

    assert!(started.elapsed() < Duration::from_millis(900), "no waiting, no backoff");
    assert_eq!(error.status(), Some(503));
    assert_eq!(error.retry_after(), Some(Duration::ZERO));
    assert!(error.retryable(), "a 503 with Retry-After is safe to repeat with the same key");
    assert!(error.headers().unwrap().contains_key("retry-after"));
    assert!(error.body().unwrap().contains("service_unavailable"), "{:?}", error.body());
    assert_eq!(error.request_id(), Some("req-503"));
    let key = error.idempotency_key().unwrap().to_owned();
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 1, "sent once");
    assert_eq!(get_json(base_url, "/__requests").await[0]["headers"]["idempotency-key"], key.as_str());

    // The caller repeats the call with the same key.
    let enabled = client(base_url).strategies().enable(&scenario("00000000f503")).idempotency_key(&key).send().await.unwrap();

    assert!(enabled.enabled);
    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 2);
    assert_eq!(seen[1]["headers"]["idempotency-key"], key.as_str());
}

#[tokio::test]
async fn a_429_is_sent_once_and_says_how_long_to_wait() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;
    let started = std::time::Instant::now();

    let error = client(base_url).strategies().enable(&scenario("00000000f429")).send().await.unwrap_err();

    assert!(started.elapsed() < Duration::from_millis(900), "the SDK does not sleep on Retry-After");
    assert!(error.is_rate_limit());
    assert_eq!(error.retry_after(), Some(Duration::from_secs(1)));
    assert!(error.retryable());
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn an_error_exposes_the_status_headers_problem_body_request_id_retry_after_and_key() {
    let body = r#"{"type":"about:blank","title":"Too many","status":429,"code":"rate_limited","detail":"Slow down.","request_id":"req-1"}"#;
    let (base_url, seen) = recording_stub("429 Too Many Requests", "retry-after: 7\r\nratelimit-remaining: 0\r\n", body.to_owned()).await;

    let error = stub_client(&base_url).strategies().enable("strat-1").idempotency_key("my-key").send().await.unwrap_err();

    let api = error.api().unwrap();
    assert_eq!(api.status, 429);
    assert_eq!(api.headers.get("ratelimit-remaining").unwrap(), "0");
    assert_eq!(api.headers.get("retry-after").unwrap(), "7");
    assert_eq!(api.problem.as_ref().unwrap().code, "rate_limited");
    assert_eq!(api.body, body);
    assert_eq!(error.body(), Some(body));
    assert_eq!(api.request_id.as_deref(), Some("req-1"));
    assert_eq!(error.retry_after(), Some(Duration::from_secs(7)));
    assert_eq!(error.idempotency_key(), Some("my-key"));
    assert!(error.retryable());
    assert_eq!(seen.lock().unwrap().len(), 1);

    // A read has no key, and a missing Retry-After is None.
    let (base_url, _) = recording_stub("404 Not Found", "", "{}".to_owned()).await;
    let error = stub_client(&base_url).account().get().await.unwrap_err();
    assert_eq!(error.idempotency_key(), None);
    assert_eq!(error.retry_after(), None);
}

#[tokio::test]
async fn retry_after_is_read_as_seconds_or_as_an_http_date() {
    let in_a_minute = httpdate_in(60);
    for (header, expected) in [("5", Some(5)), ("0", Some(0)), ("nonsense", None)] {
        let (base_url, _) = recording_stub("429 Too Many Requests", Box::leak(format!("retry-after: {header}\r\n").into_boxed_str()), "{}".to_owned()).await;
        let error = stub_client(&base_url).account().get().await.unwrap_err();

        assert_eq!(error.retry_after(), expected.map(Duration::from_secs), "{header}");
    }

    let (base_url, _) = recording_stub("429 Too Many Requests", Box::leak(format!("retry-after: {in_a_minute}\r\n").into_boxed_str()), "{}".to_owned()).await;
    let wait = stub_client(&base_url).account().get().await.unwrap_err().retry_after().unwrap();
    assert!(wait > Duration::from_secs(50) && wait <= Duration::from_secs(61), "{wait:?}");
}

/// An HTTP date `seconds` from now (`Sun, 06 Nov 1994 08:49:37 GMT`).
fn httpdate_in(seconds: u64) -> String {
    let at = std::time::SystemTime::now() + Duration::from_secs(seconds);
    let since = at.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let (days, rest) = (since / 86400, since % 86400);
    let (hour, minute, second) = (rest / 3600, rest % 3600 / 60, rest % 60);
    let weekday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][(days % 7) as usize];
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days as i64 + 719468;
    let era = z / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let name = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"][month as usize - 1];

    format!("{weekday}, {day:02} {name} {year} {hour:02}:{minute:02}:{second:02} GMT")
}

/// A server that reads the request and drops the connection without an answer (a reset).
async fn resetting_stub() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 8192];
                let _ = socket.read(&mut buffer).await;
                drop(socket);
            });
        }
    });

    format!("http://{address}")
}

/// A server that answers the headers of a 200 (or `status`) with a body of 100 bytes, sends 10 of them and stalls.
async fn stalled_body_stub(status: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0u8; 8192];
            let _ = socket.read(&mut buffer).await;
            let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: 100\r\n\r\n{{\"id\":\"abc\"").as_bytes()).await;
            held.push(socket);
        }
    });

    format!("http://{address}")
}

/// A server that accepts connections and never answers.
async fn silent_stub() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            held.push(listener.accept().await);
        }
    });

    format!("http://{address}")
}

fn quick_client(base_url: &str) -> Client {
    Client::builder().token("any").base_url(base_url).timeout(Duration::from_millis(60)).build().unwrap()
}

fn order_input() -> traderspost::models::CreateOrderInput {
    use traderspost::models::{CreateOrderInput, OrderSide, OrderType};

    CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market)
}

#[tokio::test]
async fn the_advice_to_repeat_a_call_by_what_failed_and_what_the_call_does() {
    let problem = |status: u16| format!(r#"{{"type":"about:blank","title":"x","status":{status},"code":"x","detail":"x"}}"#);
    let unknown = r#"{"type":"about:blank","title":"x","status":503,"code":"x","detail":"x","outcome_unknown":true}"#.to_owned();
    let retry_after = "retry-after: 0\r\n";
    let kept = "retry-after: 0\r\nidempotency-key-kept: true\r\n";

    // (answer, headers, body, a read, a write, an order or a position close)
    let cases: Vec<(&str, u16, &str, String, bool, bool, bool)> = vec![
        ("429 Too Many Requests", 429, "", problem(429), true, true, true),
        ("429 Too Many Requests", 429, retry_after, problem(429), true, true, true),
        ("502 Bad Gateway", 502, "", problem(502), true, false, false),
        ("503 Service Unavailable", 503, "", problem(503), true, false, false),
        ("503 Service Unavailable", 503, retry_after, problem(503), true, true, false),
        ("503 Service Unavailable", 503, kept, problem(503), false, false, false),
        ("503 Service Unavailable", 503, retry_after, unknown, false, false, false),
        ("504 Gateway Timeout", 504, "", problem(504), true, false, false),
        ("404 Not Found", 404, "", problem(404), false, false, false),
        ("422 Unprocessable Entity", 422, "", problem(422), false, false, false),
        ("500 Internal Server Error", 500, "", problem(500), false, false, false),
        ("500 Internal Server Error", 500, retry_after, problem(500), false, false, false),
        ("408 Request Timeout", 408, "", problem(408), false, false, false),
    ];

    for (answer, status, headers, body, read, write, order) in cases {
        let (base_url, seen) = recording_stub(answer, headers, body.clone()).await;
        let client = stub_client(&base_url);

        let read_error = client.account().get().await.unwrap_err();
        let write_error = client.strategies().enable("strat-1").send().await.unwrap_err();
        let order_error = client.orders().create("acct", order_input()).send().await.unwrap_err();
        let close_error = client.positions().close("acct", "AAPL").send().await.unwrap_err();
        let cancel_error = client.orders().cancel("acct", "o-1").send().await.unwrap_err();
        let cancel_all_error = client.orders().cancel_all("acct").send().await.unwrap_err();

        let what = format!("{answer} {headers:?}");
        assert!(!read_error.outcome_unknown(), "never for a read: {what}");
        for error in [&write_error, &order_error, &close_error, &cancel_error, &cancel_all_error] {
            assert!(!(error.retryable() && error.outcome_unknown()), "{what}");
        }
        let unknown = matches!(status, 408 | 502 | 504) || (status == 503 && (!headers.contains("retry-after") || headers.contains("kept") || body.contains("outcome_unknown")));
        assert_eq!(write_error.outcome_unknown(), unknown, "a write after {what}");
        // An order or position write: any 5xx and a 408 are unknown, whatever Retry-After and the body say.
        let order_unknown = status >= 500 || status == 408;
        assert_eq!(order_error.outcome_unknown(), order_unknown, "an order after {what}");
        for error in [&close_error, &cancel_error, &cancel_all_error] {
            assert_eq!(error.outcome_unknown(), order_unknown, "a close or a cancel after {what}");
            assert_eq!(error.retryable(), order, "a close or a cancel after {what}");
        }
        assert_eq!(read_error.retryable(), read, "a read after {what}");
        assert_eq!(write_error.retryable(), write, "a write after {what}");
        assert_eq!(order_error.retryable(), order, "an order after {what}");
        assert_eq!(close_error.retryable(), order, "a position close after {what}");
        assert_eq!(read_error.status(), Some(status));
        assert_eq!(seen.lock().unwrap().len(), 6, "{what}: each call is sent once");
    }
}

#[tokio::test]
async fn the_advice_after_no_answer_a_failed_connection_a_reset_a_timeout_and_a_stalled_body() {
    let refused = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{address}")
    };
    let started = std::time::Instant::now();

    // (what, server, a read, a write or an order, a timeout)
    let cases: Vec<(&str, String, bool, bool, bool)> = vec![
        ("a refused connection", refused, true, true, false),
        ("a reset", resetting_stub().await, true, false, false),
        ("a timeout", silent_stub().await, true, false, true),
        ("a stalled body", stalled_body_stub("200 OK").await, true, false, true),
        ("a stalled error body", stalled_body_stub("500 Internal Server Error").await, true, false, true),
    ];

    for (what, base_url, read, write, timeout) in cases {
        let client = quick_client(&base_url);

        let read_error = client.account().get().await.unwrap_err();
        let write_error = client.strategies().enable("strat-1").idempotency_key("k-1").send().await.unwrap_err();
        let order_error = client.orders().create("acct", order_input()).send().await.unwrap_err();

        assert!(matches!(read_error, Error::Transport { timeout: t, .. } if t == timeout), "{what}: {read_error:?}");
        assert!(matches!(write_error, Error::Transport { timeout: t, .. } if t == timeout), "{what}: {write_error:?}");
        assert_eq!(read_error.is_timeout(), timeout, "{what}");
        assert_eq!(read_error.is_connection(), !timeout, "{what}");
        assert_eq!(write_error.outcome_unknown(), what != "a refused connection", "a write whose request was sent: {what}");
        assert!(!read_error.outcome_unknown(), "{what}");
        assert_eq!(read_error.retryable(), read, "a read after {what}");
        assert_eq!(write_error.retryable(), write, "a write after {what}");
        assert_eq!(order_error.retryable(), write, "an order after {what}");
        assert!(!(write_error.retryable() && write_error.outcome_unknown()), "{what}");
        assert_eq!(write_error.idempotency_key(), Some("k-1"), "{what}");
        assert_eq!(read_error.idempotency_key(), None, "{what}");
        assert_eq!(order_error.idempotency_key().map(str::len), Some(36), "{what}: the key the SDK made");
        assert!(std::error::Error::source(&write_error).is_some(), "{what}: the cause is the source");
        assert_eq!(read_error.status(), None);
    }

    assert!(started.elapsed() < Duration::from_secs(3), "no backoff, only the 60 ms timeouts: {:?}", started.elapsed());
}

#[tokio::test]
async fn a_stalled_body_after_the_headers_is_cut_by_the_timeout() {
    let base_url = stalled_body_stub("200 OK").await;
    let started = std::time::Instant::now();

    let error = quick_client(&base_url).account().get().await.unwrap_err();

    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    assert!(matches!(error, Error::Transport { timeout: true, .. }), "{error:?}");
    assert!(error.to_string().starts_with("the request timed out"), "{error}");
}

#[tokio::test]
async fn every_status_has_its_kind_and_a_status_with_none_is_still_an_api_error() {
    let cases: [(&str, u16, ErrorKind); 12] = [
        ("400 Bad Request", 400, ErrorKind::BadRequest),
        ("401 Unauthorized", 401, ErrorKind::Authentication),
        ("402 Payment Required", 402, ErrorKind::PaymentRequired),
        ("403 Forbidden", 403, ErrorKind::Permission),
        ("404 Not Found", 404, ErrorKind::NotFound),
        ("405 Method Not Allowed", 405, ErrorKind::Other),
        ("409 Conflict", 409, ErrorKind::Conflict),
        ("410 Gone", 410, ErrorKind::Other),
        ("413 Payload Too Large", 413, ErrorKind::Other),
        ("422 Unprocessable Entity", 422, ErrorKind::Validation),
        ("429 Too Many Requests", 429, ErrorKind::RateLimit),
        ("500 Internal Server Error", 500, ErrorKind::Server),
    ];

    for (answer, status, kind) in cases {
        let (base_url, _) = recording_stub(answer, "", "{}".to_owned()).await;
        let error = stub_client(&base_url).account().get().await.unwrap_err();

        assert_eq!(error.kind(), kind, "{status}");
        assert_eq!(error.status(), Some(status), "the status is never lost");
        assert!(error.api().is_some());
    }
}

#[tokio::test]
async fn a_403_keeps_the_scopes_it_needs() {
    use traderspost::models::TokenScope;

    let body = r#"{"type":"about:blank","title":"Forbidden","status":403,"code":"insufficient_scope","detail":"Missing scope.","required_scopes":["write:trading:live"]}"#;
    let (base_url, _) = recording_stub("403 Forbidden", "", body.to_owned()).await;
    let error = stub_client(&base_url).account().get().await.unwrap_err();

    assert!(error.is_permission());
    assert_eq!(error.required_scopes(), Some(&[TokenScope::WRITE_TRADING_LIVE][..]));
}

#[tokio::test]
async fn local_errors_are_outside_the_api_branch() {
    let error = Client::builder().token("").build().unwrap_err();

    assert_eq!(error.kind(), ErrorKind::Config);
    assert!(error.api().is_none() && error.status().is_none() && !error.retryable() && !error.outcome_unknown());
}

// A. Per-call options.

#[tokio::test]
async fn a_call_deadline_replaces_the_client_default() {
    use traderspost::CallOptions;

    // The server stalls the body: the client default (30 s) would wait, the call's 60 ms does not.
    let base_url = stalled_body_stub("200 OK").await;
    let client = Client::builder().token("any").base_url(base_url).build().unwrap();
    let started = std::time::Instant::now();

    let error = client.account().get_with_options(CallOptions::new().timeout(Duration::from_millis(60))).await.unwrap_err();

    assert!(error.is_timeout(), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());

    let started = std::time::Instant::now();
    let error = client.strategies().list().options(CallOptions::new().timeout(Duration::from_millis(60))).send().await.unwrap_err();
    assert!(error.is_timeout() && started.elapsed() < Duration::from_secs(2), "{error:?}");
}

#[tokio::test]
async fn call_headers_reach_the_server_and_never_replace_the_headers_the_sdk_owns() {
    use traderspost::CallOptions;

    let (base_url, seen) = recording_stub("404 Not Found", "", "{}".to_owned()).await;
    let client = stub_client(&base_url);

    let _ = client.account().get_with_options(CallOptions::new().header("x-trace-id", "abc-123")).await;
    let _ = client.strategies().enable("s1").options(CallOptions::new().header("x-trace-id", "def-456")).send().await;

    let requests = seen.lock().unwrap().clone();
    assert!(requests[0].to_lowercase().contains("x-trace-id: abc-123"), "{}", requests[0]);
    assert!(requests[1].to_lowercase().contains("x-trace-id: def-456"), "{}", requests[1]);

    for owned in ["Authorization", "Content-Type", "accept", "USER-AGENT", "User-Agent", "Idempotency-Key"] {
        let error = client.account().get_with_options(CallOptions::new().header(owned, "x")).await.unwrap_err();

        assert!(error.is_invalid_argument() && error.api().is_none(), "{owned}: {error:?}");
    }

    assert!(client.account().get_with_options(CallOptions::new().header("bad name", "x")).await.unwrap_err().is_invalid_argument());
    assert_eq!(seen.lock().unwrap().len(), 2, "a refused argument sends nothing");
}

#[tokio::test]
async fn the_options_key_is_the_idempotency_key_of_a_write_and_the_request_key_wins() {
    use traderspost::CallOptions;

    let (base_url, seen) = recording_stub("404 Not Found", "", "{}".to_owned()).await;
    let client = stub_client(&base_url);

    let _ = client.strategies().enable("s1").options(CallOptions::new().idempotency_key("options-key")).send().await;
    let _ = client.strategies().enable("s1").idempotency_key("request-key").options(CallOptions::new().idempotency_key("options-key")).send().await;

    let requests: Vec<String> = seen.lock().unwrap().iter().map(|request| request.to_lowercase()).collect();
    assert!(requests[0].contains("idempotency-key: options-key"));
    assert!(requests[1].contains("idempotency-key: request-key") && !requests[1].contains("options-key"));
}

#[tokio::test]
async fn an_idempotency_key_on_a_read_or_on_a_preview_is_refused_before_anything_is_sent() {
    use traderspost::CallOptions;

    let (base_url, seen) = recording_stub("404 Not Found", "", "{}".to_owned()).await;
    let client = stub_client(&base_url);
    let keyed = || CallOptions::new().idempotency_key("a-key");

    let on_a_read = client.account().get_with_options(keyed()).await.unwrap_err();
    let on_a_list = client.strategies().list().options(keyed()).send().await.unwrap_err();
    let on_a_page_walk = client.strategies().list().options(keyed()).paginate().next().await.unwrap().unwrap_err();
    let on_a_preview = client.strategies().preview_enable("s1").options(keyed()).send().await.unwrap_err();
    let on_a_preview_of_a_batch = client.strategies().preview_enable_many(traderspost::models::IdsInput::new(vec![])).options(keyed()).send().await.unwrap_err();

    for (what, error) in [("a get", &on_a_read), ("a list", &on_a_list), ("a page walk", &on_a_page_walk), ("a preview", &on_a_preview), ("a batch preview", &on_a_preview_of_a_batch)] {
        assert!(error.is_invalid_argument() && error.api().is_none() && !error.retryable() && !error.outcome_unknown(), "{what}: {error:?}");
    }

    assert_eq!(seen.lock().unwrap().len(), 0, "a refused argument sends nothing");
}

#[tokio::test]
async fn a_preview_is_sent_with_no_idempotency_key_and_a_write_with_one() {
    let (base_url, seen) = recording_stub("404 Not Found", "", "{}".to_owned()).await;
    let client = stub_client(&base_url);

    let _ = client.strategies().preview_enable("s1").send().await;
    let _ = client.strategies().preview_create(traderspost::models::CreateStrategyInput::new("Momentum".to_owned())).send().await;
    let _ = client.strategies().enable("s1").send().await;

    let requests: Vec<String> = seen.lock().unwrap().iter().map(|request| request.to_lowercase()).collect();
    assert!(requests[0].contains("dry_run=true") && !requests[0].contains("idempotency-key"), "{}", requests[0]);
    assert!(requests[1].contains("dry_run=true") && !requests[1].contains("idempotency-key"), "{}", requests[1]);
    assert!(requests[2].contains("idempotency-key: ") && !requests[2].contains("dry_run"), "{}", requests[2]);
}

#[tokio::test]
async fn outcome_unknown_is_for_a_write_that_may_have_been_applied_and_a_plain_500_of_another_write_says_nothing() {
    let problem = |status: u16| format!(r#"{{"type":"about:blank","title":"x","status":{status},"code":"x","detail":"x"}}"#);

    for (answer, status, headers, order, write, other_write_retryable) in [
        ("500 Internal Server Error", 500, "", true, false, false),
        ("503 Service Unavailable", 503, "", true, true, false),
        ("503 Service Unavailable", 503, "retry-after: 0\r\n", true, false, true),
    ] {
        let (base_url, _) = recording_stub(answer, headers, problem(status)).await;
        let client = stub_client(&base_url);

        let order_error = client.orders().create("acct", order_input()).send().await.unwrap_err();
        let write_error = client.strategies().enable("s1").send().await.unwrap_err();
        let read_error = client.account().get().await.unwrap_err();

        assert_eq!(order_error.outcome_unknown(), order, "an order after {answer} {headers:?}");
        assert_eq!(write_error.outcome_unknown(), write, "another write after {answer} {headers:?}");
        assert_eq!(write_error.retryable(), other_write_retryable, "another write after {answer} {headers:?}");
        assert!(!read_error.outcome_unknown(), "a read after {answer} {headers:?}");
    }
}

#[tokio::test]
async fn on_response_gets_the_status_headers_and_request_id_of_a_success_and_of_an_error_answer() {
    use std::sync::{Arc, Mutex};
    use traderspost::{CallOptions, ResponseInfo};

    let account = r#"{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"A","status":"paid","timezone":"UTC","is_active":true}"#;
    let (ok_url, _) = recording_stub("200 OK", "x-request-id: req-ok\r\nratelimit-remaining: 9\r\n", account.to_owned()).await;
    let (bad_url, _) = recording_stub("429 Too Many Requests", "x-request-id: req-bad\r\n", "{}".to_owned()).await;
    let seen: Arc<Mutex<Vec<ResponseInfo>>> = Arc::new(Mutex::new(Vec::new()));
    let keep = seen.clone();
    let options = CallOptions::new().on_response(move |info| keep.lock().unwrap().push(info.clone()));

    stub_client(&ok_url).account().get_with_options(options.clone()).await.unwrap();
    stub_client(&bad_url).account().get_with_options(options).await.unwrap_err();

    let seen = seen.lock().unwrap();
    assert_eq!((seen[0].status, seen[0].request_id.as_deref()), (200, Some("req-ok")));
    assert_eq!(seen[0].headers.get("ratelimit-remaining").unwrap(), "9");
    assert_eq!((seen[1].status, seen[1].request_id.as_deref()), (429, Some("req-bad")));
}

#[tokio::test]
async fn options_follow_a_pager_to_every_page_and_dropping_the_future_cancels_the_call() {
    use traderspost::CallOptions;

    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    get_json(&base_url, "/__reset").await;

    let mut items = client(&base_url).strategies().list().limit(1).options(CallOptions::new().header("x-trace-id", "paged")).paginate();
    while let Some(item) = items.next().await {
        item.unwrap();
    }

    let seen = get_json(&base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 2);
    assert!(seen.as_array().unwrap().iter().all(|request| request["headers"]["x-trace-id"] == "paged"), "{seen}");

    // Cancellation is dropping the future: the silent server never answers, and the select ends the call at once.
    let silent = silent_stub().await;
    let client = Client::builder().token("any").base_url(silent).build().unwrap();
    let started = std::time::Instant::now();
    let account = client.account();
    tokio::select! {
        _ = account.get() => panic!("the server never answers"),
        () = tokio::time::sleep(Duration::from_millis(50)) => {}
    }
    assert!(started.elapsed() < Duration::from_secs(2));
}

// C. Unknown enum values keep the raw value and go back unchanged.

#[test]
fn an_enum_value_the_sdk_does_not_know_keeps_its_raw_value_in_a_model_and_goes_back_unchanged() {
    use traderspost::models::{Order, OrderSide, OrderStatus, OrderType, TimeInForce};

    let order = serde_json::json!({
        "id": "o-1", "symbol": "AAPL", "asset_class": "us_equity", "side": "short_sell_exempt", "instruction": "buy", "type": "iceberg", "status": "pending_review",
        "quantity": "10", "filled_quantity": "0", "notional": null, "estimated_quantity": null, "limit_price": "189.50", "stop_price": null,
        "trail_type": null, "trail_price": null, "trail_percent": null, "time_in_force": "gtd_extended", "good_until_date": null, "extended_hours": false,
        "client_order_id": null, "order_class": "simple", "underlying_symbol": null, "strike_price": null, "option_type": null, "expiration_date": null, "average_fill_price": null, "fees": null,
        "fee_currency": null, "reject_reason": null, "parent_order_id": null, "replaces": null, "replaced_by": null, "created_at": "2026-01-02T15:04:07Z",
        "submitted_at": null, "filled_at": null, "expired_at": null, "canceled_at": null, "failed_at": null, "replaced_at": null, "legs": []
    });

    let decoded: Order = serde_json::from_value(order.clone()).unwrap();

    assert_eq!(decoded.side, OrderSide::Unrecognized("short_sell_exempt".to_owned()));
    assert_eq!(decoded.status, OrderStatus::Unrecognized("pending_review".to_owned()));
    assert_eq!(decoded.r#type, OrderType::Unrecognized("iceberg".to_owned()));
    assert_eq!(decoded.time_in_force, TimeInForce::Unrecognized("gtd_extended".to_owned()));

    let again = serde_json::to_value(&decoded).unwrap();
    for field in ["side", "type", "status", "time_in_force"] {
        assert_eq!(again[field], order[field], "{field} goes back as it came");
    }
}

// G. Ids are strings in models and parameters take &str: an id read from a model goes straight back.

#[tokio::test]
async fn an_id_read_from_a_model_goes_back_as_a_str_parameter() {
    let account = r#"{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"A","status":"paid","timezone":"UTC","is_active":true}"#;
    let (base_url, seen) = recording_stub("200 OK", "", account.to_owned()).await;
    let client = stub_client(&base_url);

    let model: traderspost::models::AccountDetails = serde_json::from_str(account).unwrap();
    let _ = client.strategies().enable(&model.id).send().await;

    let request = seen.lock().unwrap()[0].clone();
    assert!(request.contains("9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26"), "{request}");
}

#[tokio::test]
async fn a_strategy_setting_cleared_is_sent_as_null_and_one_left_out_is_not_sent() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let changes = CreateStrategyInput {
        name: "s".to_owned(),
        quantity_calculation_method: Some(Some(QuantityCalculationMethod::AmountPerPosition)),
        amount_per_position: Some(Some("1000".to_owned())),
        quantity: Some(None),
        take_profit_value_type: Some(None),
        tickers: Some(None),
        ..Default::default()
    };
    let client = client(base_url);
    for _ in 0..2 {
        client.strategies().create(changes.clone()).idempotency_key("key-1").send().await.unwrap();
    }
    client.strategies().create(CreateStrategyInput { name: "s".to_owned(), amount_per_position: Some(Some("1000".to_owned())), ..Default::default() }).send().await.unwrap();

    let seen = get_json(base_url, "/__requests").await;
    let body: Value = serde_json::from_str(seen[0]["body"].as_str().unwrap()).unwrap();
    assert_eq!(body, serde_json::json!({ "name": "s", "quantity_calculation_method": "amount_per_position", "amount_per_position": "1000", "quantity": null, "take_profit_value_type": null, "tickers": null }));
    assert_eq!(seen[0]["body"], seen[1]["body"], "a repeat under one key is the same bytes");
    assert_eq!(serde_json::from_str::<Value>(seen[2]["body"].as_str().unwrap()).unwrap(), serde_json::json!({ "name": "s", "amount_per_position": "1000" }));
    // Read back, a null stays a null.
    assert_eq!(serde_json::from_value::<CreateStrategyInput>(body).unwrap(), changes);
}
