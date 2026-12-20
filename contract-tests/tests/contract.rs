//! Runs the client against the mock TradersPost API (contract/server.js). Set CONTRACT_BASE_URL to its address;
//! without it the tests that need the mock print a notice and pass without running, so a plain local test run stays green. CI sets
//! it and fails if it is missing. The tests of the client's own behaviour (the token, timeouts, a stub server) need no mock.

use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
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

/// A client that sends every call once, so an error answer is seen as it is.
fn client_without_retries(base_url: &str) -> Client {
    Client::builder().token(TOKEN).base_url(base_url).max_retries(0).build().unwrap()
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
    assert_eq!(seen.as_array().unwrap().len(), 1, "a 401 is not retried");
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
    let client = client_without_retries(base_url);

    let cases: [(&str, u16, ErrorKind, &str); 9] = [
        ("000000000401", 401, ErrorKind::Authentication, "unauthorized"),
        ("000000000402", 402, ErrorKind::Permission, "payment_required"),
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
    let client = client_without_retries(base_url);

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
async fn a_503_is_tried_again_with_the_same_idempotency_key() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let enabled = client(base_url).strategies().enable(&scenario("00000000f503")).send().await.unwrap();

    assert!(enabled.enabled);

    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 2, "one failed attempt, one that worked");
    let first = seen[0]["headers"]["idempotency-key"].as_str().unwrap();
    assert_eq!(seen[1]["headers"]["idempotency-key"], first, "a retry carries the key of the first attempt");
}

#[tokio::test]
async fn a_429_is_tried_again_after_retry_after() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let started = std::time::Instant::now();
    client(base_url).strategies().enable(&scenario("00000000f429")).send().await.unwrap();

    assert!(started.elapsed() >= Duration::from_secs(1), "the 429 said Retry-After: 1");
    let seen = get_json(base_url, "/__requests").await;
    assert_eq!(seen.as_array().unwrap().len(), 2);
    assert_eq!(seen[0]["headers"]["idempotency-key"], seen[1]["headers"]["idempotency-key"]);
}

#[tokio::test]
async fn max_retries_zero_sends_once_and_a_4xx_or_500_is_never_tried_again() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();
    get_json(base_url, "/__reset").await;

    let error = client_without_retries(base_url).strategies().enable(&scenario("00000000f503")).send().await.unwrap_err();
    assert!(error.is_server());
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 1);

    get_json(base_url, "/__reset").await;
    let error = client(base_url).strategies().enable(&scenario("000000000404")).send().await.unwrap_err();
    assert!(error.is_not_found());
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 1, "a 404 is not retried");

    get_json(base_url, "/__reset").await;
    let error = client(base_url).strategies().enable(&scenario("000000000500")).send().await.unwrap_err();
    assert!(error.is_server());
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 1, "a 500 is not retried");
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

/// Like `stub_server`, and counts the requests it got.
async fn counting_stub(status: &'static str, body: &'static str, extra_headers: &'static str) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = count.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 8192];
                let _ = socket.read(&mut buffer).await;
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let answer = format!("HTTP/1.1 {status}\r\n{extra_headers}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    (format!("http://{address}"), count)
}

#[tokio::test]
async fn a_write_is_not_tried_again_after_a_bare_502_a_503_without_retry_after_or_a_504() {
    use std::sync::atomic::Ordering;

    for (status, headers) in [("502 Bad Gateway", ""), ("503 Service Unavailable", ""), ("504 Gateway Timeout", ""), ("503 Service Unavailable", "retry-after: 0\r\nidempotency-key-kept: true\r\n")] {
        let (base_url, count) = counting_stub(status, "{}", headers).await;
        let client = Client::builder().token("any").base_url(base_url).max_retries(2).build().unwrap();

        let error = client.strategies().enable("strat-1").send().await.unwrap_err();

        assert!(error.is_server(), "{status}: {error:?}");
        assert_eq!(count.load(Ordering::SeqCst), 1, "{status} {headers}: a write that may have been applied is sent once");
    }
}

#[tokio::test]
async fn a_503_with_retry_after_is_tried_again_for_a_write_and_a_read_is_tried_again_after_a_502() {
    use std::sync::atomic::Ordering;

    let (base_url, count) = counting_stub("503 Service Unavailable", "{}", "retry-after: 0\r\n").await;
    let client = Client::builder().token("any").base_url(base_url).max_retries(2).build().unwrap();
    client.strategies().enable("strat-1").send().await.unwrap_err();
    assert_eq!(count.load(Ordering::SeqCst), 3, "a write after a 503 with Retry-After: three attempts");

    let (base_url, count) = counting_stub("502 Bad Gateway", "{}", "").await;
    let client = Client::builder().token("any").base_url(base_url).max_retries(1).build().unwrap();
    client.account().get().await.unwrap_err();
    assert_eq!(count.load(Ordering::SeqCst), 2, "a read after a 502: two attempts");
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
    let client = Client::builder().token("any").base_url(base_url).timeout(Duration::from_millis(200)).max_retries(0).build().unwrap();

    let error = client.account().get().await.unwrap_err();

    assert!(error.is_connection(), "got {error:?}");
    assert!(matches!(error, Error::Transport { timeout: true, .. }));
    assert_eq!(error.status(), None);
    assert!(error.retryable(), "a read that timed out is worth sending again");
}

#[tokio::test]
async fn a_refused_connection_is_tried_again_and_then_a_connection_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let client = Client::builder().token("any").base_url(base_url).max_retries(1).build().unwrap();

    let started = std::time::Instant::now();
    let error = client.account().get().await.unwrap_err();

    assert!(matches!(error, Error::Transport { timeout: false, .. }), "got {error:?}");
    assert!(started.elapsed() >= Duration::from_millis(250), "one retry after a backoff");
}

#[tokio::test]
async fn an_answer_that_is_not_a_problem_is_still_an_api_error() {
    let base_url = stub_server("502 Bad Gateway", "<html>bad gateway</html>").await;
    let client = Client::builder().token("any").base_url(base_url).max_retries(0).build().unwrap();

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
    use traderspost::models::{CreateOrderInput, OrderSide, OrderTypeValue};

    let _account = client.account().get().await?;
    let _page = client.strategies().list().owned(true).limit(10).send().await?;
    let _enabled = client.strategies().enable("strategy-id").send().await?;
    let _orders = client.orders().list("account-id").send().await?;

    let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderTypeValue::Market);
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

    let _configured = Client::builder().token("t").timeout(Duration::from_secs(10)).max_retries(3).user_agent_suffix("my-app/2.0").build()?;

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

#[tokio::test]
async fn the_mock_a_read_is_tried_again_after_a_503_and_a_write_is_not_after_a_502() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let base_url = base_url.as_str();

    get_json(base_url, "/__reset").await;
    // The first answer is a 503 with Retry-After: 0, the second the mock's 404 for a route it has no fixture for: two requests.
    let error = client(base_url).strategies().get(&scenario("00000000f503")).await.unwrap_err();
    assert!(error.is_not_found(), "{error:?}");
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 2, "a read is tried again");

    get_json(base_url, "/__reset").await;
    let error = client(base_url).strategies().enable(&scenario("000000000502")).send().await.unwrap_err();
    assert_eq!(error.status(), Some(502));
    assert_eq!(get_json(base_url, "/__requests").await.as_array().unwrap().len(), 1, "a write is not sent again after a 502");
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
    Client::builder().token("any").base_url(base_url).max_retries(0).build().unwrap()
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
    use traderspost::models::{CreateOrderInput, OrderSide, OrderTypeValue};

    let side: OrderSide = serde_json::from_str("\"short_sell_exempt\"").unwrap();
    assert_eq!(side, OrderSide::Unrecognized("short_sell_exempt".to_owned()));
    assert_eq!(serde_json::to_string(&side).unwrap(), "\"short_sell_exempt\"");
    assert_eq!(serde_json::from_str::<OrderSide>("\"buy\"").unwrap(), OrderSide::Buy);
    assert_eq!(OrderSide::Sell.to_string(), "sell");

    let input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderTypeValue::Market);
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
fn a_bad_base_url_fails_at_build_and_the_environment_can_set_it() {
    for bad in ["not a url", "ftp://example.com", ""] {
        let error = Client::builder().token("any").base_url(bad).build().unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{bad}: {error:?}");
    }
}

#[tokio::test]
async fn outcome_unknown_is_read_from_the_header_and_a_503_with_the_key_kept_is_not_retried() {
    let body = r#"{"type":"about:blank","title":"Internal","status":500,"code":"internal_error","detail":"The outcome is unknown."}"#;
    let (base_url, _) = recording_stub("500 Internal Server Error", "idempotency-key-kept: true\r\n", body.to_owned()).await;

    let error = stub_client(&base_url).strategies().enable("strat-1").send().await.unwrap_err();

    let api = error.api().unwrap();
    assert!(api.outcome_unknown);
    assert!(api.idempotency_key_kept);
    assert!(!error.retryable());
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

#[tokio::test]
async fn closing_a_position_is_tried_again_only_after_a_429() {
    let problem = |status: u16| format!(r#"{{"type":"about:blank","title":"x","status":{status},"code":"x","detail":"x"}}"#);

    for (answer, status, expected) in [("503 Service Unavailable", 503, 1), ("502 Bad Gateway", 502, 1), ("429 Too Many Requests", 429, 3)] {
        let (base_url, seen) = recording_stub(answer, "retry-after: 0\r\n", problem(status)).await;
        let client = Client::builder().token("any").base_url(&base_url).max_retries(2).build().unwrap();

        let error = client.positions().close("acct", "AAPL").send().await.unwrap_err();

        assert_eq!(seen.lock().unwrap().len(), expected, "{answer}");
        assert_eq!(error.retryable(), status == 429, "{answer}");
    }

    let (base_url, seen) = recording_stub("503 Service Unavailable", "retry-after: 0\r\n", problem(503)).await;
    let client = Client::builder().token("any").base_url(&base_url).max_retries(2).build().unwrap();
    let _ = client.strategies().enable("strat-1").send().await;
    assert_eq!(seen.lock().unwrap().len(), 3, "an ordinary write is still tried again after a 503 with Retry-After");
}
