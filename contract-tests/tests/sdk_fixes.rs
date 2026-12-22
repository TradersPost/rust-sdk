//! A token provider, the outcome the server declares, a refused subscription and the padding of the model enums. No mock is needed:
//! each test has its own one-answer server or the fake gateway.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use traderspost::oauth::Scope;
use traderspost::streaming::testing::FakeGateway;
use traderspost::streaming::{Endpoint, Event, Message, StreamError, Subscription};
use traderspost::{Client, Error, ErrorKind};

/// Answers every request with `status` and `body`, and keeps the head of each request.
async fn server(status: u16, body: String) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = seen.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else { return };
            let mut buffer = vec![0u8; 16384];
            let read = socket.read(&mut buffer).await.unwrap_or(0);
            kept.lock().unwrap().push(String::from_utf8_lossy(&buffer[..read]).to_lowercase());
            let answer = format!("HTTP/1.1 {status} X\r\ncontent-type: application/problem+json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            let _ = socket.write_all(answer.as_bytes()).await;
        }
    });

    (url, seen)
}

fn problem(status: u16) -> String {
    json!({ "type": "about:blank", "title": "t", "status": status, "code": "order_modify_failed", "outcome_unknown": true }).to_string()
}

#[tokio::test]
async fn a_token_provider_is_asked_before_every_request() {
    let (url, seen) = server(404, problem(404)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let client = Client::builder()
        .base_url(url)
        .token_provider(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok::<_, std::io::Error>(format!("secret-{n}")) }
        })
        .build()
        .unwrap();

    let _ = client.account().get().await;
    let _ = client.account().get().await;

    let seen = seen.lock().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(seen[0].contains("authorization: bearer secret-1") && seen[1].contains("authorization: bearer secret-2"), "{seen:?}");
    assert!(!format!("{client:?}").contains("secret-"));
}

#[tokio::test]
async fn a_write_answered_idempotency_in_progress_has_an_unknown_outcome_and_names_its_key() {
    let in_progress = json!({ "type": "about:blank", "title": "t", "status": 409, "code": "idempotency_in_progress" }).to_string();
    let (url, _) = server(409, in_progress).await;
    let client = Client::builder().token("t").base_url(url).build().unwrap();

    let write = client.strategies().enable("s").idempotency_key("key-123").send().await.unwrap_err();

    assert!(write.outcome_unknown() && !write.retryable(), "{write:?}");
    assert_eq!(write.idempotency_key(), Some("key-123"));
    assert!(!client.strategies().preview_enable("s").send().await.unwrap_err().outcome_unknown());
    assert!(!client.strategies().get("s").await.unwrap_err().outcome_unknown());

    let (url, _) = server(409, json!({ "type": "about:blank", "title": "t", "status": 409, "code": "conflict" }).to_string()).await;
    let conflict = Client::builder().token("t").base_url(url).build().unwrap().strategies().enable("s").send().await.unwrap_err();

    assert!(!conflict.outcome_unknown(), "{conflict:?}");
}

#[tokio::test]
async fn a_provider_that_fails_or_answers_nothing_fails_the_write_before_anything_is_sent() {
    let (url, seen) = server(200, "{}".to_owned()).await;

    for token in [Err("the store is locked"), Ok("  "), Ok("secret\u{1}value"), Ok("secret\tvalue"), Ok("secret\u{7f}value")] {
        let client = Client::builder().base_url(&url).token_provider(move || async move { token.map(str::to_owned).map_err(std::io::Error::other) }).build().unwrap();
        let error = client.strategies().enable("s").send().await.unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Config, "{error:?}");
        assert!(!error.outcome_unknown() && !error.retryable(), "{error:?}");
        assert!(!format!("{error} {error:?}").contains("secret"), "{error:?}");

        if token.is_err() {
            assert!(std::error::Error::source(&error).is_some_and(|source| source.to_string().contains("the store is locked")), "{error:?}");
        }
    }

    assert!(seen.lock().unwrap().is_empty(), "nothing was sent");
}

#[test]
fn exactly_one_of_a_token_and_a_provider() {
    let both = Client::builder().token("t").token_provider(|| async { Ok::<_, std::io::Error>("t".to_owned()) }).build();
    assert!(matches!(both, Err(Error::Config(_))), "{both:?}");
    assert!(!format!("{:?}", Client::builder().token("secret-token")).contains("secret-token"));
}

#[tokio::test]
async fn a_write_the_server_calls_unknown_is_unknown_on_any_status_and_a_preview_never_is() {
    for status in [409, 422, 429, 500, 503] {
        let (url, _) = server(status, problem(status)).await;
        let client = Client::builder().token("t").base_url(url).build().unwrap();

        let error = client.strategies().enable("s").send().await.unwrap_err();
        assert!(error.outcome_unknown() && !error.retryable(), "{status}: {error:?}");
        let error = client.strategies().preview_enable("s").send().await.unwrap_err();
        assert!(!error.outcome_unknown(), "{status} preview: {error:?}");
        let error = client.account().get().await.unwrap_err();
        assert!(!error.outcome_unknown(), "{status} read: {error:?}");
    }
}

async fn next_error(handle: &mut traderspost::streaming::StreamHandle) -> Option<StreamError> {
    loop {
        match tokio::time::timeout(Duration::from_secs(5), handle.next()).await {
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(error))) => return Some(error),
            _ => return None,
        }
    }
}

fn refusal(id: &serde_json::Value) -> serde_json::Value {
    json!({ "type": "error", "ts": "2026-01-02T15:04:07Z", "id": id, "code": "validation_failed", "message": "None of the symbols is valid." })
}

#[tokio::test(start_paused = true)]
async fn a_refused_subscription_with_no_other_ends_the_stream_after_the_message() {
    let client = Client::builder().token("t").build().unwrap();
    let gateway = FakeGateway::new();
    let mut handle = gateway.apply(client.stream(Endpoint::Market)).subscribe(Subscription::quotes(["$$$"])).connect().unwrap();
    let mut peer = gateway.peer().await;
    peer.hello();
    let subscribe = peer.command("subscribe").await;
    peer.send(&refusal(&subscribe["id"]));

    assert!(matches!(handle.next().await, Some(Ok(Event::Message(Message::Hello(_))))));
    assert!(matches!(handle.next().await, Some(Ok(Event::Message(Message::Error(_))))));
    let error = handle.next().await.unwrap().unwrap_err();
    let StreamError::SubscriptionRefused { id, code, .. } = &error else { panic!("{error:?}") };
    assert_eq!((id.as_str(), code.as_str()), (subscribe["id"].as_str().unwrap(), "validation_failed"));
    assert!(handle.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_refused_subscription_beside_a_live_or_pending_one_is_a_message() {
    let client = Client::builder().token("t").build().unwrap();
    let gateway = FakeGateway::new();
    let mut handle = gateway.apply(client.stream(Endpoint::Market)).subscribe(Subscription::quotes(["$$$"])).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();
    let mut peer = gateway.peer().await;
    peer.hello();
    let bad = peer.command("subscribe").await;
    let good = peer.command("subscribe").await;
    peer.send(&refusal(&bad["id"]));

    assert!(next_error(&mut handle).await.is_none(), "one is pending");
    peer.send(&refusal(&good["id"]));
    assert!(matches!(next_error(&mut handle).await, Some(StreamError::SubscriptionRefused { .. })));
}

fn no_token() -> Error {
    Error::TokenProvider { message: "the token provider failed".to_owned(), source: None }
}

#[tokio::test(start_paused = true)]
async fn a_provider_failure_is_retried_on_a_reconnect_and_a_renewal() {
    let client = Client::builder().token("t").build().unwrap();
    let gateway = FakeGateway::new();
    let mut handle = gateway
        .apply(client.stream(Endpoint::Market))
        .subscribe(Subscription::quotes(["AAPL"]))
        .ping_interval(Duration::from_secs(100_000))
        .silence_timeout(Duration::from_secs(1_000_000))
        .connect()
        .unwrap();
    let (told, mut causes) = tokio::sync::mpsc::unbounded_channel();
    let reader = tokio::spawn(async move {
        while let Some(event) = handle.next().await {
            if let Event::Reconnecting { error: Some(error), .. } = event.expect("the stream goes on") {
                told.send(error.to_string()).unwrap();
            }
        }
    });

    let peer = gateway.peer().await;
    peer.hello();
    tokio::time::sleep(Duration::from_secs(1)).await;
    gateway.fail_next_session(no_token());
    peer.close(1001);
    let mut peer = gateway.peer().await;
    gateway.fail_next_session(no_token());
    peer.hello();
    peer.command("reauthorize").await;
    assert_eq!(gateway.sessions_opened(), 3, "one for each connection and one for the renewal that worked");
    assert_eq!(causes.recv().await.unwrap(), "the token provider failed", "the reconnect notice carries the provider's error");
    reader.abort();
}

#[tokio::test]
async fn a_provider_failure_ends_a_stream_that_never_connected() {
    let client = Client::builder().base_url("http://127.0.0.1:9").token_provider(|| async { Err::<String, _>(std::io::Error::other("signed out")) }).build().unwrap();
    let mut handle = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();

    assert!(matches!(handle.next().await, Some(Err(StreamError::Session(Error::TokenProvider { .. })))));
}

#[test]
fn the_model_enums_honor_width_and_alignment() {
    assert_eq!(format!("{:6}|", traderspost::models::OrderSide::Buy), "buy   |");
    assert_eq!(format!("{:>6}|", traderspost::models::OrderSide::Unrecognized("x".to_owned())), "     x|");
    assert_eq!(format!("{:14}|", Scope::ReadAccount), "read:account  |");
}

#[test]
fn an_unset_member_of_an_order_is_left_out_of_the_body() {
    use traderspost::models::{CreateOrderInput, ModifyOrderInput, OrderSide, OrderType};

    let order = serde_json::to_string(&CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market)).unwrap();
    let change = serde_json::to_string(&ModifyOrderInput::new()).unwrap();

    assert!(!order.contains("null") && change == "{}", "{order} {change}");
}
