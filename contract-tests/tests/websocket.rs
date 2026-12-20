//! The default connector against a real WebSocket server on localhost: the handshake, the subprotocol, the bearer ticket, and a close code.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;
use traderspost::streaming::{Endpoint, Event, Message as Incoming, SessionSource, StreamError, Subscription, Ticket};
use traderspost::{Client, Error};

struct Local(String);

#[async_trait]
impl SessionSource for Local {
    async fn open(&self, _endpoint: Endpoint) -> Result<Ticket, Error> {
        Ok(Ticket { url: self.0.clone(), ticket: "the-ticket".to_owned(), subprotocol: "traderspost.v1".to_owned() })
    }
}

fn client() -> Client {
    Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap()
}

fn hello() -> String {
    json!({
        "type": "hello", "ts": "2026-01-02T15:04:06Z", "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": "2026-01-02T15:19:06Z",
        "heartbeat_interval_ms": 25000, "limits": { "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 }, "accounts": [], "sources": []
    })
    .to_string()
}

#[tokio::test]
async fn it_sends_the_ticket_and_the_subprotocol_and_reads_the_close_code() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream/market", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();

    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let callback = move |request: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
            let header = |name: &str| request.headers().get(name).and_then(|value| value.to_str().ok()).unwrap_or_default().to_owned();
            recorded.lock().unwrap().push((header("authorization"), header("sec-websocket-protocol")));
            response.headers_mut().insert("Sec-WebSocket-Protocol", "traderspost.v1".parse().unwrap());

            Ok(response)
        };
        let mut socket = tokio_tungstenite::accept_hdr_async(socket, callback).await.unwrap();

        socket.send(Message::text(hello())).await.unwrap();
        let Some(Ok(Message::Text(command))) = socket.next().await else { panic!("a subscribe") };
        let command: Value = serde_json::from_str(command.as_str()).unwrap();
        socket.send(Message::Close(Some(CloseFrame { code: CloseCode::from(4403), reason: "".into() }))).await.unwrap();

        command
    });

    let mut stream = client().stream(Endpoint::Market).session_source(Local(url)).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();

    let first = stream.next().await.unwrap().unwrap();
    assert!(matches!(first, Event::Message(Incoming::Hello(_))), "{first:?}");
    assert!(matches!(stream.next().await, Some(Err(StreamError::AccessRemoved))));
    assert!(stream.next().await.is_none());

    let command = server.await.unwrap();
    assert_eq!(command["op"], "subscribe");
    assert_eq!(command["symbols"], json!(["AAPL"]));
    assert_eq!(*seen.lock().unwrap(), vec![("Bearer the-ticket".to_owned(), "traderspost.v1".to_owned())]);
}

#[tokio::test]
async fn a_server_that_does_not_echo_the_subprotocol_is_not_connected_to() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream/market", listener.local_addr().unwrap());

    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = tokio_tungstenite::accept_async(socket).await;
    });

    let mut stream = client().stream(Endpoint::Market).session_source(Local(url)).backoff(Duration::from_secs(3600), Duration::from_secs(3600)).connect().unwrap();

    let Some(Ok(Event::Reconnecting { reason, .. })) = stream.next().await else { panic!("a reconnect") };
    assert!(reason.contains("subprotocol"), "{reason}");
    assert!(!reason.contains("the-ticket"));
    stream.close().await;
}

#[tokio::test]
async fn a_503_of_the_handshake_with_retry_after_is_waited_for() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream/market", listener.local_addr().unwrap());

    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let callback = |_: &Request, _: Response| -> Result<Response, ErrorResponse> {
            Err(tokio_tungstenite::tungstenite::http::Response::builder().status(503).header("Retry-After", "2").body(None).unwrap())
        };
        let _ = tokio_tungstenite::accept_hdr_async(socket, callback).await;
    });

    let mut stream = client().stream(Endpoint::Market).session_source(Local(url)).connect().unwrap();

    let Some(Ok(Event::Reconnecting { delay, reason, .. })) = stream.next().await else { panic!("a reconnect") };
    assert_eq!(delay, Duration::from_secs(2));
    assert!(reason.contains("503"), "{reason}");
    stream.close().await;
}
