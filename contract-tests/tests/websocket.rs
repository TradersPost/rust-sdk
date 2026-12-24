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

/// A REST server that answers a streaming session whose addresses are the real ones, and keeps the request line of each request.
async fn session_server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = seen.clone();
    let body = json!({
        "subprotocol": "traderspost.v1",
        "endpoints": {
            "market": { "url": "wss://api.traderspost.io/stream/market", "ticket": "the-ticket", "expires_at": "2026-01-02T15:05:05Z" },
            "trading": { "url": "wss://api.traderspost.io/stream/trading", "ticket": "the-ticket", "expires_at": "2026-01-02T15:05:05Z" }
        },
        "accounts": [],
        "limits": { "max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 }
    })
    .to_string();

    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (kept, body) = (kept.clone(), body.clone());
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 65536];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                kept.lock().unwrap().push(String::from_utf8_lossy(&buffer[..read]).lines().next().unwrap_or_default().to_owned());
                let answer = format!("HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    (format!("http://{address}"), seen)
}

#[tokio::test]
async fn the_path_of_the_gateway_is_the_prefix_of_the_stream_path_as_the_path_of_the_base_url_is_for_rest() {
    for (gateway_path, expected) in [("/prefix", "/prefix/stream/market"), ("/prefix/", "/prefix/stream/market"), ("/a/b", "/a/b/stream/market"), ("", "/stream/market"), ("/", "/stream/market")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = format!("ws://{}{gateway_path}", listener.local_addr().unwrap());
        let paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = paths.clone();

        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let callback = move |request: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
                recorded.lock().unwrap().push(request.uri().path().to_owned());
                response.headers_mut().insert("Sec-WebSocket-Protocol", "traderspost.v1".parse().unwrap());

                Ok(response)
            };
            let mut socket = tokio_tungstenite::accept_hdr_async(socket, callback).await.unwrap();
            socket.send(Message::text(hello())).await.unwrap();
            socket.send(Message::Close(Some(CloseFrame { code: CloseCode::from(4403), reason: "".into() }))).await.unwrap();
        });

        // The REST server has a path too: the sessions are asked for at its prefix.
        let (rest, requests) = session_server().await;
        let client = Client::builder().token("test-token").base_url(format!("{rest}/rest-prefix/")).gateway_url(gateway).build().unwrap();
        let mut stream = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();

        assert!(matches!(stream.next().await, Some(Ok(Event::Message(Incoming::Hello(_))))), "{gateway_path:?}");
        assert!(matches!(stream.next().await, Some(Err(StreamError::AccessRemoved))), "{gateway_path:?}");
        server.await.unwrap();

        assert_eq!(*paths.lock().unwrap(), vec![expected.to_owned()], "a gateway at {gateway_path:?}");
        assert_eq!(*requests.lock().unwrap(), vec!["POST /rest-prefix/v1/streaming/sessions HTTP/1.1".to_owned()], "REST honors the path of the base URL");
    }
}

#[tokio::test]
async fn a_connection_dropped_in_the_middle_of_a_fragmented_message_is_reconnected() {
    use tokio::io::AsyncWriteExt;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream/market", listener.local_addr().unwrap());

    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let callback = |_: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
            response.headers_mut().insert("Sec-WebSocket-Protocol", "traderspost.v1".parse().unwrap());

            Ok(response)
        };
        let mut socket = tokio_tungstenite::accept_hdr_async(socket, callback).await.unwrap();
        // The first fragment of a text message (no FIN), and then the connection is gone.
        socket.get_mut().write_all(&[0x01, 0x03, b'{', b'"', b't']).await.unwrap();
        socket.get_mut().shutdown().await.unwrap();
    });

    let mut stream = client().stream(Endpoint::Market).session_source(Local(url)).backoff(Duration::from_secs(3600), Duration::from_secs(3600)).connect().unwrap();

    let next = stream.next().await;
    assert!(matches!(next, Some(Ok(Event::Reconnecting { .. }))), "{next:?}");
    stream.close().await;
}

#[tokio::test]
async fn a_redirect_of_the_handshake_is_not_followed_with_the_ticket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let elsewhere = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location = format!("ws://{}/stream/market", elsewhere.local_addr().unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stream/market", listener.local_addr().unwrap());

    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = socket.read(&mut [0; 8192]).await;
        let answer = format!("HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        socket.write_all(answer.as_bytes()).await.unwrap();
    });

    let mut stream = client().stream(Endpoint::Market).session_source(Local(url)).backoff(Duration::from_secs(3600), Duration::from_secs(3600)).connect().unwrap();

    let Some(Ok(Event::Reconnecting { reason, .. })) = stream.next().await else { panic!("a reconnect") };
    assert!(reason.contains("302"), "{reason}");
    assert!(tokio::time::timeout(Duration::from_millis(100), elsewhere.accept()).await.is_err(), "nothing went to the other address");
    stream.close().await;
}

#[tokio::test]
async fn a_session_answer_that_is_cut_off_or_is_not_json_is_asked_for_again() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    for (length, body) in [(1000, r#"{"subprotocol":"#), (6, "<html>")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest = format!("http://{}", listener.local_addr().unwrap());

        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0; 8192]).await;
            let answer = format!("HTTP/1.1 201 Created\r\ncontent-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}");
            socket.write_all(answer.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        });

        let client = Client::builder().token("test-token").base_url(rest).build().unwrap();
        let mut stream = client.stream(Endpoint::Market).backoff(Duration::from_secs(3600), Duration::from_secs(3600)).connect().unwrap();

        let next = stream.next().await;
        assert!(matches!(next, Some(Ok(Event::Reconnecting { error: Some(_), .. }))), "{body}: {next:?}");
        stream.close().await;
    }
}
