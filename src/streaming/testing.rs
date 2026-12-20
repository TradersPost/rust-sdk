//! A fake gateway to test code that reads a stream, with no network: needs the `testing` cargo feature (which includes `streaming`).
//!
//! [`FakeGateway`] stands in for the sockets ([`Connector`]) and for the sessions ([`SessionSource`]) at once. Each time the stream
//! connects, the test gets a [`FakePeer`]: the server side of that one connection. It sends the messages the code under test
//! should see, and reads the commands the stream sent. Run the test with `#[tokio::test(start_paused = true)]` (the `test-util`
//! feature of Tokio) and a minute of silence or an hour of back-off passes in no time.
//!
//! ```
//! use futures_util::StreamExt;
//! use serde_json::json;
//! use traderspost::streaming::testing::FakeGateway;
//! use traderspost::streaming::{Endpoint, Event, Message, Subscription};
//!
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let gateway = FakeGateway::new();
//! let client = traderspost::Client::builder().token("test-token").build()?;
//! let mut quotes = gateway.apply(client.stream(Endpoint::Market)).subscribe(Subscription::quotes(["AAPL"])).connect()?;
//!
//! // The stream connects: the test is the server. It says hello, and reads the subscribe that follows.
//! let mut server = gateway.peer().await;
//! server.hello();
//! let subscribe = server.command("subscribe").await;
//! assert_eq!(subscribe["symbols"], json!(["AAPL"]));
//!
//! server.send(&json!({
//!     "type": "quote", "ts": "2026-01-02T15:04:07Z", "subscriptions": ["sub_1"],
//!     "source": { "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca" },
//!     "data": { "symbol": "AAPL", "asset_class": "us_equity", "bid": "189.10", "ask": "189.12", "last": "189.11", "mark": null, "quoted_at": null, "status": "realtime", "source": null }
//! }));
//!
//! let mut last = None;
//! while let Some(event) = quotes.next().await {
//!     if let Event::Message(Message::Quote(quote)) = event? {
//!         last = quote.data.last;
//!         break;
//!     }
//! }
//! assert_eq!(last.as_deref(), Some("189.11"));
//! # Ok(())
//! # }
//! ```

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use super::{ConnectError, ConnectRequest, Connector, Endpoint, Frame, SessionSource, Socket, SocketError, StreamBuilder, Ticket};
use crate::Error;

/// The `ts` of the fake `hello`; its session ends 15 minutes later, like a real one.
const HELLO_TS: &str = "2026-01-02T15:04:06Z";
const HELLO_EXPIRES: &str = "2026-01-02T15:19:06Z";

enum Incoming {
    Text(String),
    Activity,
    Close(Option<u16>),
}

struct Shared {
    peers: mpsc::UnboundedSender<FakePeer>,
    refusals: Mutex<VecDeque<ConnectError>>,
    session_failures: Mutex<VecDeque<Error>>,
    sessions: AtomicUsize,
}

/// A gateway that lives in memory: the connector, the session source and the server side of every connection of a test.
#[derive(Clone)]
pub struct FakeGateway {
    shared: Arc<Shared>,
    peers: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<FakePeer>>>,
}

impl Default for FakeGateway {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeGateway {
    /// A gateway nobody has connected to yet.
    pub fn new() -> FakeGateway {
        let (peers, receiver) = mpsc::unbounded_channel();

        FakeGateway {
            shared: Arc::new(Shared { peers, refusals: Mutex::new(VecDeque::new()), session_failures: Mutex::new(VecDeque::new()), sessions: AtomicUsize::new(0) }),
            peers: Arc::new(tokio::sync::Mutex::new(receiver)),
        }
    }

    /// Makes `builder` use this gateway for its sockets and its sessions, and a fixed jitter of 0 so a back-off is exact.
    pub fn apply(&self, builder: StreamBuilder) -> StreamBuilder {
        builder.connector(self.connector()).session_source(self.sessions()).jitter(|| 0.0)
    }

    /// The [`Connector`] that opens fake sockets: pass it to [`StreamBuilder::connector`].
    pub fn connector(&self) -> FakeConnector {
        FakeConnector(self.shared.clone())
    }

    /// The [`SessionSource`] that answers a new ticket (`t1`, `t2`, ...) from memory: pass it to [`StreamBuilder::session_source`].
    pub fn sessions(&self) -> FakeSessions {
        FakeSessions(self.shared.clone())
    }

    /// Waits for the next connection of the stream, and answers the server side of it.
    ///
    /// # Panics
    ///
    /// When the gateway is gone, which cannot happen while `self` is alive.
    pub async fn peer(&self) -> FakePeer {
        self.peers.lock().await.recv().await.expect("the fake gateway keeps its own sender")
    }

    /// The next connection attempt fails with this error instead of opening a socket (queue several for several attempts).
    pub fn refuse_next(&self, refusal: ConnectError) {
        self.shared.refusals.lock().unwrap().push_back(refusal);
    }

    /// The next session the stream asks for fails with this error.
    pub fn fail_next_session(&self, error: Error) {
        self.shared.session_failures.lock().unwrap().push_back(error);
    }

    /// How many sessions were opened so far: one for every connection and one for every renewal.
    pub fn sessions_opened(&self) -> usize {
        self.shared.sessions.load(Ordering::SeqCst)
    }
}

/// The fake [`Connector`] of a [`FakeGateway`].
#[derive(Clone)]
pub struct FakeConnector(Arc<Shared>);

#[async_trait]
impl Connector for FakeConnector {
    async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
        if let Some(refusal) = self.0.refusals.lock().unwrap().pop_front() {
            return Err(refusal);
        }

        let (to_client, incoming) = mpsc::unbounded_channel();
        let (outgoing, from_client) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicUsize::new(0));
        let _ = self.0.peers.send(FakePeer { request: request.clone(), to_client, from_client, closed: closed.clone() });

        Ok(Box::new(FakeSocket { incoming, outgoing, closed }))
    }
}

/// The fake [`SessionSource`] of a [`FakeGateway`].
#[derive(Clone)]
pub struct FakeSessions(Arc<Shared>);

#[async_trait]
impl SessionSource for FakeSessions {
    async fn open(&self, endpoint: Endpoint) -> Result<Ticket, Error> {
        if let Some(error) = self.0.session_failures.lock().unwrap().pop_front() {
            return Err(error);
        }

        let number = self.0.sessions.fetch_add(1, Ordering::SeqCst) + 1;

        Ok(Ticket { url: format!("wss://gateway.test/stream/{}", endpoint.as_str()), ticket: format!("t{number}"), subprotocol: "traderspost.v1".to_owned() })
    }
}

struct FakeSocket {
    incoming: mpsc::UnboundedReceiver<Incoming>,
    outgoing: mpsc::UnboundedSender<Value>,
    closed: Arc<AtomicUsize>,
}

#[async_trait]
impl Socket for FakeSocket {
    async fn send(&mut self, text: String) -> Result<(), SocketError> {
        let command = serde_json::from_str(&text).unwrap_or(Value::String(text));

        self.outgoing.send(command).map_err(|_| SocketError("the fake peer is gone".to_owned()))
    }

    async fn recv(&mut self) -> Result<Frame, SocketError> {
        Ok(match self.incoming.recv().await {
            Some(Incoming::Text(text)) => Frame::Text(text),
            Some(Incoming::Activity) => Frame::Activity,
            Some(Incoming::Close(code)) => Frame::Close(code),
            None => Frame::Close(None),
        })
    }

    async fn close(&mut self) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }
}

/// The server side of one connection of the stream.
pub struct FakePeer {
    request: ConnectRequest,
    to_client: mpsc::UnboundedSender<Incoming>,
    from_client: mpsc::UnboundedReceiver<Value>,
    closed: Arc<AtomicUsize>,
}

impl FakePeer {
    /// What the stream connected with: the address, the subprotocol and the ticket.
    pub fn request(&self) -> &ConnectRequest {
        &self.request
    }

    /// Sends a message to the stream.
    pub fn send(&self, message: &Value) {
        let _ = self.to_client.send(Incoming::Text(message.to_string()));
    }

    /// Sends a text frame as it is (not necessarily JSON).
    pub fn send_text(&self, text: &str) {
        let _ = self.to_client.send(Incoming::Text(text.to_owned()));
    }

    /// Sends the `hello` that every connection starts with: the stream subscribes when it arrives.
    pub fn hello(&self) {
        self.send(&json!({
            "type": "hello", "ts": HELLO_TS, "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": HELLO_EXPIRES,
            "heartbeat_interval_ms": 25000, "limits": { "max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 },
            "accounts": [{ "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca", "channels": ["quotes", "orders", "positions"] }],
            "sources": []
        }));
    }

    /// Sends what a WebSocket ping or pong is to the stream: the connection is alive.
    pub fn activity(&self) {
        let _ = self.to_client.send(Incoming::Activity);
    }

    /// Closes the connection from the server side with this close code (`4503` for a restart, `4403` for removed access).
    pub fn close(&self, code: u16) {
        let _ = self.to_client.send(Incoming::Close(Some(code)));
    }

    /// The next command the stream sent, as JSON (`ping`, `subscribe`, `reauthorize`, ...).
    ///
    /// # Panics
    ///
    /// When the stream closed the connection without sending another command.
    pub async fn recv(&mut self) -> Value {
        self.from_client.recv().await.expect("the stream closed the socket")
    }

    /// The next command with this `op`; the heartbeat and other commands before it are skipped.
    pub async fn command(&mut self, op: &str) -> Value {
        loop {
            let command = self.recv().await;

            if command["op"] == op {
                return command;
            }
        }
    }

    /// How many times the stream closed this connection by itself (`close()` of the stream, a renewal that moved on).
    pub fn closed_by_client(&self) -> usize {
        self.closed.load(Ordering::SeqCst)
    }
}
