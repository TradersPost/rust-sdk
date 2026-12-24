//! The stream against a fake gateway: no network and no real time (`start_paused`). Each test is one behaviour of the protocol.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use traderspost::models::StreamChannel;
use traderspost::streaming::{ConnectError, ConnectRequest, Connector, Endpoint, Event, Frame, Message, SessionSource, Socket, SocketError, StreamBuilder, StreamError, StreamHandle, Subscription, Ticket};
use traderspost::{Client, Error};

const HELLO_TS: &str = "2026-01-02T15:04:06Z";
const HELLO_EXPIRES: &str = "2026-01-02T15:19:06Z";

enum Incoming {
    Text(String),
    Activity,
    Close(Option<u16>),
}

/// The server side of one connection.
struct Peer {
    request: ConnectRequest,
    to_client: mpsc::UnboundedSender<Incoming>,
    from_client: mpsc::UnboundedReceiver<Value>,
    closed: Arc<AtomicUsize>,
}

impl Peer {
    fn send(&self, message: &Value) {
        let _ = self.to_client.send(Incoming::Text(message.to_string()));
    }

    fn send_text(&self, text: &str) {
        let _ = self.to_client.send(Incoming::Text(text.to_owned()));
    }

    fn hello(&self) {
        self.send(&hello());
    }

    fn activity(&self) {
        let _ = self.to_client.send(Incoming::Activity);
    }

    fn close(&self, code: u16) {
        let _ = self.to_client.send(Incoming::Close(Some(code)));
    }

    async fn recv(&mut self) -> Value {
        self.from_client.recv().await.expect("the client closed the socket")
    }

    /// The next command with this `op`, skipping the heartbeat.
    async fn command(&mut self, op: &str) -> Value {
        loop {
            let command = self.recv().await;

            if command["op"] == op {
                return command;
            }
        }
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
        self.outgoing.send(serde_json::from_str(&text).unwrap()).map_err(|_| SocketError("gone".into()))
    }

    async fn recv(&mut self) -> Result<Frame, SocketError> {
        match self.incoming.recv().await {
            Some(Incoming::Text(text)) => Ok(Frame::Text(text)),
            Some(Incoming::Activity) => Ok(Frame::Activity),
            Some(Incoming::Close(code)) => Ok(Frame::Close(code)),
            None => Ok(Frame::Close(None)),
        }
    }

    async fn close(&mut self) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }
}

/// The connector: every connect makes a [`Peer`] the test takes with `next_peer`, unless a refusal is queued first.
struct Gateway {
    peers: mpsc::UnboundedSender<Peer>,
    refusals: Mutex<VecDeque<ConnectError>>,
}

#[async_trait]
impl Connector for Wire {
    async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
        if let Some(refusal) = self.0.refusals.lock().unwrap().pop_front() {
            return Err(refusal);
        }

        let (to_client, incoming) = mpsc::unbounded_channel();
        let (outgoing, from_client) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicUsize::new(0));

        let _ = self.0.peers.send(Peer { request: request.clone(), to_client, from_client, closed: closed.clone() });

        Ok(Box::new(FakeSocket { incoming, outgoing, closed }))
    }
}

/// The connector over a gateway the test keeps.
struct Wire(Arc<Gateway>);

/// The sessions: a new ticket (`t1`, `t2`, ...) for each call.
struct Sessions {
    opened: Arc<AtomicUsize>,
    failures: Mutex<VecDeque<Error>>,
}

#[async_trait]
impl SessionSource for Tickets {
    async fn open(&self, endpoint: Endpoint) -> Result<Ticket, Error> {
        if let Some(error) = self.0.failures.lock().unwrap().pop_front() {
            return Err(error);
        }

        let number = self.0.opened.fetch_add(1, Ordering::SeqCst) + 1;

        Ok(Ticket { url: format!("wss://gateway.test/stream/{}", endpoint.as_str()), ticket: format!("t{number}"), subprotocol: "traderspost.v1".to_owned() })
    }
}

/// The session source over sessions the test keeps.
struct Tickets(Arc<Sessions>);

struct Rig {
    gateway: Arc<Gateway>,
    sessions: Arc<Sessions>,
    peers: mpsc::UnboundedReceiver<Peer>,
}

impl Rig {
    fn new() -> Rig {
        let (peers_tx, peers) = mpsc::unbounded_channel();

        Rig {
            gateway: Arc::new(Gateway { peers: peers_tx, refusals: Mutex::new(VecDeque::new()) }),
            sessions: Arc::new(Sessions { opened: Arc::new(AtomicUsize::new(0)), failures: Mutex::new(VecDeque::new()) }),
            peers,
        }
    }

    fn builder(&self, endpoint: Endpoint) -> StreamBuilder {
        let client = Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap();

        client.stream(endpoint).connector(Wire(self.gateway.clone())).session_source(Tickets(self.sessions.clone())).jitter(|| 0.0)
    }

    async fn peer(&mut self) -> Peer {
        self.peers.recv().await.expect("the stream did not connect")
    }
}

fn hello() -> Value {
    json!({
        "type": "hello", "ts": HELLO_TS, "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": HELLO_EXPIRES,
        "heartbeat_interval_ms": 25000, "limits": { "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 },
        "accounts": [{ "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca", "channels": ["quotes"] }],
        "sources": [{ "source": "massive", "channels": ["quotes"] }]
    })
}

fn quote_json() -> Value {
    json!({
        "type": "quote", "ts": "2026-01-02T15:04:07Z", "subscriptions": ["sub_1"],
        "source": { "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca" },
        "data": { "symbol": "AAPL", "asset_class": "us_equity", "bid": "189.10", "ask": "189.12", "last": "189.11", "mark": null, "quoted_at": "2026-01-02T15:04:07Z", "status": "realtime", "source": null }
    })
}

fn order_json() -> Value {
    json!({
        "id": "o-1", "symbol": "AAPL", "asset_class": "us_equity", "side": "buy", "instruction": "buy", "type": "limit", "status": "new",
        "quantity": "10", "filled_quantity": "0", "notional": null, "estimated_quantity": null, "limit_price": "189.50", "stop_price": null,
        "trail_type": null, "trail_price": null, "trail_percent": null, "time_in_force": "day", "good_until_date": null, "extended_hours": false,
        "client_order_id": null, "order_class": "simple", "underlying_symbol": null, "strike_price": null, "option_type": null, "expiration_date": null, "average_fill_price": null, "fees": null,
        "fee_currency": null, "reject_reason": null, "parent_order_id": null, "replaces": null, "replaced_by": null, "created_at": "2026-01-02T15:04:07Z",
        "submitted_at": null, "filled_at": null, "expired_at": null, "canceled_at": null, "failed_at": null, "replaced_at": null, "legs": []
    })
}

async fn next(stream: &mut StreamHandle) -> Option<Result<Event, StreamError>> {
    stream.next().await
}

/// The next event that is a message.
async fn next_message(stream: &mut StreamHandle) -> Message {
    loop {
        match next(stream).await {
            Some(Ok(Event::Message(message))) => return message,
            Some(Ok(_)) => {}
            other => panic!("the stream ended or failed: {other:?}"),
        }
    }
}

async fn next_reconnecting(stream: &mut StreamHandle) -> (u32, Duration, String) {
    loop {
        match next(stream).await {
            Some(Ok(Event::Reconnecting { attempt, delay, reason, .. })) => return (attempt, delay, reason),
            Some(Ok(_)) => {}
            other => panic!("expected a reconnect, got {other:?}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn it_connects_with_the_subprotocol_and_the_ticket_and_subscribes_after_hello() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).subscribe(Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250)).connect().unwrap();

    let mut peer = rig.peer().await;
    assert_eq!(peer.request.url, "wss://gateway.test/stream/market");
    assert_eq!(peer.request.subprotocol, "traderspost.v1");
    assert_eq!(peer.request.ticket, "t1");
    assert!(!format!("{:?}", peer.request).contains("t1\""), "the ticket is not in the debug output");

    // The client waits for hello: nothing is sent before it.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(peer.from_client.try_recv().is_err());

    peer.hello();
    let Message::Hello(hello) = next_message(&mut stream).await else { panic!("hello first") };
    assert_eq!(hello.session_id, "ses_1");
    assert_eq!(hello.accounts[0].channels, vec![StreamChannel::Quotes]);

    let subscribe = peer.command("subscribe").await;
    assert_eq!(subscribe, json!({ "op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL", "MSFT"], "min_interval_ms": 250 }));

    peer.send(&json!({ "type": "subscribed", "ts": HELLO_TS, "id": "s1", "subscription_id": "sub_1", "channels": ["quotes"], "accounts": [], "sources": [], "rejected_symbols": [{ "symbol": "ZZZZ", "code": "invalid_symbol" }] }));
    let Message::Subscribed(subscribed) = next_message(&mut stream).await else { panic!("subscribed") };
    assert_eq!(subscribed.subscription_id, "sub_1");
    assert_eq!(subscribed.rejected_symbols[0].code, "invalid_symbol");

    peer.send(&quote_json());
    let Message::Quote(quote) = next_message(&mut stream).await else { panic!("quote") };
    assert_eq!(quote.data.symbol, "AAPL");
    assert_eq!(quote.data.bid.as_deref(), Some("189.10"));
    assert_eq!(quote.source.connection_account_id.as_deref(), Some("acc-1"));

    stream.close().await;
    assert_eq!(peer.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_market_only_session_streams_quotes_of_the_paper_account() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();
    let mut peer = rig.peer().await;

    // The hello of a session whose only account is a TradersPost Paper account: it is listed, with the quotes channel only.
    peer.send(&json!({
        "type": "hello", "ts": HELLO_TS, "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": HELLO_EXPIRES,
        "heartbeat_interval_ms": 25000, "limits": { "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 },
        "accounts": [{ "connection_account_id": "paper-1", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost", "channels": ["quotes"] }],
        "sources": [{ "source": "massive", "channels": ["quotes"] }, { "source": "traderspost", "channels": ["quotes"] }]
    }));
    let Message::Hello(hello) = next_message(&mut stream).await else { panic!("hello first") };
    assert_eq!(hello.accounts.len(), 1);
    assert_eq!(hello.accounts[0].connection_account_id, "paper-1");
    assert_eq!(hello.accounts[0].broker_slug, "traderspost");
    assert_eq!(hello.accounts[0].channels.len(), 1, "a Paper account carries quotes only");

    // `accounts` defaults to all, so it is left out of the command.
    let subscribe = peer.command("subscribe").await;
    assert_eq!(subscribe, json!({ "op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL"] }));

    peer.send(&json!({ "type": "subscribed", "ts": HELLO_TS, "id": "s1", "subscription_id": "sub_1", "channels": ["quotes"], "accounts": [{ "connection_account_id": "paper-1", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost", "state": "active" }], "sources": [] }));
    let Message::Subscribed(subscribed) = next_message(&mut stream).await else { panic!("subscribed") };
    assert_eq!(subscribed.accounts.len(), 1);

    peer.send(&json!({
        "type": "quote", "ts": "2026-01-02T15:04:07Z", "subscriptions": ["sub_1"],
        "source": { "connection_account_id": "paper-1", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost" },
        "data": { "symbol": "AAPL", "asset_class": "us_equity", "bid": "189.10", "ask": "189.12", "last": "189.11", "mark": null, "quoted_at": "2026-01-02T15:04:07Z", "status": "realtime", "source": null }
    }));
    let Message::Quote(quote) = next_message(&mut stream).await else { panic!("quote") };
    assert_eq!(quote.data.symbol, "AAPL");
    assert_eq!(quote.source.connection_account_id.as_deref(), Some("paper-1"));

    stream.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_subscription_naming_only_sources_streams_quotes_of_a_feed() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"]).sources(["massive"])).connect().unwrap();
    let mut peer = rig.peer().await;

    peer.send(&hello());
    let Message::Hello(hello) = next_message(&mut stream).await else { panic!("hello first") };
    assert_eq!(hello.sources[0].source, "massive");

    // Naming only sources leaves `accounts` out of the command.
    let subscribe = peer.command("subscribe").await;
    assert_eq!(subscribe, json!({ "op": "subscribe", "id": "s1", "channels": ["quotes"], "symbols": ["AAPL"], "sources": ["massive"] }));

    peer.send(&json!({ "type": "subscribed", "ts": HELLO_TS, "id": "s1", "subscription_id": "sub_1", "channels": ["quotes"], "accounts": [], "sources": [{ "source": "massive", "state": "active" }] }));
    let Message::Subscribed(subscribed) = next_message(&mut stream).await else { panic!("subscribed") };
    assert!(subscribed.accounts.is_empty());
    assert_eq!(subscribed.sources[0].source, "massive");

    peer.send(&json!({
        "type": "quote", "ts": "2026-01-02T15:04:07Z", "subscriptions": ["sub_1"],
        "source": { "source": "massive" },
        "data": { "symbol": "AAPL", "asset_class": "us_equity", "bid": "189.10", "ask": "189.12", "last": "189.11", "mark": null, "quoted_at": "2026-01-02T15:04:07Z", "status": "realtime", "source": "massive" }
    }));
    let Message::Quote(quote) = next_message(&mut stream).await else { panic!("quote") };
    assert_eq!(quote.source.source.as_deref(), Some("massive"));
    assert!(quote.source.connection_account_id.is_none());

    stream.close().await;
}

#[tokio::test(start_paused = true)]
async fn it_types_orders_positions_and_snapshots_and_keeps_what_it_does_not_know() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect().unwrap();
    let peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;

    let attribution = json!({ "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca" });
    let with = |extra: Value| {
        let mut base = attribution.clone();
        base.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        base
    };

    peer.send(&with(json!({ "type": "order", "ts": HELLO_TS, "subscriptions": ["sub_1"], "stream": "orders", "seq": 7, "event": "partially_filled", "data": order_json(), "fill": { "quantity": "4", "price": "189.50" } })));
    let Message::Order(order) = next_message(&mut stream).await else { panic!("order") };
    assert_eq!((order.seq, order.data.symbol.as_str(), order.data.limit_price.as_deref()), (7, "AAPL", Some("189.50")));
    assert_eq!(order.event, traderspost::streaming::OrderEvent::PartiallyFilled);
    assert_eq!(order.fill.unwrap().quantity, "4");

    peer.send(&with(json!({ "type": "position", "ts": HELLO_TS, "subscriptions": ["sub_2"], "stream": "positions", "seq": 3, "data": { "symbol": "AAPL", "side": "short", "quantity": "-5", "closed": false, "future_field": 1 } })));
    let Message::Position(position) = next_message(&mut stream).await else { panic!("position") };
    assert_eq!(position.data.quantity, "-5");
    assert_eq!(position.data.side, traderspost::streaming::Side::Short);

    let position = json!({ "symbol": "AAPL", "asset_class": "us_equity", "side": "long", "quantity": "5", "average_entry_price": "100", "current_price": null, "underlying_symbol": null, "strike_price": null, "option_type": null, "expiration_date": null, "unrealized_pl": "0", "market_value": "500" });
    peer.send(&with(json!({ "type": "snapshot", "ts": HELLO_TS, "subscription_id": "sub_2", "stream": "positions", "seq": 4, "as_of": HELLO_TS, "reason": "subscribe", "part": 1, "parts": 2, "data": [position] })));
    let Message::Snapshot(snapshot) = next_message(&mut stream).await else { panic!("snapshot") };
    assert_eq!((snapshot.part, snapshot.parts, snapshot.reason), (1, 2, traderspost::streaming::SnapshotReason::Subscribe));
    assert!(matches!(snapshot.data, traderspost::streaming::SnapshotData::Positions(ref items) if items[0].market_value == "500"));

    peer.send(&with(json!({ "type": "account.status", "ts": HELLO_TS, "channel": "orders", "state": "teleporting", "reason": "new_reason" })));
    let Message::AccountStatus(status) = next_message(&mut stream).await else { panic!("status") };
    assert_eq!(status.state, traderspost::streaming::StreamState::Unrecognized("teleporting".to_owned()));

    // A type this version does not know, one it cannot read, and text that is not JSON never stop the stream.
    peer.send(&json!({ "type": "tick.v2", "ts": HELLO_TS, "x": [1, 2] }));
    let Message::Unrecognized(raw) = next_message(&mut stream).await else { panic!("unknown") };
    assert_eq!(raw["type"], "tick.v2");
    peer.send(&json!({ "type": "order", "ts": HELLO_TS }));
    assert!(matches!(next_message(&mut stream).await, Message::Unrecognized(raw) if raw["type"] == "order"));
    peer.send_text("not json");
    assert!(matches!(next_message(&mut stream).await, Message::Unrecognized(Value::String(text)) if text == "not json"));

    peer.send(&json!({ "type": "pong", "id": "p1" }));
    assert!(matches!(next_message(&mut stream).await, Message::Pong(_)));
}

#[tokio::test(start_paused = true)]
async fn it_resubscribes_everything_on_a_new_session_after_a_reconnect() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();
    let control = stream.control();

    let mut first = rig.peer().await;
    first.hello();
    next_message(&mut stream).await;
    first.command("subscribe").await;
    let late = control.subscribe(Subscription::quotes(["TSLA"])).await.unwrap();
    assert_eq!(late.as_str(), "s2");
    assert_eq!(first.command("subscribe").await["id"], "s2");

    first.close(1006);
    let (attempt, delay, _) = next_reconnecting(&mut stream).await;
    assert_eq!((attempt, delay), (1, Duration::from_secs(1)), "attempt 1 is the first reconnect");

    let mut second = rig.peer().await;
    assert_eq!(second.request.ticket, "t2", "a new session, a new ticket");
    second.hello();
    next_message(&mut stream).await;
    assert_eq!(second.command("subscribe").await["symbols"], json!(["AAPL"]));
    assert_eq!(second.command("subscribe").await["symbols"], json!(["TSLA"]));
    assert_eq!(rig.sessions.opened.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn it_pings_and_a_silent_connection_is_dead_after_sixty_seconds() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).connect().unwrap();
    let mut peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;

    let started = tokio::time::Instant::now();
    let ping = peer.command("ping").await;
    assert_eq!(started.elapsed(), Duration::from_secs(20));
    assert_eq!(ping["id"], "p1");
    assert_eq!(peer.command("ping").await["id"], "p2");

    // Nothing arrives: the silence is measured from the last frame, and a frame of any kind (a ping the library answered) counts.
    tokio::time::sleep(Duration::from_secs(10)).await;
    peer.activity();
    let (_, _, reason) = next_reconnecting(&mut stream).await;
    assert!(reason.contains("60 seconds"), "{reason}");
    assert_eq!(started.elapsed(), Duration::from_secs(50 + 60));
    assert_eq!(peer.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn it_renews_the_session_before_it_ends_with_the_ticket_of_a_new_session() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Trading).silence_timeout(Duration::from_secs(100_000)).ping_interval(Duration::from_secs(100_000)).connect().unwrap();
    let mut peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;

    let started = tokio::time::Instant::now();
    let reauthorize = peer.command("reauthorize").await;
    assert_eq!(started.elapsed(), Duration::from_secs(900 - 180));
    assert_eq!(reauthorize["ticket"], "t2");

    // The answer carries the new end: the next renewal is scheduled from it.
    peer.send(&json!({ "type": "reauthorized", "ts": "2026-01-02T15:16:06Z", "expires_at": "2026-01-02T15:31:06Z" }));
    assert!(matches!(next_message(&mut stream).await, Message::Reauthorized(_)));
    let again = peer.command("reauthorize").await;
    assert_eq!(started.elapsed(), Duration::from_secs(720 + 720));
    assert_eq!(again["ticket"], "t3");
    assert_eq!(rig.sessions.opened.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn the_close_codes_that_say_stop_end_the_stream_with_their_error() {
    for (code, expected) in [(4403, "access"), (4400, "protocol"), (4410, "idle"), (4409, "replaced")] {
        let mut rig = Rig::new();
        let mut stream = rig.builder(Endpoint::Market).connect().unwrap();
        let peer = rig.peer().await;
        peer.hello();
        next_message(&mut stream).await;
        peer.close(code);

        let error = next(&mut stream).await.expect("the error").unwrap_err();
        let matched = matches!(
            (&error, expected),
            (StreamError::AccessRemoved, "access") | (StreamError::Protocol, "protocol") | (StreamError::Idle, "idle") | (StreamError::Replaced, "replaced")
        );
        assert!(matched, "{code}: {error:?}");
        assert!(next(&mut stream).await.is_none(), "{code}: nothing follows the error");
        assert_eq!(rig.sessions.opened.load(Ordering::SeqCst), 1, "{code}: it does not reconnect");
    }
}

#[tokio::test(start_paused = true)]
async fn a_replaced_stream_reconnects_only_when_asked_to() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).reconnect_on_replaced(true).connect().unwrap();
    let first = rig.peer().await;
    first.hello();
    next_message(&mut stream).await;
    first.send(&json!({ "type": "goodbye", "ts": HELLO_TS, "reason": "replaced" }));
    assert!(matches!(next_message(&mut stream).await, Message::Goodbye(_)));
    first.close(4409);
    next_reconnecting(&mut stream).await;

    assert_eq!(rig.peer().await.request.ticket, "t2");
}

#[tokio::test(start_paused = true)]
async fn the_other_close_codes_reconnect_and_a_goodbye_sets_the_wait() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).connect().unwrap();

    for code in [4401, 4408, 4429, 4500, 4509, 1000] {
        let peer = rig.peer().await;
        peer.hello();
        next_message(&mut stream).await;
        peer.close(code);
        let (_, _, reason) = next_reconnecting(&mut stream).await;
        assert!(reason.contains(&code.to_string()), "{reason}");
    }

    // Six quick closes grew the back-off to its cap: a shorter wait asked by the server does not cut it.
    let peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;
    peer.send(&json!({ "type": "goodbye", "ts": HELLO_TS, "reason": "going_away", "reconnect_after_ms": 5000 }));
    next_message(&mut stream).await;
    peer.close(4503);
    let (_, delay, _) = next_reconnecting(&mut stream).await;
    assert_eq!(delay, Duration::from_secs(30));

    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).connect().unwrap();
    let peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;
    peer.send(&json!({ "type": "goodbye", "ts": HELLO_TS, "reason": "going_away", "reconnect_after_ms": 5000 }));
    next_message(&mut stream).await;
    peer.close(4503);

    // With a jitter of 0 the wait is exactly what the server said; with a jitter of 1 it grows by up to 1.5 times.
    let (_, delay, _) = next_reconnecting(&mut stream).await;
    assert_eq!(delay, Duration::from_millis(5000));

    let mut jittery = rig.builder(Endpoint::Market).jitter(|| 1.0).connect().unwrap();
    let again = rig.peer().await;
    again.hello();
    next_message(&mut jittery).await;
    again.send(&json!({ "type": "goodbye", "ts": HELLO_TS, "reason": "going_away", "reconnect_after_ms": 4000 }));
    next_message(&mut jittery).await;
    again.close(4503);
    let (_, delay, _) = next_reconnecting(&mut jittery).await;
    assert_eq!(delay, Duration::from_millis(4000 + 6000));
}

#[tokio::test(start_paused = true)]
async fn a_goodbye_of_access_removed_ends_the_stream() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Trading).connect().unwrap();
    let peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;
    peer.send(&json!({ "type": "goodbye", "ts": HELLO_TS, "reason": "access_removed" }));
    next_message(&mut stream).await;
    peer.close(1000);

    assert!(matches!(next(&mut stream).await, Some(Err(StreamError::AccessRemoved))));
}

#[tokio::test(start_paused = true)]
async fn the_backoff_doubles_to_the_maximum_and_starts_again_after_a_stable_connection() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).backoff(Duration::from_secs(1), Duration::from_secs(8)).connect().unwrap();
    let (mut delays, mut attempts) = (Vec::new(), Vec::new());

    for _ in 0..6 {
        let peer = rig.peer().await;
        peer.close(1006);
        let (attempt, delay, _) = next_reconnecting(&mut stream).await;
        attempts.push(attempt);
        delays.push(delay.as_secs());
    }

    assert_eq!(delays, [1, 2, 4, 8, 8, 8]);
    assert_eq!(attempts, [1, 2, 3, 4, 5, 6], "attempt 1 is the first reconnect");

    let peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;
    tokio::time::sleep(Duration::from_secs(45)).await;
    peer.activity();
    peer.close(1006);
    assert_eq!(next_reconnecting(&mut stream).await.0, 1, "a connection that stayed up starts the back-off again, at attempt 1");
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_waits_at_least_one_second_whatever_the_settings_and_the_server_say() {
    // A back-off set to nothing, a clean close, a goodbye of 0 ms and a refused handshake with `Retry-After: 0`: never under one second.
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).backoff(Duration::ZERO, Duration::ZERO).connect().unwrap();

    let peer = rig.peer().await;
    peer.close(1000);
    assert_eq!(next_reconnecting(&mut stream).await.1, Duration::from_secs(1), "a close with no back-off");

    let peer = rig.peer().await;
    peer.hello();
    peer.send(&json!({ "type": "goodbye", "ts": HELLO_TS, "reason": "going_away", "reconnect_after_ms": 0 }));
    peer.close(4503);
    assert_eq!(next_reconnecting(&mut stream).await.1, Duration::from_secs(1), "a goodbye of 0 ms");

    rig.gateway.refusals.lock().unwrap().push_back(ConnectError { message: "busy".into(), status: Some(503), retry_after: Some(Duration::ZERO) });
    assert_eq!(next_reconnecting(&mut stream).await.1, Duration::from_secs(1), "a Retry-After of 0");
    rig.peer().await;
    stream.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_handshake_waits_retry_after_and_a_fatal_status_ends_the_stream() {
    let mut rig = Rig::new();
    rig.gateway.refusals.lock().unwrap().push_back(ConnectError { message: "the server refused the connection with HTTP 503".into(), status: Some(503), retry_after: Some(Duration::from_secs(7)) });
    let mut stream = rig.builder(Endpoint::Market).connect().unwrap();

    let (_, delay, reason) = next_reconnecting(&mut stream).await;
    assert_eq!(delay, Duration::from_secs(7));
    assert!(reason.contains("503"));
    rig.peer().await;
    stream.close().await;

    let rig = Rig::new();
    rig.gateway.refusals.lock().unwrap().push_back(ConnectError { message: "refused".into(), status: Some(403), retry_after: None });
    let mut stream = rig.builder(Endpoint::Market).connect().unwrap();
    assert!(matches!(next(&mut stream).await, Some(Err(StreamError::Handshake { status: 403, .. }))));
}

#[tokio::test(start_paused = true)]
async fn a_session_that_cannot_be_opened_is_retried_or_ends_the_stream_by_why() {
    let rig = Rig::new();
    rig.sessions.failures.lock().unwrap().push_back(Error::Config("down".into()));
    let mut stream = rig.builder(Endpoint::Market).connect().unwrap();
    let error = next(&mut stream).await.unwrap().unwrap_err();
    assert!(matches!(&error, StreamError::Session(Error::Config(_))), "{error:?}");
    assert!(!error.to_string().contains("t1"));
}

#[tokio::test(start_paused = true)]
async fn closing_interrupts_the_backoff_and_releases_everything() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).backoff(Duration::from_secs(3600), Duration::from_secs(3600)).connect().unwrap();
    let peer = rig.peer().await;
    peer.close(1006);
    next_reconnecting(&mut stream).await;

    let started = tokio::time::Instant::now();
    stream.close().await;
    assert_eq!(started.elapsed(), Duration::ZERO, "the hour of back-off was not waited");
    stream.close().await;
    assert!(next(&mut stream).await.is_none());
    assert_eq!(rig.sessions.opened.load(Ordering::SeqCst), 1, "no connection was tried after the close");
    assert!(rig.peers.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn dropping_the_stream_closes_the_socket() {
    let mut rig = Rig::new();
    let stream = rig.builder(Endpoint::Market).connect().unwrap();
    let peer = rig.peer().await;
    peer.hello();
    drop(stream);

    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(peer.closed.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_slow_consumer_loses_nothing_and_the_socket_is_not_read_while_the_queue_is_full() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).queue_capacity(2).connect().unwrap();
    let peer = rig.peer().await;
    peer.hello();

    for number in 0..10 {
        let mut quote = quote_json();
        quote["data"]["last"] = json!(number.to_string());
        peer.send(&quote);
    }

    tokio::time::sleep(Duration::from_secs(5)).await;
    let mut seen = Vec::new();
    assert!(matches!(next_message(&mut stream).await, Message::Hello(_)));

    while seen.len() < 10 {
        let Message::Quote(quote) = next_message(&mut stream).await else { continue };
        seen.push(quote.data.last.unwrap());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert_eq!(seen, (0..10).map(|number| number.to_string()).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn the_control_changes_the_subscriptions_of_a_running_stream() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();
    let control = stream.control();
    let mut peer = rig.peer().await;
    peer.hello();
    next_message(&mut stream).await;
    peer.command("subscribe").await;
    peer.send(&json!({ "type": "subscribed", "ts": HELLO_TS, "id": "s1", "subscription_id": "sub_9", "channels": ["quotes"], "accounts": [], "sources": [] }));
    next_message(&mut stream).await;

    let first = stream.subscriptions()[0].clone();
    control.modify_symbols(&first, ["MSFT"], ["AAPL"]).await.unwrap();
    let modify = peer.command("modify").await;
    assert_eq!((modify["subscription_id"].clone(), modify["add_symbols"].clone(), modify["remove_symbols"].clone()), (json!("sub_9"), json!(["MSFT"]), json!(["AAPL"])));

    control.resync(&first).await.unwrap();
    assert_eq!(peer.command("resync").await["subscription_id"], "sub_9");
    control.set_visible(false).await.unwrap();
    assert_eq!(peer.command("visibility").await["state"], "hidden");
    control.unsubscribe(&first).await.unwrap();
    assert_eq!(peer.command("unsubscribe").await["subscription_id"], "sub_9");

    // A subscription of the other endpoint is refused at once, and a control of a closed stream says so.
    assert!(control.subscribe(Subscription::orders()).await.is_err());
    stream.close().await;
    assert!(matches!(control.set_visible(true).await, Err(StreamError::Closed)));
}

#[tokio::test(start_paused = true)]
async fn symbols_changed_before_the_answer_to_the_subscribe_are_sent_when_it_arrives() {
    let mut rig = Rig::new();
    let mut stream = rig.builder(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();
    let id = stream.subscriptions()[0].clone();
    let control = stream.control();
    let mut peer = rig.peer().await;
    peer.hello();
    assert_eq!(peer.command("subscribe").await["symbols"], json!(["AAPL"]));
    next_message(&mut stream).await;

    control.modify_symbols(&id, ["MSFT"], ["AAPL"]).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    peer.send(&json!({ "type": "subscribed", "ts": HELLO_TS, "id": id.as_str(), "subscription_id": "sub_1", "channels": ["quotes"] }));

    let modify = peer.command("modify").await;
    assert_eq!(modify["subscription_id"], "sub_1");
    assert_eq!(modify["add_symbols"], json!(["MSFT"]));
    assert_eq!(modify["remove_symbols"], json!(["AAPL"]));
}

#[test]
fn a_subscription_takes_the_channels_of_one_endpoint() {
    let client = Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap();

    // No runtime: connect says so instead of panicking.
    assert!(matches!(client.stream(Endpoint::Market).connect(), Err(Error::Config(_))));
}

#[tokio::test]
async fn a_subscription_of_the_other_endpoint_is_a_config_error_at_connect() {
    let client = Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap();

    assert!(matches!(client.stream(Endpoint::Market).subscribe(Subscription::orders()).connect(), Err(Error::Config(_))));
    assert!(matches!(client.stream(Endpoint::Trading).subscribe(Subscription::quotes(["AAPL"])).connect(), Err(Error::Config(_))));
}
