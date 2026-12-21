//! The loop that keeps one endpoint connected: a new session and a new ticket for every connection, `hello`, the subscriptions, the
//! heartbeat, the renewal of the session, and the reconnect with a back-off. It never touches a clock but `tokio::time`, so a test
//! runs it with the time paused.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep_until, Instant};

use super::message::{Goodbye, GoodbyeReason, Message};
use super::socket::{ConnectRequest, Connector, Frame, Socket};
use super::subscription::{Endpoint, Subscription};
use super::time::parse_millis;
use super::{Event, StreamError};
use crate::{models, Client, Error};

/// The shortest wait before any reconnect, whatever the back-off setting, `Retry-After` or `goodbye.reconnect_after_ms` say (a `0`
/// is not a request to reconnect in a tight loop).
const MINIMUM_WAIT: Duration = Duration::from_millis(500);

/// The first wait before the session is asked to renew again after a failure; it doubles up to [`RENEWAL_RETRY_MAX`].
const RENEWAL_RETRY_BASE: Duration = Duration::from_secs(10);
const RENEWAL_RETRY_MAX: Duration = Duration::from_secs(120);

/// A session's answer for one endpoint: where to connect and the single-use ticket to connect with.
#[derive(Clone)]
pub struct Ticket {
    /// The address of the endpoint.
    pub url: String,
    /// The single-use credential of one connection.
    pub ticket: String,
    /// The WebSocket subprotocol to offer.
    pub subprotocol: String,
}

impl std::fmt::Debug for Ticket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ticket").field("url", &self.url).field("ticket", &"[redacted]").field("subprotocol", &self.subprotocol).finish()
    }
}

/// Opens a streaming session for an endpoint. A ticket works once, so the stream asks for a new one for every connection and every
/// renewal. The default asks the API (`POST /v1/streaming/sessions`); a test answers from memory.
#[async_trait]
pub trait SessionSource: Send + Sync + 'static {
    /// Opens a new session and answers the ticket of `endpoint`.
    async fn open(&self, endpoint: Endpoint) -> Result<Ticket, Error>;
}

pub(crate) struct ApiSessions(pub(crate) Client);

/// The ticket of `endpoint` in a session, or the reason the session has none. The session answers an endpoint only for a scope the
/// token has, and a `trading` endpoint only when an account carries orders and positions; a token of `stream:market` alone, or one whose
/// only account is a TradersPost Paper account (quotes only), gets a market endpoint and no trading endpoint.
fn ticket_of(client: &Client, endpoint: Endpoint, session: models::StreamingSession) -> Result<Ticket, Error> {
    let found = match endpoint {
        Endpoint::Market => session.endpoints.market,
        Endpoint::Trading => session.endpoints.trading,
    };

    match found {
        Some(found) => Ok(Ticket { url: client.gateway_address(&found.url)?, ticket: found.ticket, subprotocol: session.subprotocol }),
        None => Err(Error::Config(match endpoint {
            Endpoint::Market => "the session has no market endpoint: the token needs the stream:market scope".to_owned(),
            Endpoint::Trading => "the session has no trading endpoint: the token lacks the stream:trading scope, or none of its accounts carries orders and positions (TradersPost Paper carries quotes only; a broker's own paper account streams orders), so poll them over REST".to_owned(),
        })),
    }
}

#[async_trait]
impl SessionSource for ApiSessions {
    async fn open(&self, endpoint: Endpoint) -> Result<Ticket, Error> {
        let session = self.0.streaming().open().send().await?;

        ticket_of(&self.0, endpoint, session)
    }
}

/// How the stream behaves. The defaults are the protocol's.
#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) ping_interval: Duration,
    pub(crate) silence_timeout: Duration,
    pub(crate) renew_margin: Duration,
    pub(crate) backoff_base: Duration,
    pub(crate) backoff_max: Duration,
    pub(crate) stable_after: Duration,
    pub(crate) connect_timeout: Duration,
    pub(crate) send_timeout: Duration,
    pub(crate) reconnect_on_replaced: bool,
    pub(crate) jitter: Arc<dyn Fn() -> f64 + Send + Sync>,
}

/// What a caller asks of a running stream.
pub(crate) enum Command {
    Subscribe { id: String, subscription: Subscription },
    Unsubscribe { id: String },
    ModifySymbols { id: String, add: Vec<String>, remove: Vec<String> },
    Resync { id: String },
    Visible(bool),
}

struct Entry {
    id: String,
    subscription: Subscription,
    server_id: Option<String>,
}

enum Wait {
    /// The exponential back-off.
    Backoff,
    /// The server said how long: `Retry-After`.
    Exactly(Duration),
    /// The server said (`goodbye.reconnect_after_ms`): that long, and up to 1.5 times it again as jitter.
    Goodbye(Duration),
}

enum Outcome {
    Cancelled,
    Fatal(StreamError),
    Retry { reason: String, wait: Wait },
}

type Renewal = Pin<Box<dyn Future<Output = Result<Ticket, Error>> + Send>>;

pub(crate) struct Supervisor {
    pub(crate) endpoint: Endpoint,
    pub(crate) settings: Settings,
    pub(crate) sessions: Arc<dyn SessionSource>,
    pub(crate) connector: Arc<dyn Connector>,
    pub(crate) events: mpsc::Sender<Result<Event, StreamError>>,
    pub(crate) commands: mpsc::Receiver<Command>,
    pub(crate) cancel: watch::Receiver<bool>,
    pub(crate) subscriptions: Vec<(String, Subscription)>,
}

/// Waits until the stream is asked to stop, or its handle is gone. Cancel safe.
async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow() {
            return;
        }

        if cancel.changed().await.is_err() {
            return;
        }
    }
}

async fn pending_until(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => std::future::pending().await,
    }
}

async fn poll_renewal(renewal: &mut Option<Renewal>) -> Result<Ticket, Error> {
    match renewal {
        Some(renewal) => renewal.as_mut().await,
        None => std::future::pending().await,
    }
}

impl Supervisor {
    pub(crate) async fn run(self) {
        let Supervisor { endpoint, settings, sessions, connector, events, commands, mut cancel, subscriptions } = self;
        let mut state = State {
            endpoint,
            settings,
            sessions,
            connector,
            events,
            commands,
            subscriptions: subscriptions.into_iter().map(|(id, subscription)| Entry { id, subscription, server_id: None }).collect(),
            dropped: HashSet::new(),
            visible: true,
            counter: 0,
            unauthorized: 0,
        };
        // Counted from 0 for the back-off; the event says it from 1 (attempt 1 is the first reconnect).
        let mut attempt: u32 = 0;

        loop {
            if *cancel.borrow() {
                return;
            }

            let started = Instant::now();
            let outcome = state.cycle(&mut cancel).await;

            let (reason, wait) = match outcome {
                Outcome::Cancelled => return,
                Outcome::Fatal(error) => {
                    let _ = state.emit(&mut cancel, Err(error)).await;

                    return;
                }
                Outcome::Retry { reason, wait } => (reason, wait),
            };

            if started.elapsed() >= state.settings.stable_after {
                attempt = 0;
            }

            let delay = state.delay(attempt, wait);

            if !state.emit(&mut cancel, Ok(Event::Reconnecting { attempt: attempt.saturating_add(1), delay, reason })).await {
                return;
            }

            attempt = attempt.saturating_add(1);

            if !state.wait(&mut cancel, delay).await {
                return;
            }
        }
    }
}

struct State {
    endpoint: Endpoint,
    settings: Settings,
    sessions: Arc<dyn SessionSource>,
    connector: Arc<dyn Connector>,
    events: mpsc::Sender<Result<Event, StreamError>>,
    commands: mpsc::Receiver<Command>,
    subscriptions: Vec<Entry>,
    dropped: HashSet<String>,
    visible: bool,
    counter: u64,
    /// Handshakes refused with a 401 in a row: one is retried with a fresh session, the second ends the stream.
    unauthorized: u32,
}

impl State {
    /// Hands an event to the reader. Waits while the queue is full (the policy is the queue's: the stream stops reading the socket, so
    /// the server's own slow-consumer handling applies), and gives up when the stream is stopped or the reader is gone.
    async fn emit(&self, cancel: &mut watch::Receiver<bool>, item: Result<Event, StreamError>) -> bool {
        tokio::select! {
            sent = self.events.send(item) => sent.is_ok(),
            () = cancelled(cancel) => false,
        }
    }

    /// The wait before the next connection. Never shorter than `MINIMUM_WAIT` (nor than the back-off base): a server that says `0`, or a
    /// connection that closes at once, does not make a tight loop. What the server asks (`Retry-After`) is a lower bound for the
    /// back-off, never a shortcut under it.
    fn delay(&self, attempt: u32, wait: Wait) -> Duration {
        let jitter = (self.settings.jitter)().clamp(0.0, 1.0);
        let floor = self.settings.backoff_base.max(MINIMUM_WAIT);
        let backoff = || {
            let grown = self.settings.backoff_base.saturating_mul(2_u32.saturating_pow(attempt.min(20)));

            grown.min(self.settings.backoff_max) + self.settings.backoff_base.mul_f64(jitter)
        };

        match wait {
            Wait::Exactly(duration) => duration.max(backoff()),
            Wait::Goodbye(duration) => duration + duration.mul_f64(1.5 * jitter),
            Wait::Backoff => backoff(),
        }
        .max(floor)
    }

    /// When the renewal of the session is asked again after it failed: 10 seconds doubling to 2 minutes, plus jitter, and never
    /// sooner than the `Retry-After` of the answer.
    fn renewal_retry(&self, failures: u32, error: &Error) -> Duration {
        let jitter = (self.settings.jitter)().clamp(0.0, 1.0);
        let grown = RENEWAL_RETRY_BASE.saturating_mul(2_u32.saturating_pow(failures.min(20))).min(RENEWAL_RETRY_MAX) + RENEWAL_RETRY_BASE.mul_f64(jitter);
        let asked = match error {
            Error::Api(api) => api.retry_after.unwrap_or_default(),
            _ => Duration::ZERO,
        };

        grown.max(asked)
    }

    /// Sleeps for `duration` and keeps taking commands. False when the stream was stopped meanwhile.
    async fn wait(&mut self, cancel: &mut watch::Receiver<bool>, duration: Duration) -> bool {
        let until = Instant::now() + duration;

        loop {
            tokio::select! {
                () = sleep_until(until) => return true,
                () = cancelled(cancel) => return false,
                command = self.commands.recv() => match command {
                    Some(command) => { self.apply(command, false); }
                    None => return false,
                },
            }
        }
    }

    /// One connection: a session, a socket, and everything that happens on it until it ends.
    async fn cycle(&mut self, cancel: &mut watch::Receiver<bool>) -> Outcome {
        let endpoint = self.endpoint;
        let sessions = self.sessions.clone();

        let ticket = tokio::select! {
            opened = sessions.open(endpoint) => match opened {
                Ok(ticket) => ticket,
                Err(error) => return Self::refused_session(error),
            },
            () = cancelled(cancel) => return Outcome::Cancelled,
        };

        let request = ConnectRequest { url: ticket.url, subprotocol: ticket.subprotocol, ticket: ticket.ticket };
        let connector = self.connector.clone();
        let timeout = self.settings.connect_timeout;

        let mut socket = tokio::select! {
            connected = tokio::time::timeout(timeout, connector.connect(&request)) => match connected {
                Err(_) => return Outcome::Retry { reason: "the connection timed out".to_owned(), wait: Wait::Backoff },
                Ok(Err(error)) => return self.refused_connection(error),
                Ok(Ok(socket)) => socket,
            },
            () = cancelled(cancel) => return Outcome::Cancelled,
        };

        let outcome = self.serve(socket.as_mut(), cancel).await;
        socket.close().await;

        outcome
    }

    /// True for a refusal that asking again cannot fix: a client error other than a timeout, "too early" and the rate limit (a revoked
    /// or wrong token, a plan without the stream, a scope that is missing, an account that cannot stream), and a client that is not
    /// set up right.
    fn cannot_be_fixed_by_asking_again(error: &Error) -> bool {
        match error {
            Error::Config(_) => true,
            Error::Api(api) => matches!(api.status, 400..=499) && !matches!(api.status, 408 | 425 | 429),
            _ => false,
        }
    }

    fn refused_session(error: Error) -> Outcome {
        let wait = match &error {
            Error::Api(api) => api.retry_after.map_or(Wait::Backoff, Wait::Exactly),
            _ => Wait::Backoff,
        };

        if Self::cannot_be_fixed_by_asking_again(&error) {
            Outcome::Fatal(StreamError::Session(error))
        } else {
            Outcome::Retry { reason: format!("the session could not be opened: {error}"), wait }
        }
    }

    /// A refused handshake: a client error stops the stream, except 408 and 429 (wait, then connect again) and a first 401, which gets
    /// one more try with a fresh session (the ticket may only have gone stale); a second 401 in a row stops it.
    fn refused_connection(&mut self, error: super::socket::ConnectError) -> Outcome {
        let unauthorized = error.status == Some(401);

        if !unauthorized {
            self.unauthorized = 0;
        }

        match error.status {
            Some(401) if self.unauthorized == 0 => {
                self.unauthorized = 1;

                Outcome::Retry { reason: error.message, wait: Wait::Backoff }
            }
            Some(status @ 400..=499) if !matches!(status, 408 | 429) => Outcome::Fatal(StreamError::Handshake { status, message: error.message }),
            Some(408 | 429 | 503) => Outcome::Retry { reason: error.message, wait: error.retry_after.map_or(Wait::Backoff, Wait::Exactly) },
            _ => Outcome::Retry { reason: error.message, wait: Wait::Backoff },
        }
    }

    fn next_id(&mut self, prefix: &str) -> String {
        self.counter += 1;

        format!("{prefix}{}", self.counter)
    }

    /// Applies a command to what the stream holds, and answers what to send now when the socket is up.
    fn apply(&mut self, command: Command, live: bool) -> Vec<Value> {
        match command {
            Command::Subscribe { id, subscription } => {
                let sent = live.then(|| subscription.command(&id));
                self.subscriptions.push(Entry { id, subscription, server_id: None });

                sent.into_iter().collect()
            }
            Command::Unsubscribe { id } => {
                let Some(position) = self.subscriptions.iter().position(|entry| entry.id == id) else {
                    return Vec::new();
                };
                let entry = self.subscriptions.remove(position);

                match entry.server_id {
                    Some(server_id) if live => vec![json!({ "op": "unsubscribe", "id": self.next_id("u"), "subscription_id": server_id })],
                    None if live => {
                        self.dropped.insert(id);

                        Vec::new()
                    }
                    _ => Vec::new(),
                }
            }
            Command::ModifySymbols { id, add, remove } => {
                let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == id) else {
                    return Vec::new();
                };
                entry.subscription.add_symbols(&add, &remove);

                match entry.server_id.clone() {
                    Some(server_id) if live => vec![json!({ "op": "modify", "id": self.next_id("m"), "subscription_id": server_id, "add_symbols": add, "remove_symbols": remove })],
                    _ => Vec::new(),
                }
            }
            Command::Resync { id } => match self.subscriptions.iter().find(|entry| entry.id == id).and_then(|entry| entry.server_id.clone()) {
                Some(server_id) if live => vec![json!({ "op": "resync", "id": self.next_id("y"), "subscription_id": server_id })],
                _ => Vec::new(),
            },
            Command::Visible(visible) => {
                self.visible = visible;

                if live {
                    vec![json!({ "op": "visibility", "state": if visible { "visible" } else { "hidden" } })]
                } else {
                    Vec::new()
                }
            }
        }
    }

    async fn send(&self, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>, command: &Value) -> Result<(), Outcome> {
        let text = command.to_string();
        let timeout = self.settings.send_timeout;

        tokio::select! {
            sent = tokio::time::timeout(timeout, socket.send(text)) => match sent {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(Outcome::Retry { reason: format!("sending failed: {error}"), wait: Wait::Backoff }),
                Err(_) => Err(Outcome::Retry { reason: "sending timed out".to_owned(), wait: Wait::Backoff }),
            },
            () = cancelled(cancel) => Err(Outcome::Cancelled),
        }
    }

    /// When to renew the session that ends at `expires_at`, by the server's own clock: how long it has left at `ts`.
    fn renew_at(&self, ts: &str, expires_at: &str) -> Option<Instant> {
        let left = parse_millis(expires_at)? - parse_millis(ts)?;

        if left <= 0 {
            return None;
        }

        let left = Duration::from_millis(left as u64);
        let wait = if left > self.settings.renew_margin { left - self.settings.renew_margin } else { left / 2 };

        Some(Instant::now() + wait)
    }

    async fn serve(&mut self, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>) -> Outcome {
        for entry in &mut self.subscriptions {
            entry.server_id = None;
        }

        self.dropped.clear();

        let mut last_seen = Instant::now();
        let mut next_ping = last_seen + self.settings.ping_interval;
        let mut renew_at: Option<Instant> = None;
        let mut renewal: Option<Renewal> = None;
        let mut live = false;
        let mut goodbye: Option<Goodbye> = None;
        let mut pings: u64 = 0;
        let mut renewal_failures: u32 = 0;

        loop {
            let silent_at = last_seen + self.settings.silence_timeout;

            tokio::select! {
                () = cancelled(cancel) => return Outcome::Cancelled,
                frame = socket.recv() => {
                    last_seen = Instant::now();

                    match frame {
                        Err(error) => return Outcome::Retry { reason: format!("the connection failed: {error}"), wait: Wait::Backoff },
                        Ok(Frame::Activity) => {}
                        Ok(Frame::Close(code)) => return self.closed(code, goodbye.as_ref()),
                        Ok(Frame::Text(text)) => {
                            let message = Message::parse(&text);

                            if let Message::Goodbye(found) = &message {
                                goodbye = Some(found.clone());
                            }

                            if let Err(outcome) = self.before_delivery(&message, socket, cancel, &mut live, &mut renew_at).await {
                                return outcome;
                            }

                            if !self.emit(cancel, Ok(Event::Message(message))).await {
                                return Outcome::Cancelled;
                            }
                        }
                    }
                }
                () = sleep_until(next_ping) => {
                    pings += 1;
                    next_ping = Instant::now() + self.settings.ping_interval;

                    if let Err(outcome) = self.send(socket, cancel, &json!({ "op": "ping", "id": format!("p{pings}") })).await {
                        return outcome;
                    }
                }
                () = sleep_until(silent_at) => {
                    return Outcome::Retry { reason: format!("nothing was received for {} seconds", self.settings.silence_timeout.as_secs()), wait: Wait::Backoff };
                }
                () = pending_until(if renewal.is_none() { renew_at } else { None }) => {
                    renew_at = None;
                    let sessions = self.sessions.clone();
                    let endpoint = self.endpoint;
                    renewal = Some(Box::pin(async move { sessions.open(endpoint).await }));
                }
                opened = poll_renewal(&mut renewal) => {
                    renewal = None;

                    match opened {
                        Ok(ticket) => {
                            renewal_failures = 0;
                            let id = self.next_id("r");

                            if let Err(outcome) = self.send(socket, cancel, &json!({ "op": "reauthorize", "id": id, "ticket": ticket.ticket })).await {
                                return outcome;
                            }
                        }
                        Err(error) => {
                            // Asked again with a back-off, and not at all when asking again cannot help (a revoked token): the
                            // session then ends on its own and the reconnect says why.
                            renew_at = (!Self::cannot_be_fixed_by_asking_again(&error)).then(|| Instant::now() + self.renewal_retry(renewal_failures, &error));
                            renewal_failures = renewal_failures.saturating_add(1);

                            if !self.emit(cancel, Ok(Event::RenewalFailed { reason: error.to_string() })).await {
                                return Outcome::Cancelled;
                            }
                        }
                    }
                }
                command = self.commands.recv() => match command {
                    None => return Outcome::Cancelled,
                    Some(command) => {
                        for sent in self.apply(command, live) {
                            if let Err(outcome) = self.send(socket, cancel, &sent).await {
                                return outcome;
                            }
                        }
                    }
                },
            }
        }
    }

    /// What the stream does about a message before it is handed to the reader: subscribe after `hello`, keep the server's ids of the
    /// subscriptions, schedule the renewal of the session.
    async fn before_delivery(&mut self, message: &Message, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>, live: &mut bool, renew_at: &mut Option<Instant>) -> Result<(), Outcome> {
        match message {
            Message::Hello(hello) => {
                *live = true;
                self.unauthorized = 0;
                *renew_at = self.renew_at(&hello.ts, &hello.expires_at);
                let mut commands: Vec<Value> = self.subscriptions.iter().map(|entry| entry.subscription.command(&entry.id)).collect();

                if !self.visible {
                    commands.push(json!({ "op": "visibility", "state": "hidden" }));
                }

                for command in commands {
                    self.send(socket, cancel, &command).await?;
                }
            }
            Message::Reauthorized(reauthorized) => {
                *renew_at = self.renew_at(&reauthorized.ts, &reauthorized.expires_at);
            }
            Message::Subscribed(subscribed) => {
                if self.dropped.remove(&subscribed.id) {
                    let command = json!({ "op": "unsubscribe", "id": self.next_id("u"), "subscription_id": subscribed.subscription_id });
                    self.send(socket, cancel, &command).await?;
                } else if let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == subscribed.id) {
                    entry.server_id = Some(subscribed.subscription_id.clone());
                }
            }
            _ => {}
        }

        Ok(())
    }

    /// What the close of the socket means, by its code and the `goodbye` before it.
    fn closed(&self, code: Option<u16>, goodbye: Option<&Goodbye>) -> Outcome {
        let replaced = code == Some(4409) || (code.is_none() && goodbye.is_some_and(|goodbye| goodbye.reason == GoodbyeReason::Replaced));
        let removed = code == Some(4403) || goodbye.is_some_and(|goodbye| goodbye.reason == GoodbyeReason::AccessRemoved);

        if removed {
            return Outcome::Fatal(StreamError::AccessRemoved);
        }

        match code {
            Some(4400) => return Outcome::Fatal(StreamError::Protocol),
            Some(4410) => return Outcome::Fatal(StreamError::Idle),
            _ => {}
        }

        if replaced && !self.settings.reconnect_on_replaced {
            return Outcome::Fatal(StreamError::Replaced);
        }

        let wait = goodbye.and_then(|goodbye| goodbye.reconnect_after_ms).map_or(Wait::Backoff, |ms| Wait::Goodbye(Duration::from_millis(ms)));
        let reason = code.map_or_else(|| "the connection closed".to_owned(), |code| format!("the server closed the connection ({code})"));

        Outcome::Retry { reason, wait }
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use std::time::Duration;

    use reqwest::header::HeaderMap;
    use serde_json::json;
    use tokio::time::Instant;

    use super::super::socket::ConnectError;
    use super::super::testing::FakeGateway;
    use super::super::{Endpoint, Event, StreamError, StreamHandle, Subscription};
    use crate::error::ApiError;
    use crate::{Client, Error};

    fn api(status: u16, retry_after: Option<&str>) -> Error {
        let mut headers = HeaderMap::new();

        if let Some(value) = retry_after {
            headers.insert(reqwest::header::RETRY_AFTER, value.parse().unwrap());
        }

        Error::Api(Box::new(ApiError::from_parts(status, headers, br#"{"type":"about:blank","title":"x","status":0,"code":"x"}"#)))
    }

    /// What `POST /v1/streaming/sessions` answers for a token whose only account is a TradersPost Paper account: the account is listed
    /// with the `quotes` channel only, and only the market endpoint is open.
    fn market_only_session() -> crate::models::StreamingSession {
        serde_json::from_value(json!({
            "subprotocol": "traderspost.v1",
            "endpoints": { "market": { "url": "wss://api.traderspost.io/stream/market", "ticket": "t-market", "expires_at": "2026-01-02T15:05:00Z" } },
            "accounts": [{ "connection_account_id": "paper-1", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost", "name": "Paper", "channels": ["quotes"] }],
            "limits": { "max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 }
        }))
        .unwrap()
    }

    #[test]
    fn a_paper_only_session_with_no_trading_endpoint_gives_the_market_ticket_and_a_clear_error_for_trading() {
        let client = Client::builder().token("test-token").build().unwrap();

        let session = market_only_session();
        assert_eq!(session.accounts.len(), 1, "the Paper account is listed");
        let ticket = super::ticket_of(&client, Endpoint::Market, session).unwrap();
        assert_eq!(ticket.url, "wss://api.traderspost.io/stream/market");
        assert_eq!(ticket.ticket, "t-market");
        assert_eq!(ticket.subprotocol, "traderspost.v1");

        let error = super::ticket_of(&client, Endpoint::Trading, market_only_session()).unwrap_err();
        let Error::Config(message) = &error else { panic!("{error:?}") };
        assert!(message.contains("no trading endpoint") && message.contains("none of its accounts carries orders and positions") && !message.contains("cannot stream"), "{message}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_trading_stream_with_no_trading_endpoint_ends_with_a_session_error_and_does_not_retry() {
        let client = Client::builder().token("test-token").build().unwrap();
        let gateway = FakeGateway::new();
        let session = market_only_session();
        gateway.fail_next_session(super::ticket_of(&client, Endpoint::Trading, session).unwrap_err());
        let mut handle = gateway.apply(client.stream(Endpoint::Trading)).subscribe(Subscription::orders_and_positions()).connect().unwrap();

        assert!(matches!(handle.next().await, Some(Err(StreamError::Session(Error::Config(_))))));
        assert!(handle.next().await.is_none(), "the stream ended");
        assert_eq!(gateway.sessions_opened(), 0, "it did not reconnect");
    }

    fn stream(gateway: &FakeGateway) -> StreamHandle {
        let client = Client::builder().token("test-token").build().unwrap();

        gateway.apply(client.stream(Endpoint::Market)).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap()
    }

    async fn reconnecting(stream: &mut StreamHandle) -> (u32, Duration) {
        loop {
            match stream.next().await {
                Some(Ok(Event::Reconnecting { attempt, delay, .. })) => return (attempt, delay),
                Some(Ok(_)) => {}
                other => panic!("expected a reconnect, got {other:?}"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_from_the_server_or_a_zero_backoff_is_never_a_tight_loop() {
        // A clean close right after connecting.
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        gateway.peer().await.close(1000);
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_secs(1), "{delay:?}");

        // `reconnect_after_ms: 0` in a goodbye.
        let peer = gateway.peer().await;
        peer.hello();
        peer.send(&json!({ "type": "goodbye", "ts": "2026-01-02T15:04:06Z", "reason": "going_away", "reconnect_after_ms": 0 }));
        peer.close(4503);
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_millis(500), "{delay:?}");

        // `Retry-After: 0` of a refused handshake.
        gateway.refuse_next(ConnectError { message: "busy".into(), status: Some(503), retry_after: Some(Duration::ZERO) });
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_millis(500), "{delay:?}");

        // `Retry-After: 0` of a refused session, and a back-off set to zero.
        let client = Client::builder().token("test-token").build().unwrap();
        let gateway = FakeGateway::new();
        gateway.fail_next_session(api(503, Some("0")));
        let mut handle = gateway.apply(client.stream(Endpoint::Market)).backoff(Duration::ZERO, Duration::ZERO).connect().unwrap();
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_millis(500), "{delay:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn immediate_closes_take_time_and_the_wait_grows_until_a_connection_stays_up() {
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        let started = Instant::now();
        let mut delays = Vec::new();

        for _ in 0..4 {
            gateway.peer().await.close(1000);
            delays.push(reconnecting(&mut handle).await.1.as_secs());
        }

        assert_eq!(delays, [1, 2, 4, 8]);
        // The fifth connection is made after the fourth wait: the clock moved by the sum of the waits before it.
        gateway.peer().await;
        assert!(started.elapsed() >= Duration::from_secs(1 + 2 + 4 + 8));
        assert_eq!(gateway.sessions_opened(), 5, "one session request per connection");
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_session_is_asked_again_only_when_asking_again_can_help() {
        for status in [400, 401, 402, 403, 404, 409, 422] {
            let gateway = FakeGateway::new();
            gateway.fail_next_session(api(status, None));
            let mut handle = stream(&gateway);

            assert!(matches!(handle.next().await, Some(Err(StreamError::Session(_)))), "{status} ends the stream");
            assert!(handle.next().await.is_none());
            assert_eq!(gateway.sessions_opened(), 0, "{status}: no second request");
        }

        for (status, retry_after, at_least) in [(429, Some("7"), 7), (503, Some("9"), 9), (500, None, 1), (408, None, 1)] {
            let gateway = FakeGateway::new();
            gateway.fail_next_session(api(status, retry_after));
            let mut handle = stream(&gateway);

            let (attempt, delay) = reconnecting(&mut handle).await;

            assert_eq!(attempt, 1);
            assert!(delay >= Duration::from_secs(at_least), "{status}: {delay:?}");
            let started = Instant::now();
            gateway.peer().await;
            assert!(started.elapsed() >= delay - Duration::from_millis(1), "{status}: the next session waited {delay:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_handshake_refused_for_a_reason_that_stays_ends_the_stream() {
        for status in [400, 402, 403, 404, 409, 422, 425] {
            let gateway = FakeGateway::new();
            gateway.refuse_next(ConnectError { message: "refused".into(), status: Some(status), retry_after: None });
            let mut handle = stream(&gateway);

            assert!(matches!(handle.next().await, Some(Err(StreamError::Handshake { .. }))), "{status}");
            assert_eq!(gateway.sessions_opened(), 1);
        }

        for status in [408, 429, 502, 503] {
            let gateway = FakeGateway::new();
            gateway.refuse_next(ConnectError { message: "refused".into(), status: Some(status), retry_after: None });
            let mut handle = stream(&gateway);

            reconnecting(&mut handle).await;
        }
    }

    fn quiet(gateway: &FakeGateway) -> StreamHandle {
        let client = Client::builder().token("test-token").build().unwrap();

        gateway
            .apply(client.stream(Endpoint::Market))
            .subscribe(Subscription::quotes(["AAPL"]))
            .ping_interval(Duration::from_secs(100_000))
            .silence_timeout(Duration::from_secs(1_000_000))
            .connect()
            .unwrap()
    }

    async fn renewal_failed(stream: &mut StreamHandle) -> Instant {
        loop {
            match stream.next().await {
                Some(Ok(Event::RenewalFailed { .. })) => return Instant::now(),
                Some(Ok(_)) => {}
                other => panic!("expected a failed renewal, got {other:?}"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_renewal_is_asked_again_with_a_growing_wait_and_honors_retry_after() {
        let gateway = FakeGateway::new();
        let mut handle = quiet(&gateway);
        let server = gateway.peer().await;
        server.hello();
        for error in [api(500, None), api(500, None), api(500, None), api(429, Some("300"))] {
            gateway.fail_next_session(error);
        }

        let mut moments = Vec::new();
        for _ in 0..4 {
            moments.push(renewal_failed(&mut handle).await);
        }
        let gaps: Vec<u64> = moments.windows(2).map(|pair| (pair[1] - pair[0]).as_secs()).collect();

        assert_eq!(gaps, [10, 20, 40], "10 seconds doubling");
        assert_eq!(gateway.sessions_opened(), 1, "only the connection's own session was opened until a renewal worked");

        // The wait after the 429 is the 300 seconds it asked.
        gateway.fail_next_session(api(500, None));
        let after = renewal_failed(&mut handle).await;
        assert!(after - moments[3] >= Duration::from_secs(300), "{:?}", after - moments[3]);
        drop(server);
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewal_refused_for_a_reason_that_stays_is_not_asked_again() {
        let gateway = FakeGateway::new();
        let mut handle = quiet(&gateway);
        let server = gateway.peer().await;
        server.hello();
        gateway.fail_next_session(api(401, None));

        renewal_failed(&mut handle).await;

        let more = tokio::time::timeout(Duration::from_secs(3600), handle.next()).await;
        assert!(more.is_err(), "no further event, no further request: {more:?}");
        assert_eq!(gateway.sessions_opened(), 1);
        drop(server);
    }

    fn refuse(gateway: &FakeGateway, status: u16) {
        gateway.refuse_next(ConnectError { message: "refused".into(), status: Some(status), retry_after: None });
    }

    #[tokio::test(start_paused = true)]
    async fn a_handshake_401_gets_one_retry_with_a_fresh_session_and_a_second_ends_the_stream() {
        // 401, then it works: one retry, with a new session (ticket t2).
        let gateway = FakeGateway::new();
        refuse(&gateway, 401);
        let mut handle = stream(&gateway);
        reconnecting(&mut handle).await;
        let peer = gateway.peer().await;
        assert_eq!(peer.request().ticket, "t2");
        assert_eq!(gateway.sessions_opened(), 2);

        // Two in a row end it.
        let gateway = FakeGateway::new();
        refuse(&gateway, 401);
        refuse(&gateway, 401);
        let mut handle = stream(&gateway);
        reconnecting(&mut handle).await;
        assert!(matches!(handle.next().await, Some(Err(StreamError::Handshake { status: 401, .. }))));
        assert_eq!(gateway.sessions_opened(), 2, "no third session");

        // A connection that reached hello gives the one retry back.
        let gateway = FakeGateway::new();
        refuse(&gateway, 401);
        let mut handle = stream(&gateway);
        reconnecting(&mut handle).await;
        let peer = gateway.peer().await;
        peer.hello();
        loop {
            if let Some(Ok(Event::Message(_))) = handle.next().await {
                break;
            }
        }
        peer.close(1006);
        reconnecting(&mut handle).await;
        refuse(&gateway, 401);
        reconnecting(&mut handle).await;
        gateway.peer().await;
    }
}
