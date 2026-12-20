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
use crate::{Client, Error};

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

#[async_trait]
impl SessionSource for ApiSessions {
    async fn open(&self, endpoint: Endpoint) -> Result<Ticket, Error> {
        let session = self.0.streaming().open().send().await?;
        let found = match endpoint {
            Endpoint::Market => session.endpoints.market,
            Endpoint::Trading => session.endpoints.trading,
        };

        match found {
            Some(found) => Ok(Ticket { url: self.0.gateway_address(&found.url)?, ticket: found.ticket, subprotocol: session.subprotocol }),
            None => Err(Error::Config(format!("the token cannot open the {} endpoint: it needs the stream:{} scope", endpoint.as_str(), endpoint.as_str()))),
        }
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

    fn delay(&self, attempt: u32, wait: Wait) -> Duration {
        let jitter = (self.settings.jitter)().clamp(0.0, 1.0);

        match wait {
            Wait::Exactly(duration) => duration,
            Wait::Goodbye(duration) => duration + duration.mul_f64(1.5 * jitter),
            Wait::Backoff => {
                let grown = self.settings.backoff_base.saturating_mul(2_u32.saturating_pow(attempt.min(20)));

                grown.min(self.settings.backoff_max) + self.settings.backoff_base.mul_f64(jitter)
            }
        }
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
                Ok(Err(error)) => return Self::refused_connection(error),
                Ok(Ok(socket)) => socket,
            },
            () = cancelled(cancel) => return Outcome::Cancelled,
        };

        let outcome = self.serve(socket.as_mut(), cancel).await;
        socket.close().await;

        outcome
    }

    fn refused_session(error: Error) -> Outcome {
        let (fatal, wait) = match &error {
            Error::Config(_) => (true, Wait::Backoff),
            Error::Api(api) => (matches!(api.status, 400 | 401 | 403 | 404 | 422), api.retry_after.map_or(Wait::Backoff, Wait::Exactly)),
            _ => (false, Wait::Backoff),
        };

        if fatal {
            Outcome::Fatal(StreamError::Session(error))
        } else {
            Outcome::Retry { reason: format!("the session could not be opened: {error}"), wait }
        }
    }

    fn refused_connection(error: super::socket::ConnectError) -> Outcome {
        match error.status {
            Some(status @ (400 | 403 | 404)) => Outcome::Fatal(StreamError::Handshake { status, message: error.message }),
            Some(429 | 503) => Outcome::Retry { reason: error.message, wait: error.retry_after.map_or(Wait::Backoff, Wait::Exactly) },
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
                            let id = self.next_id("r");

                            if let Err(outcome) = self.send(socket, cancel, &json!({ "op": "reauthorize", "id": id, "ticket": ticket.ticket })).await {
                                return outcome;
                            }
                        }
                        Err(error) => {
                            renew_at = Some(Instant::now() + Duration::from_secs(10));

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
