//! The loop that keeps one endpoint connected: a new session and a new ticket for every connection, `hello`, the subscriptions, the
//! heartbeat, the renewal of the session, and the reconnect with a back-off. It never touches a clock but `tokio::time`, so a test
//! runs it with the time paused.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::HeaderMap;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep_until, Instant};

use super::message::{AccessChanged, StreamAccount};
use super::subscription::Narrowed;
use super::message::{Goodbye, GoodbyeReason, Message};
use super::socket::{ConnectRequest, Connector, Frame, Socket};
use super::subscription::{Endpoint, Subscription};
use super::time::parse_millis;
use super::{Event, StreamError};
use crate::{models, ApiError, Client, Error};

/// The shortest wait before any reconnect, whatever the back-off setting, `Retry-After` or `goodbye.reconnect_after_ms` say (a `0`
/// is not a request to reconnect in a tight loop).
const MINIMUM_WAIT: Duration = Duration::from_secs(1);

/// The longest the stream waits because the server asked (`Retry-After`, one hour): a hostile one of ten years must not stall it.
const LONGEST_RETRY_AFTER: Duration = Duration::from_secs(3600);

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

/// The gateway takes 20 commands of a connection at once and then 10 a second (pings aside), refuses the rest and closes the socket
/// (4429) after 50 refusals in a row. The stream stays under that: 15 at once, then one every 125 ms.
const COMMAND_BURST: u32 = 15;
const COMMAND_EVERY: Duration = Duration::from_millis(125);

/// A command that waits for its turn.
enum Outgoing {
    Command(Value),
    /// Made when it is written, from the subscription as it is then; nothing when it is gone by then.
    Subscribe(String),
}

/// The commands of one connection that are not written yet, and how many may be now.
struct Line {
    waiting: VecDeque<Outgoing>,
    left: u32,
    /// When the last of `left` was earned.
    since: Instant,
}

impl Line {
    fn new() -> Line {
        Line { waiting: VecDeque::new(), left: COMMAND_BURST, since: Instant::now() }
    }

    fn take(&mut self) -> bool {
        let now = Instant::now();
        let earned = u32::try_from((now - self.since).as_millis() / COMMAND_EVERY.as_millis()).unwrap_or(u32::MAX);
        self.left = self.left.saturating_add(earned).min(COMMAND_BURST);
        // A full allowance earns nothing.
        self.since = if self.left == COMMAND_BURST { now } else { self.since + COMMAND_EVERY * earned };

        if self.left == 0 {
            return false;
        }

        self.left -= 1;

        true
    }

    /// When the next command may be written, while one waits.
    fn next_at(&self) -> Option<Instant> {
        (!self.waiting.is_empty()).then(|| self.since + COMMAND_EVERY)
    }
}

/// The shortest wait before a session is renewed.
const MIN_RENEW_WAIT: Duration = Duration::from_secs(10);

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
    /// Some connection was sent it.
    sent: bool,
    /// Nothing of it is left: it was sent as it was, so that the refusal says why, and is not held after this connection.
    given_up: bool,
    server_id: Option<String>,
    /// Its `subscribe` waits for its turn.
    pending: bool,
    /// What the gateway holds of its symbols on this connection, as far as it has answered: those of the `subscribe`, changed by
    /// each `modify` it took.
    sent_symbols: Vec<String>,
    /// The gateway refused it on this connection.
    refused: bool,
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
    Retry { reason: String, wait: Wait, error: Option<Arc<Error>> },
    /// A command could not be written: the close that broke it may still wait to be read.
    Unsent { reason: String },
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
            subscriptions: subscriptions.into_iter().map(|(id, subscription)| Entry { id, subscription, server_id: None, sent_symbols: Vec::new(), refused: false, pending: false, sent: false, given_up: false }).collect(),
            dropped: HashSet::new(),
            modifying: HashMap::new(),
            access: Access::default(),
            moot: HashSet::new(),
            visible: true,
            counter: 0,
            unauthorized: 0,
            connected: false,
            greeted_at: None,
        };
        // Counted from 0 for the back-off; the event says it from 1 (attempt 1 is the first reconnect).
        let mut attempt: u32 = 0;

        loop {
            if *cancel.borrow() {
                return;
            }

            state.greeted_at = None;
            let outcome = state.cycle(&mut cancel).await;

            let (reason, wait, error) = match outcome {
                Outcome::Cancelled => return,
                Outcome::Fatal(error) => {
                    // The stream is over: from here on a command is refused, also while the reader has not taken the error yet.
                    state.commands.close();
                    let _ = state.emit(&mut cancel, Err(error)).await;

                    return;
                }
                Outcome::Retry { reason, wait, error } => (reason, wait, error),
                Outcome::Unsent { reason } => (reason, Wait::Backoff, None),
            };

            // Counted from `hello`: an attempt that only took long to fail was never up.
            if state.greeted_at.is_some_and(|at| at.elapsed() >= state.settings.stable_after) {
                attempt = 0;
            }

            let delay = state.delay(attempt, wait);

            if !state.emit(&mut cancel, Ok(Event::Reconnecting { attempt: attempt.saturating_add(1), delay, reason, error })).await {
                return;
            }

            attempt = attempt.saturating_add(1);

            if !state.wait(&mut cancel, delay).await {
                return;
            }
        }
    }
}

/// A `modify` that was sent and not yet answered.
struct Change {
    subscription: String,
    /// Which was sent first.
    number: u64,
    add: Vec<String>,
    remove: Vec<String>,
}

/// Which accounts the gateway has said may be streamed, so that one it took away is not asked for again: it refuses a whole
/// `subscribe` that names one, and that would end the stream.
#[derive(Default)]
struct Access {
    /// Each account and mode that may be streamed now.
    open: HashSet<(String, String)>,
    /// The accounts some `hello` or `access.changed` listed: any other id is the gateway's to refuse.
    listed: HashSet<String>,
}

impl Access {
    /// Takes the accounts of a `hello` and answers those listed before that it leaves out.
    fn greeted(&mut self, accounts: &[StreamAccount]) -> HashSet<String> {
        self.open.clear();

        for account in accounts {
            self.open.insert((account.connection_account_id.clone(), format!("{:?}", account.mode)));
        }

        let gone = self.listed.iter().filter(|id| !self.open.iter().any(|(open, _)| open == *id)).cloned().collect();
        self.listed.extend(self.open.iter().map(|(id, _)| id.clone()));

        gone
    }

    /// Takes an `access.changed` and answers the accounts of which no mode is left.
    fn changed(&mut self, changed: &AccessChanged) -> HashSet<String> {
        for added in &changed.added {
            self.open.insert((added.connection_account_id.clone(), format!("{:?}", added.mode)));
            self.listed.insert(added.connection_account_id.clone());
        }

        for removed in &changed.removed {
            self.open.remove(&(removed.connection_account_id.clone(), format!("{:?}", removed.mode)));
        }

        changed.removed.iter().map(|removed| removed.connection_account_id.clone()).filter(|id| !self.open.iter().any(|(open, _)| open == id)).collect()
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
    /// The modifies sent on this connection that have no answer yet, by their id.
    modifying: HashMap<String, Change>,
    access: Access,
    /// The subscribes without an answer when `access.changed` took one of their accounts: their refusal is explained by it.
    moot: HashSet<String>,
    visible: bool,
    counter: u64,
    /// Handshakes refused with a 401 in a row: one is retried with a fresh session, the second ends the stream.
    unauthorized: u32,
    /// A connection said hello: from then on a token provider that fails is waited out.
    connected: bool,
    /// When the connection of this attempt said hello.
    greeted_at: Option<Instant>,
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
            Wait::Exactly(duration) => duration.min(LONGEST_RETRY_AFTER).max(backoff()),
            Wait::Goodbye(duration) => {
                let duration = duration.min(LONGEST_RETRY_AFTER);

                (duration + duration.mul_f64(1.5 * jitter)).max(backoff())
            }
            Wait::Backoff => backoff(),
        }
        .max(floor)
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
                Err(error) => return self.refused_session(error),
            },
            () = cancelled(cancel) => return Outcome::Cancelled,
        };

        let request = ConnectRequest { url: ticket.url, subprotocol: ticket.subprotocol, ticket: ticket.ticket };
        let connector = self.connector.clone();
        let timeout = self.settings.connect_timeout;

        let mut socket = tokio::select! {
            connected = tokio::time::timeout(timeout, connector.connect(&request)) => match connected {
                Err(_) => return Outcome::Retry { reason: "the connection timed out".to_owned(), wait: Wait::Backoff, error: None },
                Ok(Err(error)) => return self.refused_connection(error),
                Ok(Ok(socket)) => socket,
            },
            () = cancelled(cancel) => return Outcome::Cancelled,
        };

        let mut goodbye = None;
        let outcome = match self.serve(socket.as_mut(), cancel, &mut goodbye).await {
            Outcome::Unsent { reason } => self.unsent(socket.as_mut(), reason, goodbye).await,
            outcome => outcome,
        };

        // A stream that is over refuses commands from here: closing the socket takes a while, and a subscribe taken now is never sent.
        if matches!(outcome, Outcome::Fatal(_)) {
            self.commands.close();
        }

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

    fn refused_session(&self, error: Error) -> Outcome {
        let wait = match &error {
            Error::Api(api) => api.retry_after.map_or(Wait::Backoff, Wait::Exactly),
            _ => Wait::Backoff,
        };

        let first_token = matches!(error, Error::TokenProvider { .. }) && !self.connected;

        if first_token || Self::cannot_be_fixed_by_asking_again(&error) {
            Outcome::Fatal(StreamError::Session(error))
        } else {
            Outcome::Retry { reason: format!("the session could not be opened: {error}"), wait, error: Some(Arc::new(error)) }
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

                // The notice says it was authentication, for who watches the reconnects.
                let mut refusal = ApiError::from_parts(401, HeaderMap::new(), &[]);
                refusal.message = error.message.clone();
                refusal.retry_after = error.retry_after;

                Outcome::Retry { reason: error.message, wait: error.retry_after.map_or(Wait::Backoff, Wait::Exactly), error: Some(Arc::new(Error::Api(Box::new(refusal)))) }
            }
            Some(status @ 400..=499) if !matches!(status, 408 | 429) => Outcome::Fatal(StreamError::Handshake { status, message: error.message }),
            Some(408 | 429 | 503) => Outcome::Retry { reason: error.message, wait: error.retry_after.map_or(Wait::Backoff, Wait::Exactly), error: None },
            _ => Outcome::Retry { reason: error.message, wait: Wait::Backoff, error: None },
        }
    }

    fn next_id(&mut self, prefix: &str) -> String {
        self.counter += 1;

        format!("{prefix}{}", self.counter)
    }

    /// Applies a command to what the stream holds, and answers what to send when the socket is up.
    fn apply(&mut self, command: Command, live: bool) -> Vec<Outgoing> {
        match command {
            Command::Subscribe { id, subscription } => {
                let pending = live && !subscription.waits_for_symbols();
                let sent = pending.then(|| Outgoing::Subscribe(id.clone()));
                self.subscriptions.push(Entry { id, subscription, server_id: None, sent_symbols: Vec::new(), refused: false, pending, sent: false, given_up: false });

                sent.into_iter().collect()
            }
            Command::Unsubscribe { id } => {
                let Some(position) = self.subscriptions.iter().position(|entry| entry.id == id) else {
                    return Vec::new();
                };
                let entry = self.subscriptions.remove(position);

                match entry.server_id {
                    Some(server_id) if live => vec![Outgoing::Command(json!({ "op": "unsubscribe", "id": self.next_id("u"), "subscription_id": server_id }))],
                    // One that was never written needs no command: it is gone, and its turn writes nothing.
                    None if live && !entry.pending => {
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
                let before = entry.subscription.symbols().to_vec();
                entry.subscription.add_symbols(&add, &remove);

                match entry.server_id.clone() {
                    Some(server_id) if live => {
                        let id = entry.id.clone();

                        vec![Outgoing::Command(self.modify(id, &server_id, &add, &remove))]
                    }
                    // Refused: the gateway holds nothing to modify, so it is asked again with the changed symbols.
                    None if live && entry.refused && before != entry.subscription.symbols() && !entry.subscription.waits_for_symbols() => {
                        entry.refused = false;
                        entry.pending = true;

                        vec![Outgoing::Subscribe(entry.id.clone())]
                    }
                    // It had no symbol to subscribe with: now it has one.
                    None if live && !entry.pending && entry.sent_symbols.is_empty() && before.is_empty() && !entry.subscription.symbols().is_empty() => {
                        entry.pending = true;

                        vec![Outgoing::Subscribe(entry.id.clone())]
                    }
                    _ => Vec::new(),
                }
            }
            Command::Resync { id } => match self.subscriptions.iter().find(|entry| entry.id == id).and_then(|entry| entry.server_id.clone()) {
                Some(server_id) if live => vec![Outgoing::Command(json!({ "op": "resync", "id": self.next_id("y"), "subscription_id": server_id }))],
                _ => Vec::new(),
            },
            Command::Visible(visible) => {
                self.visible = visible;

                if live {
                    vec![Outgoing::Command(json!({ "op": "visibility", "state": if visible { "visible" } else { "hidden" } }))]
                } else {
                    Vec::new()
                }
            }
        }
    }

    /// The `modify` command, without a list that is empty (the gateway refuses one), and what it asks for under its id until it is
    /// answered.
    fn modify(&mut self, subscription: String, subscription_id: &str, add: &[String], remove: &[String]) -> Value {
        let id = self.next_id("m");
        let mut command = json!({ "op": "modify", "id": id, "subscription_id": subscription_id });

        if !add.is_empty() {
            command["add_symbols"] = json!(add);
        }

        if !remove.is_empty() {
            command["remove_symbols"] = json!(remove);
        }

        self.modifying.insert(id, Change { subscription, number: self.counter, add: add.to_vec(), remove: remove.to_vec() });

        command
    }

    async fn send(&self, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>, command: &Value) -> Result<(), Outcome> {
        let text = command.to_string();
        let timeout = self.settings.send_timeout;

        tokio::select! {
            sent = tokio::time::timeout(timeout, socket.send(text)) => match sent {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(Outcome::Unsent { reason: format!("sending failed: {error}") }),
                Err(_) => Err(Outcome::Unsent { reason: "sending timed out".to_owned() }),
            },
            () = cancelled(cancel) => Err(Outcome::Cancelled),
        }
    }

    /// Writes what waits, as far as the allowance goes. It never waits for more: `serve` comes back when the next is due.
    async fn flush(&mut self, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>, line: &mut Line) -> Result<(), Outcome> {
        while let Some(next) = line.waiting.front() {
            let subscribe = match next {
                Outgoing::Command(_) => None,
                Outgoing::Subscribe(id) => match self.subscriptions.iter().position(|entry| entry.id == *id && entry.pending && !entry.subscription.waits_for_symbols()) {
                    Some(position) => Some(position),
                    None => {
                        // Left without a symbol while it waited: the gateway holds nothing of it, so its next symbol subscribes.
                        if let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == *id && entry.pending) {
                            entry.pending = false;
                            entry.sent_symbols = Vec::new();
                        }

                        line.waiting.pop_front();

                        continue;
                    }
                },
            };

            if !line.take() {
                break;
            }

            let command = match (line.waiting.pop_front(), subscribe) {
                (Some(Outgoing::Command(command)), _) => command,
                (_, Some(position)) => {
                    let entry = &mut self.subscriptions[position];
                    entry.sent = true;
                    entry.sent_symbols = entry.subscription.symbols().to_vec();

                    entry.subscription.command(&entry.id)
                }
                _ => continue,
            };

            self.send(socket, cancel, &command).await?;

            // Only once it is written: one given up is otherwise dropped without its refusal ever being told.
            if let Some(position) = subscribe {
                self.subscriptions[position].pending = false;
            }
        }

        Ok(())
    }

    /// When to renew the session that ends at `expires_at`, by the server's own clock: how long it has left at `ts`.
    fn renew_at(&self, ts: &str, expires_at: &str) -> Option<Instant> {
        let left = parse_millis(expires_at)? - parse_millis(ts)?;

        if left <= 0 {
            return None;
        }

        let left = Duration::from_millis(left as u64);
        // `renew_margin` before the end, but never sooner than half the time left or ten seconds from now: a session that lasts about
        // as long as the margin, or less, must not be renewed in a loop, one session request after the other.
        let wait = left.saturating_sub(self.settings.renew_margin).max(left / 2).max(MIN_RENEW_WAIT);

        Some(Instant::now() + wait)
    }

    async fn serve(&mut self, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>, goodbye: &mut Option<Goodbye>) -> Outcome {
        for entry in &mut self.subscriptions {
            entry.server_id = None;
            entry.refused = false;
        }

        let mut line = Line::new();
        self.dropped.clear();
        self.modifying.clear();
        self.moot.clear();

        let mut last_seen = Instant::now();
        let mut next_ping = last_seen + self.settings.ping_interval;
        let mut renew_at: Option<Instant> = None;
        let mut renewal: Option<Renewal> = None;
        let mut live = false;
        let mut pings: u64 = 0;
        let mut renewals_failed: u32 = 0;

        loop {
            if let Err(outcome) = self.flush(socket, cancel, &mut line).await {
                return outcome;
            }

            let silent_at = last_seen + self.settings.silence_timeout;

            tokio::select! {
                () = cancelled(cancel) => return Outcome::Cancelled,
                frame = socket.recv() => {
                    last_seen = Instant::now();

                    match frame {
                        Err(error) => return Outcome::Retry { reason: format!("the connection failed: {error}"), wait: Wait::Backoff, error: None },
                        Ok(Frame::Activity) => {}
                        Ok(Frame::Close(code)) => {
                            // What the reader asked for before the close counts: an idle stream with a subscription reconnects.
                            while let Ok(command) = self.commands.try_recv() {
                                self.apply(command, false);
                            }

                            return self.closed(code, goodbye.as_ref());
                        }
                        Ok(Frame::Text(text)) => {
                            let message = Message::parse(&text);

                            if let Message::Goodbye(found) = &message {
                                *goodbye = Some(found.clone());
                            }

                            match self.before_delivery(&message, socket, cancel, &mut line, &mut live, &mut renew_at).await {
                                Err(outcome) => return outcome,
                                Ok(false) => continue,
                                Ok(true) => {}
                            }

                            let refusal = self.refusal_of(&message);
                            // Nothing is read while the reader is behind: that wait is no silence of the server.
                            let waiting = Instant::now();

                            if !self.emit(cancel, Ok(Event::Message(message))).await {
                                return Outcome::Cancelled;
                            }

                            last_seen += waiting.elapsed();

                            if let Some(refusal) = refusal {
                                if let Some(outcome) = self.ended_by(refusal, &mut line) {
                                    return outcome;
                                }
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
                () = pending_until(line.next_at()) => {}
                () = sleep_until(silent_at) => {
                    return Outcome::Retry { reason: format!("nothing was received for {} seconds", self.settings.silence_timeout.as_secs()), wait: Wait::Backoff, error: None };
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
                            renewals_failed = 0;
                            let id = self.next_id("r");

                            // First: the session ends whether or not subscriptions wait.
                            line.waiting.push_front(Outgoing::Command(json!({ "op": "reauthorize", "id": id, "ticket": ticket.ticket })));
                        }
                        Err(error) => {
                            // A token provider that failed is asked again after the back-off. Any other refusal is not: the socket
                            // ends with its session and the reconnect opens the next, as in every SDK.
                            if matches!(error, Error::TokenProvider { .. }) {
                                renew_at = Some(Instant::now() + self.delay(renewals_failed, Wait::Backoff));
                                renewals_failed = renewals_failed.saturating_add(1);
                            }

                            let waiting = Instant::now();

                            if !self.emit(cancel, Ok(Event::RenewalFailed { reason: error.to_string() })).await {
                                return Outcome::Cancelled;
                            }

                            last_seen += waiting.elapsed();
                        }
                    }
                }
                command = self.commands.recv() => match command {
                    None => return Outcome::Cancelled,
                    Some(command) => line.waiting.extend(self.apply(command, live)),
                },
            }
        }
    }

    /// What the stream does about a message before it is handed to the reader: subscribe after `hello`, keep the server's ids of the
    /// subscriptions, schedule the renewal of the session.
    async fn before_delivery(&mut self, message: &Message, socket: &mut dyn Socket, cancel: &mut watch::Receiver<bool>, line: &mut Line, live: &mut bool, renew_at: &mut Option<Instant>) -> Result<bool, Outcome> {
        match message {
            Message::Hello(hello) => {
                // What the reader asked for while the stream was connecting comes first: a subscription it dropped must not be
                // asked for again, ahead of the one that takes its place under the plan's limit.
                while let Ok(command) = self.commands.try_recv() {
                    self.apply(command, false);
                }

                self.connected = true;
                self.greeted_at = Some(Instant::now());
                *live = true;
                self.unauthorized = 0;
                *renew_at = self.renew_at(&hello.ts, &hello.expires_at);
                // What was taken away while disconnected shows as an account this `hello` no longer lists.
                // One given up is kept until its subscribe was written, so that the refusal says why.
                self.subscriptions.retain(|entry| !entry.given_up || entry.pending);
                let gone = self.access.greeted(&hello.accounts);

                for entry in self.subscriptions.iter_mut().filter(|entry| entry.sent) {
                    entry.given_up = entry.subscription.without_accounts(&gone) == Narrowed::Nothing;
                }

                for entry in &mut self.subscriptions {
                    entry.sent_symbols = Vec::new();
                    entry.pending = !entry.subscription.waits_for_symbols();

                    if entry.pending {
                        line.waiting.push_back(Outgoing::Subscribe(entry.id.clone()));
                    }
                }

                if !self.visible {
                    line.waiting.push_back(Outgoing::Command(json!({ "op": "visibility", "state": "hidden" })));
                }
            }
            Message::Reauthorized(reauthorized) => {
                *renew_at = self.renew_at(&reauthorized.ts, &reauthorized.expires_at);
            }
            // The gateway has narrowed what it holds and does not widen it again: a reconnect sends it narrowed the same way.
            Message::AccessChanged(changed) => {
                let gone = self.access.changed(changed);
                let moot = &mut self.moot;

                self.subscriptions.retain_mut(|entry| {
                    // What still waits to be written is narrowed too.
                    if !(entry.sent || entry.pending) || entry.refused {
                        return true;
                    }

                    let narrowed = entry.subscription.without_accounts(&gone);

                    if narrowed != Narrowed::Unchanged && entry.server_id.is_none() && !entry.pending {
                        moot.insert(entry.id.clone());
                    }

                    narrowed != Narrowed::Nothing
                });
            }
            Message::Error(refused) if refused.code == "not_found" && refused.id.as_ref().is_some_and(|id| self.moot.contains(id)) => {
                // The subscribe reached the gateway after the change: it is sent once more, narrowed, if anything is left of it.
                let id = refused.id.clone().unwrap_or_default();
                self.moot.remove(&id);

                if let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == id) {
                    entry.pending = true;
                    line.waiting.push_back(Outgoing::Subscribe(id));
                }

                return Ok(false);
            }
            Message::Subscribed(subscribed) => {
                self.moot.remove(&subscribed.id);

                if self.dropped.remove(&subscribed.id) {
                    line.waiting.push_back(Outgoing::Command(json!({ "op": "unsubscribe", "id": self.next_id("u"), "subscription_id": subscribed.subscription_id })));
                } else if let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == subscribed.id) {
                    entry.server_id = Some(subscribed.subscription_id.clone());
                    // What changed while the answer was on its way had no id to go to: it is sent now.
                    let symbols = entry.subscription.symbols();
                    let add: Vec<String> = symbols.iter().filter(|symbol| !entry.sent_symbols.contains(symbol)).cloned().collect();
                    let remove: Vec<String> = entry.sent_symbols.iter().filter(|symbol| !symbols.contains(symbol)).cloned().collect();

                    if !add.is_empty() || !remove.is_empty() {
                        let id = entry.id.clone();
                        line.waiting.push_back(Outgoing::Command(self.modify(id, &subscribed.subscription_id, &add, &remove)));
                    }
                }
            }
            Message::Modified(modified) => {
                if let Some(change) = self.modifying.remove(&modified.id) {
                    if let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == change.subscription) {
                        entry.sent_symbols.retain(|symbol| !change.remove.contains(symbol));
                        let added: Vec<String> = change.add.into_iter().filter(|symbol| !entry.sent_symbols.contains(symbol)).collect();
                        entry.sent_symbols.extend(added);
                    }
                }
            }
            // A refused modify changed nothing on the server: it is not kept, or the next subscribe would ask for it again.
            Message::Error(refused) => {
                if let Some(change) = refused.id.as_ref().and_then(|id| self.modifying.remove(id)) {
                    if let Some(entry) = self.subscriptions.iter_mut().find(|entry| entry.id == change.subscription) {
                        // What the gateway holds, then what is still on its way, in the order sent: a newer change of the same
                        // symbol is not undone.
                        let mut waiting: Vec<&Change> = self.modifying.values().filter(|other| other.subscription == change.subscription).collect();
                        waiting.sort_by_key(|other| other.number);
                        let all = entry.subscription.symbols().to_vec();
                        entry.subscription.add_symbols(&[], &all);
                        entry.subscription.add_symbols(&entry.sent_symbols, &[]);

                        for other in waiting {
                            entry.subscription.add_symbols(&other.add, &other.remove);
                        }
                    }
                }
            }
            _ => {}
        }

        // Before the reader has the message, which may make it wait.
        self.flush(socket, cancel, line).await?;

        Ok(true)
    }

    /// The id, code and message of a refused subscribe, when the message is one. It is marked refused on this connection.
    fn refusal_of(&mut self, message: &Message) -> Option<StreamError> {
        let Message::Error(refused) = message else { return None };
        let id = refused.id.as_deref()?;
        let entry = self.subscriptions.iter_mut().find(|entry| entry.id == id && entry.server_id.is_none() && !entry.refused)?;
        entry.refused = true;

        Some(StreamError::SubscriptionRefused { id: id.to_owned(), code: refused.code.clone(), message: refused.message.clone() })
    }

    /// The end of the stream after a refusal that left no subscription accepted or waiting. What the reader asked for meanwhile is
    /// applied first, so a subscribe it made on seeing the message counts.
    fn ended_by(&mut self, refusal: StreamError, line: &mut Line) -> Option<Outcome> {
        while let Ok(command) = self.commands.try_recv() {
            line.waiting.extend(self.apply(command, true));
        }

        self.subscriptions.iter().all(|entry| entry.refused).then(|| Outcome::Fatal(refusal))
    }

    /// What a failed write means: what the close that waits to be read says, else another connection.
    async fn unsent(&self, socket: &mut dyn Socket, reason: String, mut goodbye: Option<Goodbye>) -> Outcome {
        let close = async {
            loop {
                match socket.recv().await {
                    Ok(Frame::Close(code)) => return Some(code),
                    Ok(Frame::Text(text)) => {
                        if let Message::Goodbye(found) = Message::parse(&text) {
                            goodbye = Some(found);
                        }
                    }
                    Ok(Frame::Activity) => {}
                    Err(_) => return None,
                }
            }
        };

        let code = tokio::time::timeout(Duration::from_secs(1), close).await;

        match (code, goodbye.as_ref()) {
            (Ok(Some(code)), said) => self.closed(code, said),
            // No close to read: what the server said before still stands.
            (_, Some(said)) => self.closed(None, Some(said)),
            _ => Outcome::Retry { reason, wait: Wait::Backoff, error: None },
        }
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
            Some(4410) if self.subscriptions.iter().all(|entry| entry.refused) => return Outcome::Fatal(StreamError::Idle),
            _ => {}
        }

        if replaced && !self.settings.reconnect_on_replaced {
            return Outcome::Fatal(StreamError::Replaced);
        }

        let wait = goodbye.and_then(|goodbye| goodbye.reconnect_after_ms).map_or(Wait::Backoff, |ms| Wait::Goodbye(Duration::from_millis(ms)));
        let reason = code.map_or_else(|| "the connection closed".to_owned(), |code| format!("the server closed the connection ({code})"));

        Outcome::Retry { reason, wait, error: None }
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use std::time::Duration;

    use reqwest::header::HeaderMap;
    use serde_json::json;
    use tokio::time::Instant;

    use super::super::socket::{ConnectError, ConnectRequest, Connector, Frame, Socket, SocketError};
    use super::super::testing::FakeGateway;
    use super::super::{Endpoint, Event, Message, StreamControl, StreamError, StreamHandle, Subscription, SubscriptionId};
    use std::sync::Arc;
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
        assert!(delay >= Duration::from_secs(1), "{delay:?}");

        // `Retry-After: 0` of a refused handshake.
        gateway.refuse_next(ConnectError { message: "busy".into(), status: Some(503), retry_after: Some(Duration::ZERO) });
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_secs(1), "{delay:?}");

        // `Retry-After: 0` of a refused session, and a back-off set to zero.
        let client = Client::builder().token("test-token").build().unwrap();
        let gateway = FakeGateway::new();
        gateway.fail_next_session(api(503, Some("0")));
        let mut handle = gateway.apply(client.stream(Endpoint::Market)).backoff(Duration::ZERO, Duration::ZERO).connect().unwrap();
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_secs(1), "{delay:?}");
    }

    /// Sessions that take 40 seconds to fail.
    struct SlowFailure;

    #[async_trait::async_trait]
    impl super::SessionSource for SlowFailure {
        async fn open(&self, _endpoint: Endpoint) -> Result<super::Ticket, Error> {
            tokio::time::sleep(Duration::from_secs(40)).await;

            Err(api(503, None))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_attempt_that_is_slow_and_never_says_hello_does_not_reset_the_attempt_count() {
        let client = Client::builder().token("test-token").build().unwrap();
        let mut handle = FakeGateway::new().apply(client.stream(Endpoint::Market)).session_source(SlowFailure).connect().unwrap();
        let mut attempts = Vec::new();

        for _ in 0..3 {
            attempts.push(reconnecting(&mut handle).await.0);
        }

        assert_eq!(attempts, [1, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_asked_in_a_goodbye_never_shortens_a_longer_back_off() {
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);

        for _ in 0..3 {
            gateway.peer().await.close(1000);
            reconnecting(&mut handle).await;
        }

        let peer = gateway.peer().await;
        peer.hello();
        peer.send(&json!({ "type": "goodbye", "ts": "2026-01-02T15:04:06Z", "reason": "going_away", "reconnect_after_ms": 1000 }));
        peer.close(4503);
        let (_, delay) = reconnecting(&mut handle).await;

        assert!(delay >= Duration::from_secs(8), "{delay:?}");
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

        {
            let gateway = FakeGateway::new();
            gateway.fail_next_session(api(429, Some("315360000")));
            let mut handle = stream(&gateway);

            let (_, delay) = reconnecting(&mut handle).await;

            assert!(delay >= Duration::from_secs(3600) && delay <= Duration::from_secs(3602), "a Retry-After of ten years waits an hour: {delay:?}");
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
    async fn a_refused_ticket_waits_as_long_as_the_server_asks_before_the_one_retry() {
        let gateway = FakeGateway::new();
        gateway.refuse_next(ConnectError { message: "refused with HTTP 401".into(), status: Some(401), retry_after: Some(Duration::from_secs(9)) });
        let mut handle = stream(&gateway);

        let (delay, error) = loop {
            match handle.next().await {
                Some(Ok(Event::Reconnecting { delay, error, .. })) => break (delay, error),
                Some(Ok(_)) => {}
                other => panic!("expected a reconnect, got {other:?}"),
            }
        };

        assert!(delay >= Duration::from_secs(9), "{delay:?}");
        let error = error.expect("why");
        assert!(error.is_authentication(), "{error:?}");
        assert_eq!((error.status(), error.retry_after()), (Some(401), Some(Duration::from_secs(9))));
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
    async fn a_failed_renewal_is_not_asked_again() {
        let gateway = FakeGateway::new();
        let mut handle = quiet(&gateway);
        let server = gateway.peer().await;
        server.hello();
        gateway.fail_next_session(api(500, None));

        renewal_failed(&mut handle).await;

        let more = tokio::time::timeout(Duration::from_secs(3600), handle.next()).await;
        assert!(more.is_err(), "no further event, no further request: {more:?}");
        assert_eq!(gateway.sessions_opened(), 1, "only the connection's own session was opened");
        drop(server);
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_that_lasts_about_as_long_as_the_renewal_margin_is_renewed_at_half_its_life_not_at_once() {
        let gateway = FakeGateway::new();
        let mut handle = quiet(&gateway);
        let server = gateway.peer().await;
        // 181 seconds left, one more than the margin of 180.
        server.send(&json!({ "type": "hello", "ts": "2026-01-02T15:04:06Z", "expires_at": "2026-01-02T15:07:07Z", "protocol": "traderspost.stream.v1", "session_id": "ses_1", "heartbeat_interval_ms": 25000, "limits": { "max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 }, "accounts": [], "sources": [] }));
        assert!(matches!(handle.next().await, Some(Ok(Event::Message(_)))));

        assert!(tokio::time::timeout(Duration::from_secs(89), handle.next()).await.is_err());
        assert_eq!(gateway.sessions_opened(), 1, "no renewal yet");
        assert!(tokio::time::timeout(Duration::from_secs(2), handle.next()).await.is_err());
        assert_eq!(gateway.sessions_opened(), 2, "renewed at half its life");
        drop(server);
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_is_slower_than_the_silence_timeout_does_not_make_the_socket_look_silent() {
        let gateway = FakeGateway::new();
        let client = Client::builder().token("test-token").build().unwrap();
        let mut handle = gateway.apply(client.stream(Endpoint::Market)).subscribe(Subscription::quotes(["AAPL"])).queue_capacity(1).connect().unwrap();
        let server = gateway.peer().await;
        // The hello fills the queue, and the frame after it waits for room.
        server.hello();
        server.send(&json!({ "type": "from.the.future" }));
        tokio::time::sleep(Duration::from_secs(120)).await;

        for _ in 0..2 {
            assert!(matches!(handle.next().await, Some(Ok(Event::Message(_)))));
        }

        let more = tokio::time::timeout(Duration::from_secs(30), handle.next()).await;
        assert!(more.is_err(), "the socket is not silent: {more:?}");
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

    #[tokio::test(start_paused = true)]
    async fn an_idle_close_reconnects_while_something_is_subscribed() {
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        let server = gateway.peer().await;
        server.hello();
        server.close(4410);

        reconnecting(&mut handle).await;
        let mut again = gateway.peer().await;
        again.hello();
        assert_eq!(again.command("subscribe").await["symbols"], json!(["AAPL"]));
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_close_with_nothing_subscribed_ends_the_stream_and_refuses_a_later_subscribe_also_before_it_is_read() {
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        let control = handle.control();
        let server = gateway.peer().await;
        server.hello();
        control.unsubscribe(&handle.subscriptions()[0]).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        server.close(4410);
        // The error waits in the queue while the program has not read it.
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(matches!(control.subscribe(Subscription::quotes(["MSFT"])).await, Err(StreamError::Closed)));
        assert!(matches!(handle.next().await, Some(Ok(Event::Message(_)))));
        assert!(matches!(handle.next().await, Some(Err(StreamError::Idle))));
        assert!(handle.next().await.is_none());
    }

    /// A connector whose sockets take a while to close, as a real one does while the server has not closed the connection yet.
    struct SlowClose(super::super::testing::FakeConnector);

    struct SlowSocket(Box<dyn Socket>);

    #[async_trait::async_trait]
    impl Connector for SlowClose {
        async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
            Ok(Box::new(SlowSocket(self.0.connect(request).await?)))
        }
    }

    #[async_trait::async_trait]
    impl Socket for SlowSocket {
        async fn send(&mut self, text: String) -> Result<(), SocketError> {
            self.0.send(text).await
        }

        async fn recv(&mut self) -> Result<Frame, SocketError> {
            self.0.recv().await
        }

        async fn close(&mut self) {
            tokio::time::sleep(Duration::from_secs(10)).await;
            self.0.close().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_while_the_socket_of_an_ended_stream_is_still_closing_is_refused() {
        let gateway = FakeGateway::new();
        let client = Client::builder().token("test-token").build().unwrap();
        let handle = gateway.apply(client.stream(Endpoint::Market)).connector(SlowClose(gateway.connector())).connect().unwrap();
        let control = handle.control();
        let server = gateway.peer().await;
        server.hello();
        server.close(4410);
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(matches!(control.subscribe(Subscription::quotes(["MSFT"])).await, Err(StreamError::Closed)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_duration_too_long_for_the_clock_is_cut_and_never_panics_or_fires_at_once() {
        let gateway = FakeGateway::new();
        let client = Client::builder().token("test-token").build().unwrap();
        let mut handle = gateway
            .apply(client.stream(Endpoint::Market))
            .subscribe(Subscription::quotes(["AAPL"]))
            .ping_interval(Duration::MAX)
            .silence_timeout(Duration::MAX)
            .renew_margin(Duration::MAX)
            .backoff(Duration::MAX, Duration::MAX)
            .jitter(|| 1.0)
            .connect()
            .unwrap();
        let server = gateway.peer().await;
        server.hello();
        assert!(matches!(handle.next().await, Some(Ok(Event::Message(_)))));
        assert!(tokio::time::timeout(Duration::from_secs(60), handle.next()).await.is_err(), "still connected");

        server.close(4503);
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay >= Duration::from_secs(365 * 24 * 3600), "{delay:?}");

        // A `reconnect_after_ms` too long waits no longer than a `Retry-After` does.
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        let server = gateway.peer().await;
        server.send(&json!({ "type": "goodbye", "ts": "2026-01-02T15:04:06Z", "reason": "going_away", "reconnect_after_ms": u64::MAX }));
        server.close(4503);
        let (_, delay) = reconnecting(&mut handle).await;
        assert!(delay <= Duration::from_secs(9000), "{delay:?}");
    }

    /// A connector whose second socket has the reader change the subscriptions just before it hands out `hello`: the commands
    /// are queued and not yet applied when `hello` is handled.
    struct QueueAtHello {
        inner: super::super::testing::FakeConnector,
        change: Arc<std::sync::Mutex<Option<(StreamControl, SubscriptionId)>>>,
    }

    struct QueueingSocket(Box<dyn Socket>, Arc<std::sync::Mutex<Option<(StreamControl, SubscriptionId)>>>);

    #[async_trait::async_trait]
    impl Connector for QueueAtHello {
        async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
            Ok(Box::new(QueueingSocket(self.inner.connect(request).await?, self.change.clone())))
        }
    }

    #[async_trait::async_trait]
    impl Socket for QueueingSocket {
        async fn send(&mut self, text: String) -> Result<(), SocketError> {
            self.0.send(text).await
        }

        async fn recv(&mut self) -> Result<Frame, SocketError> {
            let frame = self.0.recv().await;

            if matches!(&frame, Ok(Frame::Text(text)) if text.contains("\"hello\"")) {
                let change = self.1.lock().unwrap().take();

                if let Some((control, id)) = change {
                    control.unsubscribe(&id).await.unwrap();
                    control.subscribe(Subscription::quotes(["MSFT"])).await.unwrap();
                }
            }

            frame
        }

        async fn close(&mut self) {
            self.0.close().await;
        }
    }

    /// The next connection, greeted with these accounts (`id` or `id/mode`).
    async fn listing(gateway: &FakeGateway, accounts: &[&str]) -> super::super::testing::FakePeer {
        let peer = gateway.peer().await;
        peer.send(&json!({
            "type": "hello", "ts": "2026-01-02T15:04:05Z", "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": "2026-01-02T15:19:05Z",
            "heartbeat_interval_ms": 25000, "limits": { "max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 },
            "accounts": refs(accounts), "sources": []
        }));

        peer
    }

    fn refs(accounts: &[&str]) -> serde_json::Value {
        accounts
            .iter()
            .map(|account| {
                let (id, mode) = account.split_once('/').unwrap_or((account, "live"));
                json!({ "connection_account_id": id, "mode": mode, "broker_slug": "paper", "platform_broker_slug": "paper", "reason": "revoked", "channels": ["quotes"] })
            })
            .collect()
    }

    fn changed(removed: &[&str], added: &[&str]) -> serde_json::Value {
        json!({ "type": "access.changed", "ts": "2026-01-02T15:04:06Z", "removed": refs(removed), "added": refs(added), "grant_version": 2 })
    }

    fn with(gateway: &FakeGateway, subscriptions: Vec<Subscription>) -> StreamHandle {
        let client = Client::builder().token("test-token").build().unwrap();
        let mut builder = gateway.apply(client.stream(Endpoint::Market));

        for subscription in subscriptions {
            builder = builder.subscribe(subscription);
        }

        builder.connect().unwrap()
    }

    /// Drops the connection and answers the `accounts` and `sources` of each subscribe of the next one, up to the one of `END`,
    /// which is subscribed last.
    async fn reconnected(gateway: &FakeGateway, peer: super::super::testing::FakePeer, accounts: &[&str]) -> (super::super::testing::FakePeer, Vec<serde_json::Value>) {
        peer.close(4503);
        let mut next = listing(gateway, accounts).await;
        let sent = filters(&mut next).await;

        (next, sent)
    }

    async fn filters(peer: &mut super::super::testing::FakePeer) -> Vec<serde_json::Value> {
        let mut sent = Vec::new();

        loop {
            let command = peer.command("subscribe").await;

            if command["symbols"] == json!(["END"]) {
                return sent;
            }

            let mut filter = json!({});

            for key in ["accounts", "sources"] {
                if let Some(value) = command.get(key) {
                    filter[key] = value.clone();
                }
            }

            sent.push(filter);
        }
    }

    fn quotes(accounts: &[&str]) -> Subscription {
        Subscription::quotes(["AAPL"]).accounts(accounts.iter().copied())
    }

    fn end() -> Subscription {
        Subscription::quotes(["END"])
    }

    #[tokio::test(start_paused = true)]
    async fn a_removed_account_is_not_sent_again_and_does_not_come_back() {
        let gateway = FakeGateway::new();
        let sourced = quotes(&["gone"]).sources(["massive"]);
        let _handle = with(&gateway, vec![quotes(&["kept", "gone"]), Subscription::quotes(["SPY"]), sourced, quotes(&["gone"]), quotes(&["kept"]), end()]);
        let mut peer = listing(&gateway, &["kept", "gone"]).await;
        filters(&mut peer).await;
        peer.send(&changed(&["gone"], &[]));
        peer.send(&changed(&[], &["gone"]));
        let (_peer, sent) = reconnected(&gateway, peer, &["kept", "gone"]).await;

        assert_eq!(sent, vec![json!({ "accounts": ["kept"] }), json!({}), json!({ "sources": ["massive"] }), json!({ "accounts": ["kept"] })]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_account_still_listed_in_another_mode_stays() {
        let gateway = FakeGateway::new();
        let _handle = with(&gateway, vec![quotes(&["both"]), end()]);
        let mut peer = listing(&gateway, &["both/live", "both/paper"]).await;
        filters(&mut peer).await;
        peer.send(&changed(&["both/paper"], &[]));
        let (_peer, sent) = reconnected(&gateway, peer, &["both/live"]).await;

        assert_eq!(sent, vec![json!({ "accounts": ["both"] })]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_account_removed_while_disconnected_is_left_out_at_hello() {
        let gateway = FakeGateway::new();
        let _handle = with(&gateway, vec![quotes(&["kept", "gone", "stranger"]), quotes(&["gone"]), end()]);
        let mut peer = listing(&gateway, &["kept", "gone"]).await;
        filters(&mut peer).await;
        let (peer, sent) = reconnected(&gateway, peer, &["kept"]).await;

        // One that would be left with nothing is sent as it was, once, so that the refusal says why, and is then given up.
        assert_eq!(sent, vec![json!({ "accounts": ["kept", "stranger"] }), json!({ "accounts": ["gone"] })]);
        let (_peer, sent) = reconnected(&gateway, peer, &["kept", "gone"]).await;
        assert_eq!(sent, vec![json!({ "accounts": ["kept", "stranger"] })]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_that_waits_for_its_turn_is_narrowed_by_access_changed() {
        let gateway = FakeGateway::new();
        let mut subscriptions = vec![quotes(&["kept", "gone"]); 15];
        subscriptions.push(quotes(&["kept", "gone"]));
        subscriptions.push(quotes(&["gone"]));
        subscriptions.push(end());
        let _handle = with(&gateway, subscriptions);
        let mut peer = listing(&gateway, &["kept", "gone"]).await;

        for _ in 0..15 {
            peer.command("subscribe").await;
        }

        peer.send(&changed(&["gone"], &[]));

        assert_eq!(filters(&mut peer).await, vec![json!({ "accounts": ["kept"] })]);
    }

    /// It is sent so that its refusal says why it is given up: a write that fails must not drop it unsaid.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_to_be_given_up_is_kept_when_its_subscribe_cannot_be_written() {
        let gateway = FakeGateway::new();
        let _handle = with(&gateway, vec![quotes(&["gone"]), end()]);
        let mut peer = listing(&gateway, &["kept", "gone"]).await;
        filters(&mut peer).await;
        peer.close(4503);
        // The second connection says hello and takes no command.
        drop(listing(&gateway, &["kept"]).await);
        let mut peer = listing(&gateway, &["kept"]).await;

        assert_eq!(filters(&mut peer).await, vec![json!({ "accounts": ["gone"] })]);
    }

    /// The close that broke a send may still wait to be read: its code says whether to come back.
    #[tokio::test(start_paused = true)]
    async fn a_send_that_fails_does_not_lose_the_close_code_that_waits_to_be_read() {
        let gateway = FakeGateway::new();
        let mut handle = with(&gateway, vec![quotes(&["kept"])]);
        let peer = gateway.peer().await;
        peer.hello();
        peer.close(4409);
        drop(peer);

        loop {
            match handle.next().await {
                Some(Ok(Event::Reconnecting { reason, .. })) => panic!("reconnecting: {reason}"),
                Some(Ok(_)) => {}
                Some(Err(StreamError::Replaced)) => break,
                other => panic!("{other:?}"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_that_reached_the_gateway_after_the_change_is_sent_once_more_narrowed() {
        let gateway = FakeGateway::new();
        let mut handle = with(&gateway, vec![quotes(&["kept", "gone"]), quotes(&["gone"])]);
        let mut peer = listing(&gateway, &["kept", "gone"]).await;
        let ids = [peer.command("subscribe").await["id"].clone(), peer.command("subscribe").await["id"].clone()];
        peer.send(&changed(&["gone"], &[]));

        for id in &ids {
            peer.send(&json!({ "type": "error", "ts": "2026-01-02T15:04:07Z", "id": id, "code": "not_found", "message": "unknown account" }));
        }

        let again = peer.command("subscribe").await;
        assert_eq!((&again["id"], &again["accounts"]), (&ids[0], &json!(["kept"])));
        peer.send(&json!({ "type": "subscribed", "ts": "2026-01-02T15:04:08Z", "id": ids[0], "subscription_id": "sub_1" }));

        loop {
            match handle.next().await {
                Some(Ok(Event::Message(Message::Subscribed(_)))) => break,
                Some(Ok(Event::Message(Message::Error(error)))) => panic!("delivered {error:?}"),
                Some(Ok(_)) => {}
                other => panic!("expected the subscription, got {other:?}"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn commands_queued_while_reconnecting_are_applied_before_hello_subscribes() {
        let gateway = FakeGateway::new();
        let change = Arc::new(std::sync::Mutex::new(None));
        let client = Client::builder().token("test-token").build().unwrap();
        let mut handle = gateway
            .apply(client.stream(Endpoint::Market))
            .subscribe(Subscription::quotes(["AAPL"]))
            .connector(QueueAtHello { inner: gateway.connector(), change: change.clone() })
            .connect()
            .unwrap();
        let server = gateway.peer().await;
        server.hello();
        server.close(4503);
        reconnecting(&mut handle).await;
        *change.lock().unwrap() = Some((handle.control(), handle.subscriptions()[0].clone()));

        let mut again = gateway.peer().await;
        again.hello();
        assert_eq!(again.command("subscribe").await["symbols"], json!(["MSFT"]), "the dropped subscription is not asked for again");
    }

    async fn subscribed(gateway: &FakeGateway) -> super::super::testing::FakePeer {
        let mut peer = gateway.peer().await;
        peer.hello();
        let subscribe = peer.command("subscribe").await;
        peer.send(&json!({ "type": "subscribed", "ts": "2026-01-02T15:04:06Z", "id": subscribe["id"], "subscription_id": "sub_1" }));
        tokio::time::sleep(Duration::from_millis(10)).await;

        peer
    }

    fn no_symbols() -> Vec<String> {
        Vec::new()
    }

    #[tokio::test(start_paused = true)]
    async fn a_modify_leaves_out_the_list_that_is_empty() {
        let gateway = FakeGateway::new();
        let handle = stream(&gateway);
        let (control, id) = (handle.control(), handle.subscriptions()[0].clone());
        let mut peer = subscribed(&gateway).await;

        control.modify_symbols(&id, ["MSFT"], no_symbols()).await.unwrap();
        let add = peer.command("modify").await;
        assert!(add.get("remove_symbols").is_none(), "{add}");

        control.modify_symbols(&id, no_symbols(), ["AAPL"]).await.unwrap();
        let remove = peer.command("modify").await;
        assert!(remove.get("add_symbols").is_none(), "{remove}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_modify_is_not_sent_again_after_a_reconnect() {
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        let (control, id) = (handle.control(), handle.subscriptions()[0].clone());
        let mut peer = subscribed(&gateway).await;

        control.modify_symbols(&id, ["MSFT", "AAPL"], no_symbols()).await.unwrap();
        let modify = peer.command("modify").await;
        peer.send(&json!({ "type": "error", "ts": "2026-01-02T15:04:06Z", "id": modify["id"], "code": "limit_exceeded", "message": "Too many symbols." }));
        tokio::time::sleep(Duration::from_millis(10)).await;
        peer.close(4503);
        reconnecting(&mut handle).await;

        let mut peer = gateway.peer().await;
        peer.hello();
        assert_eq!(peer.command("subscribe").await["symbols"], json!(["AAPL"]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_with_no_symbols_left_waits_for_one_after_a_reconnect() {
        let gateway = FakeGateway::new();
        let mut handle = stream(&gateway);
        let (control, id) = (handle.control(), handle.subscriptions()[0].clone());
        let mut peer = subscribed(&gateway).await;

        control.modify_symbols(&id, no_symbols(), ["AAPL"]).await.unwrap();
        peer.command("modify").await;
        peer.close(4503);
        reconnecting(&mut handle).await;

        let mut peer = gateway.peer().await;
        peer.hello();
        tokio::time::sleep(Duration::from_millis(10)).await;
        control.modify_symbols(&id, ["TSLA"], no_symbols()).await.unwrap();
        // The first command after the pings and the like is the subscribe: nothing was sent for the empty subscription.
        let sent = peer.recv().await;
        assert_eq!((sent["op"].as_str(), &sent["symbols"]), (Some("subscribe"), &json!(["TSLA"])), "{sent}");
    }

    #[tokio::test]
    async fn a_ping_interval_or_silence_timeout_of_zero_is_refused() {
        let client = Client::builder().token("test-token").build().unwrap();

        for builder in [client.stream(Endpoint::Market).ping_interval(Duration::ZERO), client.stream(Endpoint::Market).silence_timeout(Duration::ZERO)] {
            assert!(matches!(FakeGateway::new().apply(builder).connect(), Err(Error::Config(_))));
        }
    }

    async fn next_refusal(stream: &mut StreamHandle) -> String {
        loop {
            match stream.next().await {
                Some(Ok(Event::Message(Message::Error(refused)))) => return refused.id.unwrap_or_default(),
                Some(Ok(_)) => {}
                other => panic!("expected a refusal, got {other:?}"),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn modify_symbols_of_a_refused_subscription_subscribes_again_and_a_second_refusal_counts() {
        let gateway = FakeGateway::new();
        let client = Client::builder().token("test-token").build().unwrap();
        let mut handle = gateway.apply(client.stream(Endpoint::Market)).connect().unwrap();
        let refused = handle.control().subscribe(Subscription::quotes(["AAPL"])).await.unwrap();
        let other = handle.control().subscribe(Subscription::quotes(["SPY"])).await.unwrap();
        let mut server = gateway.peer().await;
        server.hello();
        let first = server.command("subscribe").await["id"].as_str().unwrap().to_owned();
        let second = server.command("subscribe").await["id"].as_str().unwrap().to_owned();
        let refusal = |id: &str| json!({ "type": "error", "ts": "2026-01-02T15:04:06Z", "id": id, "code": "plan_limit", "message": "no" });
        server.send(&refusal(&first));
        assert_eq!(next_refusal(&mut handle).await, first);

        handle.control().modify_symbols(&refused, ["MSFT"], ["AAPL"]).await.unwrap();

        let again = tokio::time::timeout(Duration::from_secs(5), server.command("subscribe")).await.expect("a fresh subscribe");
        assert_eq!((again["id"].as_str(), &again["symbols"]), (Some(first.as_str()), &json!(["MSFT"])));
        // Both refused now: nothing is left to deliver.
        server.send(&refusal(&first));
        server.send(&refusal(&second));
        next_refusal(&mut handle).await;
        next_refusal(&mut handle).await;
        assert!(matches!(handle.next().await, Some(Err(StreamError::SubscriptionRefused { .. }))));
        drop(other);
    }

    /// The gateway's limits on the commands of a connection, the pings left out: 20 at once, then 10 a second.
    struct Limit {
        tokens: f64,
        last: Instant,
    }

    impl Limit {
        fn new() -> Limit {
            Limit { tokens: 20.0, last: Instant::now() }
        }

        /// The next command, which the gateway would take.
        async fn command(&mut self, server: &mut crate::streaming::testing::FakePeer) -> serde_json::Value {
            let command = loop {
                let command = server.recv().await;

                if command["op"] != "ping" {
                    break command;
                }
            };
            self.tokens = (self.tokens + self.last.elapsed().as_secs_f64() * 10.0).min(20.0);
            self.last = Instant::now();
            assert!(self.tokens >= 1.0, "the gateway refuses {command}");
            self.tokens -= 1.0;

            command
        }
    }

    async fn many(count: usize) -> (FakeGateway, StreamHandle, Vec<SubscriptionId>) {
        let gateway = FakeGateway::new();
        let client = Client::builder().token("test-token").build().unwrap();
        let handle = gateway.apply(client.stream(Endpoint::Market)).connect().unwrap();
        let mut ids = Vec::new();

        for number in 0..count {
            ids.push(handle.control().subscribe(Subscription::quotes([format!("S{number}")])).await.unwrap());
        }

        (gateway, handle, ids)
    }

    fn accepted(command: &serde_json::Value) -> serde_json::Value {
        let id = command["id"].as_str().unwrap();

        json!({ "type": "subscribed", "ts": "2026-01-02T15:04:06Z", "id": id, "subscription_id": format!("sub_{id}"), "channels": ["quotes"], "accounts": [] })
    }

    #[tokio::test(start_paused = true)]
    async fn more_subscriptions_than_the_gateway_takes_at_once_are_all_taken_at_every_connect() {
        for count in [25, 100] {
            let (gateway, mut handle, _) = many(count).await;
            let _reader = tokio::spawn(async move { while handle.next().await.is_some() {} });

            for _ in 0..2 {
                let mut server = gateway.peer().await;
                let mut limit = Limit::new();
                server.hello();
                let mut asked = std::collections::HashSet::new();

                while asked.len() < count {
                    let command = limit.command(&mut server).await;
                    assert_eq!(command["op"], "subscribe");
                    asked.insert(command["id"].to_string());
                    server.send(&accepted(&command));
                }

                server.close(4503);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn subscriptions_withdrawn_at_once_are_all_withdrawn_and_one_never_sent_needs_no_command() {
        let (gateway, mut handle, ids) = many(18).await;
        let control = handle.control();
        let _reader = tokio::spawn(async move { while handle.next().await.is_some() {} });
        let mut server = gateway.peer().await;
        let mut limit = Limit::new();
        server.hello();

        // 15 are sent at once; the last one is withdrawn while it waits for its turn.
        for _ in 0..15 {
            let command = limit.command(&mut server).await;
            server.send(&accepted(&command));
        }

        control.unsubscribe(&ids[17]).await.unwrap();

        for _ in 0..2 {
            let command = limit.command(&mut server).await;
            assert_eq!(command["op"], "subscribe");
            server.send(&accepted(&command));
        }

        for id in &ids[..17] {
            control.unsubscribe(id).await.unwrap();
        }

        for _ in 0..17 {
            assert_eq!(limit.command(&mut server).await["op"], "unsubscribe");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn commands_that_wait_hold_up_no_delivery() {
        let (gateway, mut handle, _) = many(100).await;
        let started = Instant::now();

        for connection in 0..2 {
            let mut server = gateway.peer().await;
            server.hello();

            for _ in 0..15 {
                server.command("subscribe").await;
            }

            let written = Instant::now();

            for _ in 0..100 {
                server.send_text(r#"{"type":"quote","subscriptions":["sub_1"],"source":{"connection_account_id":"00000000-0000-4000-8000-000000000002","mode":"live","broker_slug":"crypto-com","platform_broker_slug":"crypto-com"},"data":{"symbol":"BTC-USD","asset_class":"crypto","bid":"46523.05","ask":"46523.06","last":"46527","mark":null,"quoted_at":"2026-12-20T13:03:38.060Z","status":"realtime","source":"Crypto.com"},"ts":"2026-12-20T13:03:38.175Z"}"#);
            }

            let mut quotes = 0;

            while quotes < 100 {
                if let Some(Ok(Event::Message(Message::Quote(_)))) = handle.next().await {
                    quotes += 1;
                }
            }

            assert_eq!(written.elapsed(), Duration::ZERO, "connection {connection}: all of them without time passing, {:?}", started.elapsed());
            server.close(4503);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_reads_and_closes_while_commands_wait() {
        let (gateway, mut handle, _) = many(100).await;
        let mut server = gateway.peer().await;
        server.hello();
        let started = Instant::now();

        for _ in 0..15 {
            server.command("subscribe").await;
        }

        server.send_text(r#"{"type":"quote","subscriptions":["sub_1"],"source":{"connection_account_id":"00000000-0000-4000-8000-000000000002","mode":"live","broker_slug":"crypto-com","platform_broker_slug":"crypto-com"},"data":{"symbol":"BTC-USD","asset_class":"crypto","bid":"46523.05","ask":"46523.06","last":"46527","mark":null,"quoted_at":"2026-12-20T13:03:38.060Z","status":"realtime","source":"Crypto.com"},"ts":"2026-12-20T13:03:38.175Z"}"#);

        loop {
            if let Some(Ok(Event::Message(Message::Quote(_)))) = handle.next().await {
                break;
            }
        }

        assert_eq!(started.elapsed(), Duration::ZERO, "the quote did not wait for the commands");
        drop(handle);
        let mut after = 0;

        while server.closed_by_client() == 0 {
            tokio::task::yield_now().await;
            after += 1;
            assert!(after < 1000, "the socket is not closed");
        }

        assert_eq!(started.elapsed(), Duration::ZERO, "the close did not wait for the commands");
    }

    /// The symbols of the next `subscribe`, in the order of the alphabet.
    async fn subscribed_symbols(peer: &mut super::super::testing::FakePeer) -> Vec<String> {
        let command = peer.command("subscribe").await;
        let mut symbols: Vec<String> = serde_json::from_value(command["symbols"].clone()).unwrap();
        symbols.sort();

        symbols
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_emptied_while_it_waits_for_its_turn_is_subscribed_when_it_has_a_symbol_again() {
        let (gateway, mut handle, ids) = many(17).await;
        let control = handle.control();
        let _reader = tokio::spawn(async move { while handle.next().await.is_some() {} });
        let mut server = gateway.peer().await;
        server.hello();

        for _ in 0..15 {
            server.command("subscribe").await;
        }

        let none: [&str; 0] = [];
        control.modify_symbols(&ids[16], none, ["S16"]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        control.modify_symbols(&ids[16], ["NEW"], none).await.unwrap();

        let sent = async { while subscribed_symbols(&mut server).await != ["NEW"] {} };
        tokio::time::timeout(Duration::from_secs(5), sent).await.expect("the subscription is sent");
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewed_session_is_presented_before_the_subscriptions_that_wait() {
        let (gateway, mut handle, _) = many(100).await;
        let _reader = tokio::spawn(async move { while handle.next().await.is_some() {} });
        let mut server = gateway.peer().await;
        let greeted = Instant::now();
        server.send(&json!({
            "type": "hello", "ts": "2026-01-02T15:04:05Z", "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": "2026-01-02T15:04:25Z",
            "heartbeat_interval_ms": 25000, "limits": { "max_connections": 2, "max_subscriptions": 100, "max_symbols": 100, "max_message_bytes": 16384 },
            "accounts": [], "sources": []
        }));

        server.command("reauthorize").await;

        assert!(greeted.elapsed() < Duration::from_millis(10_200), "{:?}", greeted.elapsed());
        assert_eq!(server.recv().await["op"], "subscribe", "subscriptions were still waiting");
    }

    /// Sockets that refuse every write once `broken` is set, and go on reading.
    struct BreakingConnector {
        inner: super::super::testing::FakeConnector,
        broken: Arc<std::sync::atomic::AtomicBool>,
    }

    struct BreakingSocket(Box<dyn Socket>, Arc<std::sync::atomic::AtomicBool>);

    #[async_trait::async_trait]
    impl Connector for BreakingConnector {
        async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
            Ok(Box::new(BreakingSocket(self.inner.connect(request).await?, self.broken.clone())))
        }
    }

    #[async_trait::async_trait]
    impl Socket for BreakingSocket {
        async fn send(&mut self, text: String) -> Result<(), SocketError> {
            if self.1.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(SocketError("broken".to_owned()));
            }

            self.0.send(text).await
        }

        async fn recv(&mut self) -> Result<Frame, SocketError> {
            self.0.recv().await
        }

        async fn close(&mut self) {
            self.0.close().await;
        }
    }

    /// What the stream does when a write fails after it has read a `goodbye` of this reason, and no close follows.
    async fn after_a_goodbye_and_a_failed_write(reason: &str) -> Result<Event, StreamError> {
        let gateway = FakeGateway::new();
        let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client = Client::builder().token("test-token").build().unwrap();
        let mut handle = gateway.apply(client.stream(Endpoint::Market)).connector(BreakingConnector { inner: gateway.connector(), broken: broken.clone() }).connect().unwrap();
        let control = handle.control();
        let server = gateway.peer().await;
        server.hello();
        server.send(&json!({ "type": "goodbye", "ts": "2026-01-02T15:04:06Z", "reason": reason, "reconnect_after_ms": 60000 }));

        while !matches!(handle.next().await, Some(Ok(Event::Message(Message::Goodbye(_))))) {}

        broken.store(true, std::sync::atomic::Ordering::SeqCst);
        control.subscribe(Subscription::quotes(["AAPL"])).await.unwrap();

        handle.next().await.expect("the stream says what happened")
    }

    #[tokio::test(start_paused = true)]
    async fn a_goodbye_already_read_still_counts_when_a_write_fails() {
        assert!(matches!(after_a_goodbye_and_a_failed_write("access_removed").await, Err(StreamError::AccessRemoved)));
        assert!(matches!(after_a_goodbye_and_a_failed_write("replaced").await, Err(StreamError::Replaced)));

        let next = after_a_goodbye_and_a_failed_write("going_away").await;
        assert!(matches!(next, Ok(Event::Reconnecting { delay, .. }) if delay >= Duration::from_secs(60)), "{next:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_modify_does_not_undo_a_newer_change_of_the_same_symbol() {
        // The changes made before the first answer, which of them the gateway takes, and what it then holds.
        let cases: [(&[&str], &[bool], &[&str]); 4] = [
            (&["+C", "-C", "+C"], &[false, true, true], &["A", "B", "C"]),
            (&["+C", "+C"], &[false, true], &["A", "B", "C"]),
            (&["-B", "+B", "-B"], &[false, true, true], &["A"]),
            (&["+C", "-C"], &[false, false], &["A", "B"]),
        ];

        for (changes, taken, held) in cases {
            let gateway = FakeGateway::new();
            let mut handle = with(&gateway, Vec::new());
            let control = handle.control();
            let id = control.subscribe(Subscription::quotes(["A", "B"])).await.unwrap();
            let _reader = tokio::spawn(async move { while handle.next().await.is_some() {} });
            let mut peer = gateway.peer().await;
            peer.hello();
            let subscribe = peer.command("subscribe").await;
            peer.send(&accepted(&subscribe));
            let mut sent = Vec::new();

            for change in changes {
                let (sign, symbol) = change.split_at(1);
                let none: [&str; 0] = [];

                if sign == "+" {
                    control.modify_symbols(&id, [symbol], none).await.unwrap();
                } else {
                    control.modify_symbols(&id, none, [symbol]).await.unwrap();
                }

                sent.push(peer.command("modify").await["id"].clone());
            }

            for (modify, taken) in sent.iter().zip(taken) {
                if *taken {
                    peer.send(&json!({ "type": "modified", "ts": "2026-01-02T15:04:06Z", "id": modify, "subscription_id": "sub_1" }));
                } else {
                    peer.send(&json!({ "type": "error", "ts": "2026-01-02T15:04:06Z", "id": modify, "code": "limit_exceeded", "message": "Too many symbols." }));
                }
            }

            peer.close(4503);
            let mut next = gateway.peer().await;
            next.hello();

            assert_eq!(subscribed_symbols(&mut next).await, held, "{changes:?}");
        }
    }
}
