use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::Stream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::message::Message;
use super::socket::{Connector, WebSocketConnector};
use super::subscription::{Endpoint, Subscription};
use super::supervisor::{ApiSessions, Command, SessionSource, Settings, Supervisor};
use crate::{Client, Error};

/// What a stream yields.
#[derive(Clone, Debug)]
#[non_exhaustive]
#[allow(clippy::large_enum_variant)] // nearly every item is a message: boxing it would only add a pointer to the common case
pub enum Event {
    /// A message of the server.
    Message(Message),
    /// The connection ended and the client will connect again after `delay`. The next [`Message::Hello`] says it is back, and the
    /// subscriptions are sent again by themselves.
    Reconnecting {
        /// Which attempt this is since the last connection that stayed up, from 1: attempt 1 is the first reconnect.
        attempt: u32,
        /// How long the client waits first.
        delay: Duration,
        /// What ended the connection, with no credential in it.
        reason: String,
        /// Why the session could not be opened, when that is what failed: an [`Error::TokenProvider`] has the provider's own error as
        /// its [`source`](std::error::Error::source). After a handshake refused with HTTP 401 it is an authentication error. `None`
        /// for a socket that closed.
        error: Option<Arc<Error>>,
    },
    /// The session could not be renewed. It is asked again only when the token provider failed; otherwise the socket ends with
    /// its session and the client reconnects.
    RenewalFailed {
        /// What failed.
        reason: String,
    },
}

/// Why a stream ended. It is the last item of the stream: the client does not reconnect.
#[derive(Debug)]
#[non_exhaustive]
pub enum StreamError {
    /// Access was removed (`4403` or a `goodbye` of `access_removed`): a revoked token, a scope that is gone, or a ticket for the wrong endpoint.
    AccessRemoved,
    /// The server closed the stream with `4400`: it got a frame that is not JSON. Fix the client.
    Protocol,
    /// A newer connection replaced this one (`4409`). It is not reconnected unless [`StreamBuilder::reconnect_on_replaced`] is set.
    Replaced,
    /// The server closed an idle stream (`4410`) that had nothing subscribed: build a new one when there is something to watch.
    /// With a subscription the stream reconnects instead.
    Idle,
    /// A session could not be opened, and trying again would not help: the token is wrong or lacks the stream scope, or streaming is
    /// not enabled for the account.
    Session(Error),
    /// The server refused the upgrade with an HTTP status that retrying does not change.
    Handshake {
        /// The HTTP status.
        status: u16,
        /// What happened, with no credential in it.
        message: String,
    },
    /// The gateway refused a subscribe and no other subscription was accepted or waiting for its answer: the stream would
    /// deliver nothing. The [`Message::Error`] of the refusal comes just before.
    SubscriptionRefused {
        /// The id of the refused subscription ([`SubscriptionId::as_str`]).
        id: String,
        /// The `code` of the refusal.
        code: String,
        /// Its `message`.
        message: String,
    },
    /// The stream is closed: a command cannot be sent to it any more.
    Closed,
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamError::AccessRemoved => f.write_str("access to the stream was removed"),
            StreamError::Protocol => f.write_str("the server refused a message as a protocol error (4400)"),
            StreamError::Replaced => f.write_str("a newer connection replaced this stream (4409)"),
            StreamError::Idle => f.write_str("the server closed the stream as idle (4410)"),
            StreamError::Session(error) => write!(f, "the streaming session could not be opened: {error}"),
            StreamError::Handshake { status, message } => write!(f, "{message} (HTTP {status})"),
            StreamError::SubscriptionRefused { id, code, message } => write!(f, "the gateway refused subscription {id}, the only one: {code}: {message}"),
            StreamError::Closed => f.write_str("the stream is closed"),
        }
    }
}

impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StreamError::Session(error) => Some(error),
            _ => None,
        }
    }
}

/// The id of a subscription of a stream, to change or stop it. It is the client's own: it does not change on a reconnect.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SubscriptionId(String);

impl SubscriptionId {
    /// The id as sent to the server and echoed on [`Subscribed::id`](super::Subscribed::id).
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SubscriptionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(&self.0)
    }
}

/// The longest duration a setting takes (a year): a longer one, `Duration::MAX` for "never", would overflow the clock.
const LONGEST: Duration = Duration::from_secs(365 * 24 * 3600);

/// Sets up a stream: see [`Client::stream`].
pub struct StreamBuilder {
    client: Client,
    endpoint: Endpoint,
    subscriptions: Vec<Subscription>,
    queue_capacity: usize,
    settings: Settings,
    connector: Option<Arc<dyn Connector>>,
    sessions: Option<Arc<dyn SessionSource>>,
}

impl StreamBuilder {
    pub(crate) fn new(client: Client, endpoint: Endpoint) -> Self {
        StreamBuilder {
            client,
            endpoint,
            subscriptions: Vec::new(),
            queue_capacity: 256,
            settings: Settings {
                ping_interval: Duration::from_secs(20),
                silence_timeout: Duration::from_secs(60),
                renew_margin: Duration::from_secs(180),
                backoff_base: Duration::from_secs(1),
                backoff_max: Duration::from_secs(30),
                stable_after: Duration::from_secs(30),
                connect_timeout: Duration::from_secs(30),
                send_timeout: Duration::from_secs(10),
                reconnect_on_replaced: false,
                jitter: Arc::new(random_fraction),
            },
            connector: None,
            sessions: None,
        }
    }

    /// Subscribes to something as soon as the stream is connected, and again after every reconnect. Add more later with
    /// [`StreamControl::subscribe`].
    pub fn subscribe(mut self, subscription: Subscription) -> Self {
        self.subscriptions.push(subscription);
        self
    }

    /// How many events wait for the reader (256 by default, at least 1). When the queue is full the client stops reading the socket.
    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity.max(1);
        self
    }

    /// How often a `ping` is sent (20 seconds by default).
    pub fn ping_interval(mut self, interval: Duration) -> Self {
        self.settings.ping_interval = interval.min(LONGEST);
        self
    }

    /// How long nothing may arrive before the connection is taken as dead (60 seconds by default).
    pub fn silence_timeout(mut self, timeout: Duration) -> Self {
        self.settings.silence_timeout = timeout.min(LONGEST);
        self
    }

    /// How long before the session ends it is renewed (3 minutes by default).
    pub fn renew_margin(mut self, margin: Duration) -> Self {
        self.settings.renew_margin = margin.min(LONGEST);
        self
    }

    /// The reconnect back-off: `base` doubling up to `max`, plus up to `base` of jitter (1 and 30 seconds by default). A reconnect
    /// never comes sooner than `base` or one second, whatever the server asks, so a `0` cannot make a tight loop.
    pub fn backoff(mut self, base: Duration, max: Duration) -> Self {
        self.settings.backoff_base = base.min(LONGEST);
        self.settings.backoff_max = max.min(LONGEST);
        self
    }

    /// Connect again after a `4409` (a newer connection replaced this one) instead of ending the stream. Off by default: two programs
    /// that both reconnect would replace each other forever.
    pub fn reconnect_on_replaced(mut self, reconnect: bool) -> Self {
        self.settings.reconnect_on_replaced = reconnect;
        self
    }

    /// The source of the jitter, a number from 0 to 1 each time. A random one by default; a test sets a fixed one.
    pub fn jitter(mut self, jitter: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        self.settings.jitter = Arc::new(jitter);
        self
    }

    /// Opens the sockets with this connector instead of a WebSocket.
    pub fn connector(mut self, connector: impl Connector) -> Self {
        self.connector = Some(Arc::new(connector));
        self
    }

    /// Opens the sessions with this source instead of the API.
    pub fn session_source(mut self, sessions: impl SessionSource) -> Self {
        self.sessions = Some(Arc::new(sessions));
        self
    }

    /// Starts the stream. It connects in the background: the first item arrives when the server says hello. Call it inside a Tokio
    /// runtime.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when a subscription takes channels the endpoint does not carry (`quotes` on the market endpoint, `orders`
    /// and `positions` on the trading endpoint), when `ping_interval` or `silence_timeout` is zero, or when there is no Tokio runtime.
    pub fn connect(self) -> Result<StreamHandle, Error> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Config("a stream needs a Tokio runtime: call connect() inside one".to_owned()))?;
        if self.settings.ping_interval.is_zero() || self.settings.silence_timeout.is_zero() {
            return Err(Error::Config("ping_interval and silence_timeout must be longer than zero".to_owned()));
        }

        let counter = Arc::new(AtomicU64::new(0));
        let mut subscriptions = Vec::new();

        for subscription in self.subscriptions {
            if subscription.endpoint()? != self.endpoint {
                return Err(Error::Config(format!("this subscription is not carried by the {} endpoint", self.endpoint.as_str())));
            }

            subscription.check()?;
            subscriptions.push((next_id(&counter), subscription));
        }

        let initial = subscriptions.iter().map(|(id, _)| SubscriptionId(id.clone())).collect();
        let (events, receiver) = mpsc::channel(self.queue_capacity);
        let (commands, command_receiver) = mpsc::channel(64);
        let (cancel, cancelled) = watch::channel(false);

        #[cfg(not(feature = "native-tls"))]
        if self.client.ca_certificate.is_some() && self.connector.is_none() {
            return Err(Error::Config("a CA certificate for the streams needs the native-tls feature: use SSL_CERT_FILE or your own Connector".to_owned()));
        }

        let ca_certificate = self.client.ca_certificate.clone();
        let supervisor = Supervisor {
            endpoint: self.endpoint,
            settings: self.settings,
            sessions: self.sessions.unwrap_or_else(|| Arc::new(ApiSessions(self.client))),
            connector: self.connector.unwrap_or_else(|| Arc::new(WebSocketConnector::trusting(ca_certificate))),
            events,
            commands: command_receiver,
            cancel: cancelled,
            subscriptions,
        };

        Ok(StreamHandle {
            events: receiver,
            initial,
            control: StreamControl { endpoint: self.endpoint, commands, counter },
            cancel,
            task: Some(runtime.spawn(supervisor.run())),
        })
    }
}

fn next_id(counter: &AtomicU64) -> String {
    format!("s{}", counter.fetch_add(1, Ordering::Relaxed) + 1)
}

fn random_fraction() -> f64 {
    (uuid::Uuid::new_v4().as_u128() >> 64) as f64 / (u64::MAX as f64 + 1.0)
}

/// A running stream: a `futures::Stream` of `Result<Event, StreamError>`.
///
/// Read it with `StreamExt::next` (or the `next` method of the handle itself). Stop it with [`close`](StreamHandle::close), or by
/// dropping it: either way the socket is closed, the pending back-off sleep ends at once and the background task finishes.
pub struct StreamHandle {
    events: mpsc::Receiver<Result<Event, StreamError>>,
    control: StreamControl,
    initial: Vec<SubscriptionId>,
    cancel: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl StreamHandle {
    /// The next event, or `None` when the stream has ended (it was closed, or the last item was the [`StreamError`] that ended it).
    pub async fn next(&mut self) -> Option<Result<Event, StreamError>> {
        self.events.recv().await
    }

    /// The ids of the subscriptions the stream was built with, in the order they were added: pass one to the control to change or
    /// stop it.
    pub fn subscriptions(&self) -> &[SubscriptionId] {
        &self.initial
    }

    /// A handle to subscribe, unsubscribe and so on while the stream runs. It can be cloned and sent to other tasks.
    pub fn control(&self) -> StreamControl {
        self.control.clone()
    }

    /// Stops the stream and waits for the socket to be closed and the background task to finish. It can be called again (it
    /// returns at once), and it is safe to cancel: the stream is told to stop before the first await.
    pub async fn close(&mut self) {
        let _ = self.cancel.send(true);

        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Stream for StreamHandle {
    type Item = Result<Event, StreamError>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.poll_recv(context)
    }
}

impl Drop for StreamHandle {
    fn drop(&mut self) {
        let _ = self.cancel.send(true);
    }
}

impl fmt::Debug for StreamHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamHandle").field("endpoint", &self.control.endpoint).finish_non_exhaustive()
    }
}

/// Changes the subscriptions of a running stream. Cloneable; every method answers [`StreamError::Closed`] once the stream is over.
#[derive(Clone, Debug)]
pub struct StreamControl {
    endpoint: Endpoint,
    commands: mpsc::Sender<Command>,
    counter: Arc<AtomicU64>,
}

impl StreamControl {
    async fn send(&self, command: Command) -> Result<(), StreamError> {
        self.commands.send(command).await.map_err(|_| StreamError::Closed)
    }

    /// Adds a subscription. It is sent now (or after the next `hello` when the stream is reconnecting) and again after every
    /// reconnect. The answer ([`Message::Subscribed`]) carries the id this returns.
    ///
    /// # Errors
    ///
    /// [`StreamError::Session`] with an [`Error::Config`] when the endpoint does not carry its channels or quotes name no symbol, and [`StreamError::Closed`]
    /// when the stream is over.
    pub async fn subscribe(&self, subscription: Subscription) -> Result<SubscriptionId, StreamError> {
        match subscription.endpoint() {
            Ok(endpoint) if endpoint == self.endpoint => {}
            Ok(_) => return Err(StreamError::Session(Error::Config(format!("this subscription is not carried by the {} endpoint", self.endpoint.as_str())))),
            Err(error) => return Err(StreamError::Session(error)),
        }

        subscription.check().map_err(StreamError::Session)?;

        let id = next_id(&self.counter);
        self.send(Command::Subscribe { id: id.clone(), subscription }).await?;

        Ok(SubscriptionId(id))
    }

    /// Stops a subscription.
    pub async fn unsubscribe(&self, id: &SubscriptionId) -> Result<(), StreamError> {
        self.send(Command::Unsubscribe { id: id.0.clone() }).await
    }

    /// Adds and removes the symbols of a `quotes` subscription.
    pub async fn modify_symbols<A, R, S, T>(&self, id: &SubscriptionId, add: A, remove: R) -> Result<(), StreamError>
    where
        A: IntoIterator<Item = S>,
        R: IntoIterator<Item = T>,
        S: Into<String>,
        T: Into<String>,
    {
        self.send(Command::ModifySymbols { id: id.0.clone(), add: add.into_iter().map(Into::into).collect(), remove: remove.into_iter().map(Into::into).collect() }).await
    }

    /// Asks for a new snapshot of an `orders` or `positions` subscription, after a gap in `seq`.
    pub async fn resync(&self, id: &SubscriptionId) -> Result<(), StreamError> {
        self.send(Command::Resync { id: id.0.clone() }).await
    }

    /// Tells the server whether your app can be seen (`false` when it is in the background): a broker polled over REST is polled less
    /// often while everything that watches it is hidden.
    pub async fn set_visible(&self, visible: bool) -> Result<(), StreamError> {
        self.send(Command::Visible(visible)).await
    }
}

#[cfg(test)]
mod empty_quotes_tests {
    use super::*;

    #[tokio::test]
    async fn a_quotes_subscription_without_symbols_is_refused_at_once() {
        let client = crate::Client::new("token").unwrap();
        let none: [&str; 0] = [];

        let refused = client.stream(Endpoint::Market).subscribe(Subscription::quotes(none)).connect().err().unwrap();
        assert!(refused.to_string().contains("symbols"), "{refused}");

        let sourced = client.stream(Endpoint::Market).subscribe(Subscription::quotes(none).sources(["massive"])).connect();
        assert!(matches!(sourced, Err(Error::Config(_))), "sources do not stand in for symbols");

        let handle = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).connect().unwrap();
        assert!(matches!(handle.control().subscribe(Subscription::quotes(none)).await, Err(StreamError::Session(Error::Config(_)))));
    }
}
