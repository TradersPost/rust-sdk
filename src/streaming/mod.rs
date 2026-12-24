//! Real-time quotes, orders and positions over WebSocket. Needs the `streaming` cargo feature.
//!
//! ```toml
//! traderspost = { version = "0.4", features = ["streaming"] }
//! ```
//!
//! A stream is one socket on one of the two endpoints ([`Endpoint::Market`] for quotes, [`Endpoint::Trading`] for orders and
//! positions). It is a `futures::Stream` of [`Event`]s: the typed [`Message`]s of the server, and a note each time the client
//! reconnects. The client does the rest by itself:
//!
//! - **A new session for every connection**, because a ticket works once. The ticket goes in `Authorization: Bearer`, with the
//!   subprotocol `traderspost.v1`; it is never in a log line or an error message.
//! - **Subscribes after `hello`, and again after every reconnect.**
//! - **Notices a dead connection**: a JSON `ping` every 20 seconds, and 60 seconds of silence reconnect.
//! - **Renews the session** (`reauthorize`) three minutes before it ends, without dropping the stream.
//! - **Reconnects with a back-off** (1 s doubling to 30 s, plus up to a second of jitter, starting again after a connection that
//!   stayed up 30 seconds), waiting what `goodbye.reconnect_after_ms` or `Retry-After` say, and never less than one second or the
//!   back-off base, even after a clean close or a `0` from the server. The wait ends at once when the stream is closed. One reconnect
//!   is one session request. A renewal that fails is not asked again, unless it was the token provider that failed: the socket ends with its session and the
//!   reconnect opens the next.
//! - **Stops** when the only subscription is refused ([`StreamError::SubscriptionRefused`]), when the session or the handshake is refused for a reason asking again cannot fix (a client error other than 408 and
//!   429: a revoked token, a missing scope, no streamable account; a handshake 401 gets one retry with a fresh session), and on the close codes that say so: `4403` ([`StreamError::AccessRemoved`]), `4400` ([`StreamError::Protocol`]) and `4410` with nothing subscribed
//!   ([`StreamError::Idle`]). `4409` ([`StreamError::Replaced`]: a newer connection took over) is not reconnected unless you ask
//!   for it with [`StreamBuilder::reconnect_on_replaced`].
//!
//! Each of these ends the stream with that error as its last item, after which it yields `None`.
//!
//! [`Event::Reconnecting::attempt`](Event) counts from 1 since the last connection that stayed up: attempt 1 is the first reconnect.
//!
//! # Backpressure
//!
//! Events wait in a queue of [`StreamBuilder::queue_capacity`] (256 by default). When it is full the client stops reading the socket
//! until you read: nothing is dropped, and a consumer that stays behind is handled by the server (it sends only the latest quote of
//! each symbol, then closes the socket with `4509`, after which the client reconnects and the snapshots bring you up to date).
//!
//! # Example
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use traderspost::streaming::{Endpoint, Event, Message, Subscription};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = traderspost::Client::builder().build()?;
//!
//! let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL", "MSFT"])).connect()?;
//!
//! while let Some(event) = quotes.next().await {
//!     match event? {
//!         Event::Message(Message::Quote(quote)) => println!("{} {:?}", quote.data.symbol, quote.data.last),
//!         Event::Reconnecting { attempt, delay, reason, .. } => eprintln!("reconnecting (attempt {attempt}, in {delay:?}): {reason}"),
//!         _ => {}
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Open one stream on each endpoint to follow quotes and orders; they drop and return independently.
//!
//! # Paper accounts carry quotes only
//!
//! A TradersPost Paper account is an account like any other in the session, with the `quotes` channel only: its quotes arrive
//! tagged with its `connection_account_id`, for `accounts` `"all"` or when you name it. A token whose only streamable account is a Paper
//! account gets a market-only session, with no trading endpoint. Orders and positions need a broker account that streams (a broker's
//! own paper account, Alpaca Paper for instance): naming a Paper account for them is refused with `insufficient_scope`, and without such
//! an account `Endpoint::Trading` ends with [`StreamError::Session`] wrapping [`Error::Config`](crate::Error::Config) ("the session has
//! no trading endpoint"). A token with only `stream:trading` and no account that streams orders gets `422 no_streamable_accounts`
//! (`Error::code()`). Poll `connection_accounts().get_broker_account` and the orders and positions of a TradersPost Paper account over
//! REST instead. TradersPost's own market data feeds stay available by name with [`Subscription::sources`] (the ids are in `hello.sources`).
//!
//! # Another gateway, another CA
//!
//! [`ClientBuilder::gateway_url`](crate::ClientBuilder::gateway_url) moves the sockets to a relay, a
//! proxy or a local gateway: the scheme, host and port of every session address are replaced, and the path of the gateway becomes the prefix of
//! the session's path (`https://proxy.example/tp` reaches `wss://proxy.example/tp/stream/market`), as the path of the base URL is the prefix of the REST paths. The ticket is sent
//! to that host. The sockets use the TLS of the crate's feature (`native-tls`: the system's trust store, OpenSSL on Linux and so
//! `SSL_CERT_FILE` and `SSL_CERT_DIR`; `rustls`: the platform's native roots, which honour the same variables on Linux), so a
//! gateway behind your own certificate authority works with that CA in the system store or in `SSL_CERT_FILE`, with no code. For anything
//! else (a pinned certificate, a SOCKS proxy) implement [`Connector`]. REST calls take their own roots with
//! [`ClientBuilder::http_client`](crate::ClientBuilder::http_client) and `traderspost::reqwest::Client::builder().add_root_certificate(..)`.
//!
//! # Tests
//!
//! A test replaces the network and the session with [`Connector`] and [`SessionSource`] (the `testing` cargo feature has a ready-made
//! fake, [`testing::FakeGateway`](testing)), and runs on `tokio::time::pause`.
//!
//! # A relay
//!
//! Every [`Message`] is `Serialize` and writes the JSON of the protocol, `type` included, so a relay that forwards what it reads
//! to its own clients needs no conversion of its own. A snapshot comes in chunks: `parts` is how many there are, `part` which one
//! this is (from 1), and all the chunks of one state share the `seq` of the account and stream, so a relay either forwards each
//! chunk as it comes or holds them until `part == parts`; `reason` says why the state was sent (`subscribe`, `client_requested` after a `resync`, ...), and the
//! events that follow continue from `seq`.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use traderspost::streaming::{Endpoint, Event, Message, Subscription};
//!
//! # async fn run(clients: tokio::sync::broadcast::Sender<String>) -> Result<(), Box<dyn std::error::Error>> {
//! let client = traderspost::Client::builder().build()?;
//! let mut trading = client.stream(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect()?;
//! let mut snapshot_parts = Vec::new();
//!
//! while let Some(event) = trading.next().await {
//!     match event? {
//!         // Hold the chunks of a snapshot until the state is whole, then send it as one.
//!         Event::Message(Message::Snapshot(snapshot)) => {
//!             let whole = snapshot.part == snapshot.parts;
//!             snapshot_parts.push(Message::Snapshot(snapshot));
//!             if whole {
//!                 for part in snapshot_parts.drain(..) {
//!                     let _ = clients.send(serde_json::to_string(&part)?);
//!                 }
//!             }
//!         }
//!         Event::Message(message @ (Message::Order(_) | Message::Position(_) | Message::AccountStatus(_))) => {
//!             let _ = clients.send(serde_json::to_string(&message)?);
//!         }
//!         _ => {}
//!     }
//! }
//! # Ok(())
//! # }
//! ```

mod handle;
mod message;
mod socket;
mod subscription;
mod supervisor;
#[cfg(feature = "testing")]
#[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
pub mod testing;
mod time;

/// The attribute macro of the `async-trait` crate, re-exported so that implementing [`Connector`], [`Socket`] or [`SessionSource`]
/// needs no dependency of your own on it: write `#[traderspost::streaming::async_trait]` above the `impl`. The traits keep the macro
/// in their signatures (rather than `async fn`) so that a stream can hold them as trait objects.
pub use async_trait::async_trait;
pub use handle::{Event, StreamBuilder, StreamControl, StreamError, StreamHandle, SubscriptionId};
pub use message::*;
pub use socket::{ConnectError, ConnectRequest, Connector, Frame, Socket, SocketError, WebSocketConnector};
pub use subscription::{Endpoint, Subscription};
pub use supervisor::{SessionSource, Ticket};

use crate::Client;

impl Client {
    /// The address to connect to for a session's: the session's own, or its path (after the gateway's own path) on the gateway set with
    /// [`ClientBuilder::gateway_url`](crate::ClientBuilder::gateway_url).
    pub(crate) fn gateway_address(&self, session_url: &str) -> Result<String, crate::Error> {
        let Some(gateway) = self.gateway_url.as_deref() else {
            return Ok(session_url.to_owned());
        };

        let invalid = || crate::Error::Config(format!("the session's streaming address \"{session_url}\" cannot be moved to the gateway {gateway}"));
        let gateway = url::Url::parse(gateway).map_err(|_| invalid())?;
        let mut address = url::Url::parse(session_url).map_err(|_| invalid())?;
        let scheme = match gateway.scheme() {
            "http" | "ws" => "ws",
            _ => "wss",
        };

        address.set_scheme(scheme).map_err(|()| invalid())?;
        address.set_host(gateway.host_str()).map_err(|_| invalid())?;
        address.set_port(gateway.port()).map_err(|()| invalid())?;
        let path = format!("{}{}", gateway.path().trim_end_matches('/'), address.path());
        address.set_path(&path);

        Ok(address.into())
    }

    /// A stream on one endpoint: add subscriptions with [`StreamBuilder::subscribe`], then [`StreamBuilder::connect`]. See the
    /// [module](self) for what the client does for you.
    pub fn stream(&self, endpoint: Endpoint) -> StreamBuilder {
        StreamBuilder::new(self.clone(), endpoint)
    }
}
