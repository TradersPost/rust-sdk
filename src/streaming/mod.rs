//! Real-time quotes, orders and positions over WebSocket. Needs the `streaming` cargo feature.
//!
//! ```toml
//! traderspost = { version = "0.1", features = ["streaming"] }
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
//!   stayed up), waiting what `goodbye.reconnect_after_ms` or `Retry-After` say. The wait ends at once when the stream is closed.
//! - **Stops** on the close codes that say so: `4403` ([`StreamError::AccessRemoved`]), `4400` ([`StreamError::Protocol`]) and `4410`
//!   ([`StreamError::Idle`]). `4409` ([`StreamError::Replaced`]: a newer connection took over) is not reconnected unless you ask
//!   for it with [`StreamBuilder::reconnect_on_replaced`].
//!
//! Each of these ends the stream with that error as its last item, after which it yields `None`.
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
//!         Event::Reconnecting { attempt, delay, reason } => eprintln!("reconnecting (attempt {attempt}, in {delay:?}): {reason}"),
//!         _ => {}
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Open one stream on each endpoint to follow quotes and orders; they drop and return independently. A test replaces the network and
//! the session with [`Connector`] and [`SessionSource`], and runs on `tokio::time::pause`.

mod handle;
mod message;
mod socket;
mod subscription;
mod supervisor;
mod time;

pub use handle::{Event, StreamBuilder, StreamControl, StreamError, StreamHandle, SubscriptionId};
pub use message::*;
pub use socket::{ConnectError, ConnectRequest, Connector, Frame, Socket, SocketError, WebSocketConnector};
pub use subscription::{Endpoint, Subscription};
pub use supervisor::{SessionSource, Ticket};

use crate::Client;

impl Client {
    /// A stream on one endpoint: add subscriptions with [`StreamBuilder::subscribe`], then [`StreamBuilder::connect`]. See the
    /// [module](self) for what the client does for you.
    pub fn stream(&self, endpoint: Endpoint) -> StreamBuilder {
        StreamBuilder::new(self.clone(), endpoint)
    }
}
