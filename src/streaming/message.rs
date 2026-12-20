//! The messages the stream sends, typed. Decimals are strings, as in the REST API, and times are strings (UTC, RFC 3339).
//!
//! The server may add fields and message types; a field this version does not know is ignored, a message it does not know (or cannot
//! read) is [`Message::Unrecognized`] with the JSON as it came, so a stream never stops for one. An enum answers
//! `Unrecognized(raw)` for a value it does not know.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models;

/// An enum of the protocol that keeps a value this version does not know, with the text as it came.
macro_rules! open_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident => $wire:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $($(#[$vmeta])* $variant,)+
            /// A value this version of the SDK does not know: the text is kept as it came.
            Unrecognized(String),
        }

        impl $name {
            /// The value as the protocol spells it.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Unrecognized(value) => value,
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = String::deserialize(deserializer)?;

                Ok(match value.as_str() {
                    $($wire => Self::$variant,)+
                    _ => Self::Unrecognized(value),
                })
            }
        }
    };
}

open_enum! {
    /// The state of one upstream connection of the server (a broker's, or a market data feed's).
    StreamState {
        /// The upstream is being opened.
        Connecting => "connecting",
        /// The upstream works.
        Open => "open",
        /// The upstream dropped and is being opened again.
        Reconnecting => "reconnecting",
        /// The upstream will not come back without a change on your side.
        Closed => "closed",
    }
}

open_enum! {
    /// Why an account or a source is not working.
    FailureReason {
        /// The broker refused the credentials.
        AuthFailed => "auth_failed",
        /// The broker's own connection limit was reached.
        ConnectionLimit => "connection_limit",
        /// The broker's data subscription does not cover it.
        InsufficientSubscription => "insufficient_subscription",
        /// The broker's symbol limit was reached.
        SymbolLimit => "symbol_limit",
        /// The connection is not set up for streaming.
        Misconfigured => "misconfigured",
        /// The broker did not accept a message.
        InvalidMessage => "invalid_message",
        /// The broker's stream failed.
        Upstream => "upstream",
        /// The broker's session is not available.
        SessionUnavailable => "session_unavailable",
        /// Access to the account was revoked.
        AccessRevoked => "access_revoked",
    }
}

open_enum! {
    /// What happened to an order, from its status transition.
    OrderEvent {
        /// The order was created.
        Created => "created",
        /// The order changed.
        Updated => "updated",
        /// The order filled in part.
        PartiallyFilled => "partially_filled",
        /// The order filled completely.
        Filled => "filled",
        /// The order was canceled.
        Canceled => "canceled",
        /// The broker rejected the order.
        Rejected => "rejected",
        /// The order expired.
        Expired => "expired",
        /// Another order replaced it.
        Replaced => "replaced",
    }
}

open_enum! {
    /// Why a snapshot was sent.
    SnapshotReason {
        /// You subscribed.
        Subscribe => "subscribe",
        /// The broker's stream reconnected.
        UpstreamReconnected => "upstream_reconnected",
        /// You sent a resync.
        ClientRequested => "client_requested",
        /// What the credential may stream changed.
        AccessChanged => "access_changed",
    }
}

open_enum! {
    /// Why the server is closing the stream, from a [`Goodbye`].
    GoodbyeReason {
        /// A restart or a deploy: wait `reconnect_after_ms`, then reconnect.
        GoingAway => "going_away",
        /// A newer connection took over.
        Replaced => "replaced",
        /// The session ended: renew sooner next time.
        SessionExpired => "session_expired",
        /// Access was removed: do not reconnect.
        AccessRemoved => "access_removed",
        /// A silent or idle connection: connect again when there is something to watch.
        Idle => "idle",
    }
}

open_enum! {
    /// Whether an account or a source of a subscription can stream now.
    SubscriptionState {
        /// It streams.
        Active => "active",
        /// It cannot stream now; see `reason`.
        Unavailable => "unavailable",
    }
}

open_enum! {
    /// Whether a position is long or short.
    Side {
        /// Profits when the price rises.
        Long => "long",
        /// Profits when the price falls.
        Short => "short",
    }
}

/// What this session may hold open.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Limits {
    /// Subscriptions open at once.
    pub max_subscriptions: u64,
    /// Symbols across all subscriptions (the market endpoint only).
    pub max_symbols: u64,
    /// The largest message a client may send.
    pub max_message_bytes: u64,
}

/// One connection account the credential may stream, with the channels this endpoint carries for it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamAccount {
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees, such as `topstep`.
    pub broker_slug: String,
    /// The platform that carries the stream, such as `projectx` for `topstep`.
    pub platform_broker_slug: String,
    /// What the credential may stream on this account, as this endpoint carries it.
    #[serde(default)]
    pub channels: Vec<models::StreamChannel>,
}

/// A market data feed TradersPost streams itself.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct StreamSource {
    /// Its id, such as `massive`.
    pub source: String,
    /// What the credential may stream from it.
    #[serde(default)]
    pub channels: Vec<models::StreamChannel>,
}

/// The first message of every connection.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Hello {
    /// When the server sent it.
    pub ts: String,
    /// Always `traderspost.stream.v1`.
    #[serde(default)]
    pub protocol: String,
    /// Identifies the session: quote it in a support request.
    pub session_id: String,
    /// When the session ends unless it is renewed (the client renews it by itself).
    pub expires_at: String,
    /// The pace of the heartbeat, in milliseconds.
    #[serde(default)]
    pub heartbeat_interval_ms: u64,
    /// What this session may hold open.
    pub limits: Limits,
    /// The accounts the credential may stream.
    #[serde(default)]
    pub accounts: Vec<StreamAccount>,
    /// The market data feeds the credential may take quotes from.
    #[serde(default)]
    pub sources: Vec<StreamSource>,
}

/// A symbol the server did not subscribe.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct RejectedSymbol {
    /// The symbol as it was sent.
    pub symbol: String,
    /// Why, such as `invalid_symbol`.
    pub code: String,
}

/// One account of a subscription, with its state.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct SubscribedAccount {
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees.
    pub broker_slug: String,
    /// The platform that carries the stream.
    pub platform_broker_slug: String,
    /// Whether the account can stream now.
    pub state: SubscriptionState,
    /// Why it cannot.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<FailureReason>,
}

/// One source of a subscription, with its state.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct SubscribedSource {
    /// The source's id.
    pub source: String,
    /// Whether the source can stream now.
    pub state: SubscriptionState,
    /// Why it cannot.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<FailureReason>,
}

/// The answer to a subscribe.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Subscribed {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the subscribe this answers (the id [`StreamControl::subscribe`](super::StreamControl::subscribe) returned).
    pub id: String,
    /// The server's id of the subscription, listed in `subscriptions` of its events.
    pub subscription_id: String,
    /// The channels the subscription covers.
    #[serde(default)]
    pub channels: Vec<models::StreamChannel>,
    /// The accounts, each with its state.
    #[serde(default)]
    pub accounts: Vec<SubscribedAccount>,
    /// Symbols that were not subscribed.
    #[serde(default)]
    pub rejected_symbols: Vec<RejectedSymbol>,
    /// The pacing of the quotes, when one was asked for.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_interval_ms: Option<u64>,
    /// The sources, each with its state.
    #[serde(default)]
    pub sources: Vec<SubscribedSource>,
}

/// A subscription ended.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Unsubscribed {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the unsubscribe this answers; absent when the server ended the subscription itself.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The subscription that ended.
    pub subscription_id: String,
}

/// The answer to a modify.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Modified {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the modify this answers.
    pub id: String,
    /// The subscription that changed.
    pub subscription_id: String,
    /// Symbols that were not subscribed.
    #[serde(default)]
    pub rejected_symbols: Vec<RejectedSymbol>,
    /// Accounts that were added, with their state.
    #[serde(default)]
    pub accounts: Vec<SubscribedAccount>,
}

/// The session was renewed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Reauthorized {
    /// When the server sent it.
    pub ts: String,
    /// The new end of the session.
    pub expires_at: String,
}

/// The answer to a ping.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Pong {
    /// When the server sent it; absent when the edge answered.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    /// The `id` of the ping.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Where a quote came from: an account (its fields are set) or a market data source (`source` is set).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Source {
    /// The connection account, when the quote came from an account's broker.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_account_id: Option<String>,
    /// `paper` or `live`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<models::TradingMode>,
    /// The broker the user sees.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub broker_slug: Option<String>,
    /// The platform that carries the stream.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform_broker_slug: Option<String>,
    /// The market data source, such as `massive`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// The latest quote of a symbol (conflated).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct QuoteEvent {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// Where the quote came from.
    pub source: Source,
    /// The quote.
    pub data: models::Quote,
}

/// The health of one account's upstream.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AccountStatus {
    /// When the server sent it.
    pub ts: String,
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees.
    pub broker_slug: String,
    /// The platform that carries the stream.
    pub platform_broker_slug: String,
    /// The channel whose upstream this is.
    pub channel: models::StreamChannel,
    /// Its state.
    pub state: StreamState,
    /// Why it is not open.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<FailureReason>,
    /// When it entered this state.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
}

/// The health of one market data source.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct SourceStatus {
    /// When the server sent it.
    pub ts: String,
    /// The source's id.
    pub source: String,
    /// The channel whose upstream this is.
    pub channel: models::StreamChannel,
    /// Its state.
    pub state: StreamState,
    /// Why it is not open.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<FailureReason>,
    /// When it entered this state.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
}

/// An account whose access ended.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AccessRemoved {
    /// The `id` of the connection account.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// Why, such as `access_removed`.
    pub reason: String,
}

/// The accounts the credential may stream changed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct AccessChanged {
    /// When the server sent it.
    pub ts: String,
    /// Accounts the credential may now stream.
    #[serde(default)]
    pub added: Vec<StreamAccount>,
    /// Accounts it may no longer stream.
    #[serde(default)]
    pub removed: Vec<AccessRemoved>,
    /// A hash of what the credential may stream: compare it for equality only.
    #[serde(default)]
    pub grant_version: u64,
}

/// One field a command was refused for.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct ErrorDetail {
    /// The field at fault.
    pub field: String,
    /// What is wrong with it.
    pub message: String,
}

/// A command was refused. The stream stays open.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct ServerError {
    /// When the server sent it.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    /// The `id` of the command that was refused.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// What to branch on, such as `validation_failed` or `wrong_endpoint`; ignore a code you do not know.
    pub code: String,
    /// A sentence for a person.
    pub message: String,
    /// The fields at fault.
    #[serde(default)]
    pub errors: Vec<ErrorDetail>,
}

/// The server is closing the stream. The client reconnects by itself unless the reason says not to.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Goodbye {
    /// When the server sent it.
    pub ts: String,
    /// Why.
    pub reason: GoodbyeReason,
    /// How long to wait before reconnecting, when the server says.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reconnect_after_ms: Option<u64>,
}

/// The execution that caused an order change.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct Fill {
    /// The broker's id of the execution, when it gives one.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    /// How much this fill filled.
    pub quantity: String,
    /// The price of this fill.
    pub price: String,
}

/// An order changed: the complete order after the change.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct OrderMessage {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// The account the change is on.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees.
    pub broker_slug: String,
    /// The platform that carries the stream.
    pub platform_broker_slug: String,
    /// Strictly increasing per stream (account, mode, channel): a gap means a missed event, so send a resync.
    pub seq: u64,
    /// What happened to the order.
    pub event: OrderEvent,
    /// The order, as REST shows it. For an order sized in money `quantity` is `"0"` until it fills.
    pub data: Box<models::Order>,
    /// The execution, on `partially_filled` and `filled`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fill: Option<Fill>,
}

/// What changed about one position.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct PositionChange {
    /// The symbol as TradersPost reads it.
    pub symbol: String,
    /// The asset class, such as `us_equity`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<String>,
    /// `long` or `short`.
    pub side: Side,
    /// The size, negative for a short. A decimal string.
    pub quantity: String,
    /// True when the position is closed.
    pub closed: bool,
    /// The average price it was entered at, when the broker says.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub average_entry_price: Option<String>,
}

/// A position changed.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[non_exhaustive]
pub struct PositionMessage {
    /// When the server sent it.
    pub ts: String,
    /// The subscriptions this frame is for.
    #[serde(default)]
    pub subscriptions: Vec<String>,
    /// The account the change is on.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees.
    pub broker_slug: String,
    /// The platform that carries the stream.
    pub platform_broker_slug: String,
    /// Strictly increasing per stream: a gap means a missed event.
    pub seq: u64,
    /// The position after the change.
    pub data: PositionChange,
}

/// The items of a snapshot.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SnapshotData {
    /// The orders of the account (`stream` is `orders`).
    Orders(Vec<models::Order>),
    /// The positions of the account (`stream` is `positions`); a short has a negative quantity.
    Positions(Vec<models::Position>),
    /// A stream this version does not know, with its items as they came.
    Unrecognized {
        /// The `stream` as it came.
        stream: String,
        /// The items as they came.
        items: Vec<Value>,
    },
}

/// The full state of the orders or the positions of one account. Replace what you hold with it; a large state comes in `parts` that
/// share one `seq` and are whole when all have arrived.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Snapshot {
    /// When the server sent it.
    pub ts: String,
    /// The subscription it is for.
    pub subscription_id: String,
    /// The account the state is of.
    pub connection_account_id: String,
    /// `paper` or `live`.
    pub mode: models::TradingMode,
    /// The broker the user sees.
    pub broker_slug: String,
    /// The platform that carries the stream.
    pub platform_broker_slug: String,
    /// Events continue from this `seq`.
    pub seq: u64,
    /// When the state was read.
    pub as_of: String,
    /// Why it was sent.
    pub reason: SnapshotReason,
    /// Which chunk this is, from 1.
    pub part: u32,
    /// How many chunks there are.
    pub parts: u32,
    /// The items of this chunk.
    pub data: SnapshotData,
}

impl Snapshot {
    /// The `stream` of the protocol this snapshot is of: `orders` or `positions`.
    pub fn stream(&self) -> &str {
        match &self.data {
            SnapshotData::Orders(_) => "orders",
            SnapshotData::Positions(_) => "positions",
            SnapshotData::Unrecognized { stream, .. } => stream,
        }
    }
}

impl Serialize for Snapshot {
    /// The message as the protocol sends it (`type`, `stream` and the items in `data`), so what is read can be forwarded as it is.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(Some(13))?;
        map.serialize_entry("type", "snapshot")?;
        map.serialize_entry("ts", &self.ts)?;
        map.serialize_entry("subscription_id", &self.subscription_id)?;
        map.serialize_entry("connection_account_id", &self.connection_account_id)?;
        map.serialize_entry("mode", &self.mode)?;
        map.serialize_entry("broker_slug", &self.broker_slug)?;
        map.serialize_entry("platform_broker_slug", &self.platform_broker_slug)?;
        map.serialize_entry("stream", self.stream())?;
        map.serialize_entry("seq", &self.seq)?;
        map.serialize_entry("as_of", &self.as_of)?;
        map.serialize_entry("reason", &self.reason)?;
        map.serialize_entry("part", &self.part)?;
        map.serialize_entry("parts", &self.parts)?;

        match &self.data {
            SnapshotData::Orders(items) => map.serialize_entry("data", items)?,
            SnapshotData::Positions(items) => map.serialize_entry("data", items)?,
            SnapshotData::Unrecognized { items, .. } => map.serialize_entry("data", items)?,
        }

        map.end()
    }
}

#[derive(Deserialize)]
struct RawSnapshot {
    ts: String,
    subscription_id: String,
    connection_account_id: String,
    mode: models::TradingMode,
    broker_slug: String,
    platform_broker_slug: String,
    stream: String,
    seq: u64,
    as_of: String,
    reason: SnapshotReason,
    part: u32,
    parts: u32,
    data: Vec<Value>,
}

impl Snapshot {
    fn from_value(value: Value) -> Result<Snapshot, serde_json::Error> {
        let raw: RawSnapshot = serde_json::from_value(value)?;
        let data = match raw.stream.as_str() {
            "orders" => SnapshotData::Orders(raw.data.into_iter().map(serde_json::from_value).collect::<Result<_, _>>()?),
            "positions" => SnapshotData::Positions(raw.data.into_iter().map(serde_json::from_value).collect::<Result<_, _>>()?),
            _ => SnapshotData::Unrecognized { stream: raw.stream, items: raw.data },
        };

        Ok(Snapshot {
            ts: raw.ts,
            subscription_id: raw.subscription_id,
            connection_account_id: raw.connection_account_id,
            mode: raw.mode,
            broker_slug: raw.broker_slug,
            platform_broker_slug: raw.platform_broker_slug,
            seq: raw.seq,
            as_of: raw.as_of,
            reason: raw.reason,
            part: raw.part,
            parts: raw.parts,
            data,
        })
    }
}

/// A message of the stream.
///
/// Match the ones you use and leave the rest to `_`: the enum is `#[non_exhaustive]`, so a message type added later is not a breaking
/// change, and one this version does not know arrives as [`Message::Unrecognized`] with its JSON.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Message {
    /// The first message of every connection (the client subscribes after it, by itself).
    Hello(Hello),
    /// A subscription was accepted.
    Subscribed(Subscribed),
    /// A subscription ended.
    Unsubscribed(Unsubscribed),
    /// A subscription changed.
    Modified(Modified),
    /// The session was renewed (the client does it by itself).
    Reauthorized(Reauthorized),
    /// The answer to a heartbeat.
    Pong(Pong),
    /// A quote.
    Quote(QuoteEvent),
    /// An account's upstream changed state.
    AccountStatus(AccountStatus),
    /// A market data source's upstream changed state.
    SourceStatus(SourceStatus),
    /// The accounts the credential may stream changed.
    AccessChanged(AccessChanged),
    /// A command was refused.
    Error(ServerError),
    /// The server is closing the stream.
    Goodbye(Goodbye),
    /// An order changed.
    Order(OrderMessage),
    /// A position changed.
    Position(PositionMessage),
    /// The full state of the orders or the positions of an account.
    Snapshot(Snapshot),
    /// A message this version does not know, or cannot read, as it came.
    Unrecognized(Value),
}

impl Message {
    /// The `type` of the protocol: `quote`, `order`, `account.status`, ... (what an unrecognized message says, or empty).
    pub fn kind(&self) -> &str {
        match self {
            Message::Hello(_) => "hello",
            Message::Subscribed(_) => "subscribed",
            Message::Unsubscribed(_) => "unsubscribed",
            Message::Modified(_) => "modified",
            Message::Reauthorized(_) => "reauthorized",
            Message::Pong(_) => "pong",
            Message::Quote(_) => "quote",
            Message::AccountStatus(_) => "account.status",
            Message::SourceStatus(_) => "source.status",
            Message::AccessChanged(_) => "access.changed",
            Message::Error(_) => "error",
            Message::Goodbye(_) => "goodbye",
            Message::Order(_) => "order",
            Message::Position(_) => "position",
            Message::Snapshot(_) => "snapshot",
            Message::Unrecognized(value) => value.get("type").and_then(Value::as_str).unwrap_or_default(),
        }
    }

    /// Reads a text frame. Never fails: what is not a message this version knows is [`Message::Unrecognized`].
    pub(crate) fn parse(text: &str) -> Message {
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Message::Unrecognized(Value::String(text.to_owned()));
        };

        Message::from_value(value)
    }

    fn from_value(value: Value) -> Message {
        fn read<T: serde::de::DeserializeOwned>(value: &Value, wrap: fn(T) -> Message) -> Option<Message> {
            T::deserialize(value).ok().map(wrap)
        }

        let kind = value.get("type").and_then(Value::as_str).unwrap_or_default().to_owned();
        let known = match kind.as_str() {
            "hello" => read(&value, Message::Hello),
            "subscribed" => read(&value, Message::Subscribed),
            "unsubscribed" => read(&value, Message::Unsubscribed),
            "modified" => read(&value, Message::Modified),
            "reauthorized" => read(&value, Message::Reauthorized),
            "pong" => read(&value, Message::Pong),
            "quote" => read(&value, Message::Quote),
            "account.status" => read(&value, Message::AccountStatus),
            "source.status" => read(&value, Message::SourceStatus),
            "access.changed" => read(&value, Message::AccessChanged),
            "error" => read(&value, Message::Error),
            "goodbye" => read(&value, Message::Goodbye),
            "order" => read(&value, Message::Order),
            "position" => read(&value, Message::Position),
            "snapshot" => Snapshot::from_value(value.clone()).ok().map(Message::Snapshot),
            _ => None,
        };

        known.unwrap_or(Message::Unrecognized(value))
    }
}

impl Serialize for Message {
    /// The message as the protocol sends it, `type` included, so a relay can forward what it reads without converting it. A message
    /// this version does not know is written as it came.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error;

        fn tagged<T: Serialize, E: Error>(kind: &str, inner: &T) -> Result<Value, E> {
            let mut value = serde_json::to_value(inner).map_err(E::custom)?;

            if let Value::Object(map) = &mut value {
                map.insert("type".to_owned(), Value::String(kind.to_owned()));
            }

            Ok(value)
        }

        // An order or a position names the stream it belongs to on the wire, though the type already says it.
        fn with_stream(stream: &str, mut value: Value) -> Value {
            if let Value::Object(map) = &mut value {
                map.insert("stream".to_owned(), Value::String(stream.to_owned()));
            }

            value
        }

        let value = match self {
            Message::Hello(inner) => tagged("hello", inner)?,
            Message::Subscribed(inner) => tagged("subscribed", inner)?,
            Message::Unsubscribed(inner) => tagged("unsubscribed", inner)?,
            Message::Modified(inner) => tagged("modified", inner)?,
            Message::Reauthorized(inner) => tagged("reauthorized", inner)?,
            Message::Pong(inner) => tagged("pong", inner)?,
            Message::Quote(inner) => tagged("quote", inner)?,
            Message::AccountStatus(inner) => tagged("account.status", inner)?,
            Message::SourceStatus(inner) => tagged("source.status", inner)?,
            Message::AccessChanged(inner) => tagged("access.changed", inner)?,
            Message::Error(inner) => tagged("error", inner)?,
            Message::Goodbye(inner) => tagged("goodbye", inner)?,
            Message::Order(inner) => with_stream("orders", tagged("order", inner)?),
            Message::Position(inner) => with_stream("positions", tagged("position", inner)?),
            Message::Snapshot(inner) => return inner.serialize(serializer),
            Message::Unrecognized(value) => return value.serialize(serializer),
        };

        value.serialize(serializer)
    }
}
