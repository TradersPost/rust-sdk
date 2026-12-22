//! What to ask the stream for: [`Endpoint`] and [`Subscription`].

use serde_json::{json, Value};

use super::message::OrderEvent;
use crate::models;
use crate::Error;

/// The two endpoints of the streaming API. A stream is one socket on one of them: open both to follow quotes and orders.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum Endpoint {
    /// `quotes`, from your broker accounts and TradersPost's market data sources. Needs the `stream:market` scope.
    Market,
    /// `orders` and `positions` of your broker accounts. Needs the `stream:trading` scope.
    Trading,
}

impl Endpoint {
    /// The name the API uses for it.
    pub fn as_str(self) -> &'static str {
        match self {
            Endpoint::Market => "market",
            Endpoint::Trading => "trading",
        }
    }
}

/// One subscription: the channels, and what narrows them. It is sent after every `hello`, so it survives a reconnect.
///
/// ```
/// use traderspost::streaming::Subscription;
///
/// let quotes = Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250);
/// let trading = Subscription::orders_and_positions();
/// ```
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Subscription {
    channels: Vec<models::StreamChannel>,
    symbols: Vec<String>,
    accounts: Option<Vec<String>>,
    sources: Vec<String>,
    asset_classes: Vec<String>,
    events: Vec<OrderEvent>,
    min_interval_ms: Option<u32>,
}

impl Subscription {
    /// Quotes of these symbols (the market endpoint), in the spellings of the REST routes (`AAPL`, `BTC-USD`, `ESZ2026`). The accounts
    /// default to every account of the credential; narrow them with [`accounts`](Self::accounts) or take quotes from market data
    /// feeds with [`sources`](Self::sources).
    pub fn quotes<I, S>(symbols: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Subscription {
            channels: vec![models::StreamChannel::Quotes],
            symbols: symbols.into_iter().map(Into::into).collect(),
            ..Subscription::default()
        }
    }

    /// The orders of every account (the trading endpoint).
    pub fn orders() -> Self {
        Subscription { channels: vec![models::StreamChannel::Orders], ..Subscription::default() }
    }

    /// The positions of every account (the trading endpoint).
    pub fn positions() -> Self {
        Subscription { channels: vec![models::StreamChannel::Positions], ..Subscription::default() }
    }

    /// The orders and the positions of every account (the trading endpoint).
    pub fn orders_and_positions() -> Self {
        Subscription { channels: vec![models::StreamChannel::Orders, models::StreamChannel::Positions], ..Subscription::default() }
    }

    /// Only these connection accounts (their ids). Every account of the credential when not set.
    pub fn accounts<I, S>(mut self, accounts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.accounts = Some(accounts.into_iter().map(Into::into).collect());
        self
    }

    /// Take quotes from these named market data feeds of TradersPost (the ids are in `hello.sources`, such as `massive` and `traderspost`).
    /// They are not accounts and need none: with only sources named, `accounts` is left out of the subscribe.
    pub fn sources<I, S>(mut self, sources: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.sources = sources.into_iter().map(Into::into).collect();
        self
    }

    /// Only these asset classes (`orders` and `positions`).
    pub fn asset_classes<I, S>(mut self, asset_classes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.asset_classes = asset_classes.into_iter().map(Into::into).collect();
        self
    }

    /// Only these order events (`orders`). All of them when not set.
    pub fn events<I>(mut self, events: I) -> Self
    where
        I: IntoIterator<Item = OrderEvent>,
    {
        self.events = events.into_iter().collect();
        self
    }

    /// The most often a quote of one symbol is sent, in milliseconds (0 to 60000). The latest quote of each symbol is kept while it waits.
    pub fn min_interval_ms(mut self, milliseconds: u32) -> Self {
        self.min_interval_ms = Some(milliseconds);
        self
    }

    /// The endpoint that carries the channels of the subscription, or an error when they are split over both.
    pub(crate) fn endpoint(&self) -> Result<Endpoint, Error> {
        let market = self.channels.contains(&models::StreamChannel::Quotes);
        let trading = self.channels.iter().any(|channel| *channel != models::StreamChannel::Quotes);

        match (market, trading) {
            (true, false) => Ok(Endpoint::Market),
            (false, true) => Ok(Endpoint::Trading),
            _ => Err(Error::Config("a subscription takes the channels of one endpoint: quotes on the market endpoint, orders and positions on the trading endpoint".to_owned())),
        }
    }

    pub(crate) fn symbols(&self) -> &[String] {
        &self.symbols
    }

    pub(crate) fn add_symbols(&mut self, add: &[String], remove: &[String]) {
        self.symbols.retain(|symbol| !remove.contains(symbol));

        for symbol in add {
            if !self.symbols.contains(symbol) {
                self.symbols.push(symbol.clone());
            }
        }
    }

    /// The `subscribe` command, with the client's `id`.
    pub(crate) fn command(&self, id: &str) -> Value {
        let mut command = json!({ "op": "subscribe", "id": id, "channels": self.channels });

        if !self.symbols.is_empty() {
            command["symbols"] = json!(self.symbols);
        }

        if let Some(accounts) = &self.accounts {
            command["accounts"] = json!(accounts);
        }

        if !self.sources.is_empty() {
            command["sources"] = json!(self.sources);
        }

        if !self.asset_classes.is_empty() {
            command["asset_classes"] = json!(self.asset_classes);
        }

        if !self.events.is_empty() {
            command["events"] = json!(self.events);
        }

        if let Some(milliseconds) = self.min_interval_ms {
            command["min_interval_ms"] = json!(milliseconds);
        }

        command
    }
}
