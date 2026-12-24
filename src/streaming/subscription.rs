//! What to ask the stream for: [`Endpoint`] and [`Subscription`].

use std::collections::HashSet;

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

/// What [`Subscription::without_accounts`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Narrowed {
    Unchanged,
    Changed,
    Nothing,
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
    sources: Option<Vec<String>>,
    asset_classes: Option<Vec<String>>,
    events: Option<Vec<OrderEvent>>,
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

    /// Only these connection accounts (their ids). Every account of the credential when not set; an empty list
    /// is sent, and the gateway refuses it, as it does an empty list of [`sources`](Self::sources).
    pub fn accounts<I, S>(mut self, accounts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        // The gateway matches ids in lower case, the REST calls take either.
        self.accounts = Some(accounts.into_iter().map(|account| account.into().to_lowercase()).collect());
        self
    }

    /// Take quotes from these named market data feeds of TradersPost (the ids are in `hello.sources`, such as `massive` and `traderspost`).
    /// They are not accounts and need none: with only sources named, `accounts` is left out of the subscribe.
    pub fn sources<I, S>(mut self, sources: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.sources = Some(sources.into_iter().map(Into::into).collect());
        self
    }

    /// Only these asset classes (`orders` and `positions`). All of them when not set; an empty list is sent, and the gateway refuses it.
    pub fn asset_classes<I, S>(mut self, asset_classes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.asset_classes = Some(asset_classes.into_iter().map(Into::into).collect());
        self
    }

    /// Only these order events (`orders`). All of them when not set; an empty list is sent, and the gateway refuses it.
    pub fn events<I>(mut self, events: I) -> Self
    where
        I: IntoIterator<Item = OrderEvent>,
    {
        self.events = Some(events.into_iter().collect());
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

    /// Refuses a quotes subscription without symbols before it is kept or sent: the gateway refuses one, sources or not.
    pub(crate) fn check(&self) -> Result<(), Error> {
        if self.waits_for_symbols() {
            return Err(Error::Config("a quotes subscription needs symbols".to_owned()));
        }

        Ok(())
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

    /// Takes these accounts out of the subscription: an empty list is refused by the gateway and no list means every account, so
    /// with neither an account nor a source left it stays as it was and the answer is [`Narrowed::Nothing`].
    pub(crate) fn without_accounts(&mut self, gone: &HashSet<String>) -> Narrowed {
        let Some(accounts) = &self.accounts else { return Narrowed::Unchanged };
        let kept: Vec<String> = accounts.iter().filter(|account| !gone.contains(*account)).cloned().collect();

        if kept.len() == accounts.len() {
            return Narrowed::Unchanged;
        }

        if !kept.is_empty() {
            self.accounts = Some(kept);
        } else if self.sources.as_ref().is_some_and(|sources| !sources.is_empty()) {
            self.accounts = None;
        } else {
            return Narrowed::Nothing;
        }

        Narrowed::Changed
    }

    /// Quotes with every symbol removed: the gateway refuses such a subscribe, so none is sent until there is a symbol.
    pub(crate) fn waits_for_symbols(&self) -> bool {
        self.symbols.is_empty() && self.channels.contains(&models::StreamChannel::Quotes)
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

        if let Some(sources) = &self.sources {
            command["sources"] = json!(sources);
        }

        if let Some(asset_classes) = &self.asset_classes {
            command["asset_classes"] = json!(asset_classes);
        }

        if let Some(events) = &self.events {
            command["events"] = json!(events);
        }

        if let Some(milliseconds) = self.min_interval_ms {
            command["min_interval_ms"] = json!(milliseconds);
        }

        command
    }
}

#[cfg(test)]
mod empty_list_tests {
    use super::*;

    #[test]
    fn an_empty_list_is_sent_so_that_it_is_never_read_as_all() {
        let none: [&str; 0] = [];
        let command = Subscription::orders().accounts(none).asset_classes(none).events([]).command("s1");

        for field in ["accounts", "asset_classes", "events"] {
            assert_eq!(command[field], json!([]), "{command}");
        }

        assert_eq!(Subscription::quotes(["AAPL"]).sources(none).command("s2")["sources"], json!([]));
        assert_eq!(Subscription::orders().command("s3").as_object().map(serde_json::Map::len), Some(3));
    }

    #[test]
    fn an_account_id_is_subscribed_in_lower_case() {
        let command = Subscription::orders().accounts(["ACC-9A4C"]).command("s1");

        assert_eq!(command["accounts"], json!(["acc-9a4c"]), "{command}");
    }
}
