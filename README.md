# TradersPost Rust SDK

The Rust client for the [TradersPost API](https://docs.traderspost.io), generated from the API's OpenAPI description. Use it to
read and change your account, strategies, subscriptions, orders and positions from Rust code.

| | |
|---|---|
| Package | crate `traderspost` (`use traderspost::Client;`) |
| Requires | Rust 1.89 or newer |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Not published to crates.io yet. |

## Install

Until the crate is published, add the repository as a git dependency in `Cargo.toml`:

```toml
[dependencies]
traderspost = { git = "https://github.com/TradersPost/traderspost-rust" }
```

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: the client reads `TRADERSPOST_TOKEN` from the environment.

> **Streaming needs a broker account that can stream.** A **TradersPost Paper** account cannot stream: it is not in the streaming session. With only that account, opening a stream ends with `StreamError::Session` carrying `422 no_streamable_accounts` ("none of the broker accounts of this account can stream"). Connect a broker account (a broker's own paper account, such as Alpaca Paper, streams), or poll the orders and positions of the paper account over REST. See the [streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming).

## Quick start

```rust
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // The token is read from TRADERSPOST_TOKEN, and the server from TRADERSPOST_BASE_URL (https://api.traderspost.io when it is not set).
    let client = Client::builder().build()?;

    let page = client.strategies().list().owned(true).send().await?;
    for strategy in page.data {
        println!("{}", strategy.name);
    }

    Ok(())
}
```

## Configuration

`Client::builder()` sets a client up; `Client::new(token)` is `Client::builder().token(token).build()`. The quick start talks to production unless `TRADERSPOST_BASE_URL` is set: export it to point a program at another server without changing the code. `build()` fails with `Error::Config` when there is no token, so a missing token never turns into a request with an empty bearer.

| Builder method | Default | |
|---|---|---|
| `token(..)` | `TRADERSPOST_TOKEN` from the environment | The personal API token or OAuth access token. |
| `base_url(..)` | `TRADERSPOST_BASE_URL` from the environment, else `https://api.traderspost.io` | Another server: a local API, a proxy, a stub in a test. An invalid URL fails `build()` with `Error::Config`. |
| `gateway_url(..)` | `TRADERSPOST_GATEWAY_URL` from the environment, else the address each streaming session gives | Moves the [streams](#streaming) to a relay, a proxy or a local gateway: `wss://relay.internal:8443`, no path (the scheme, host and port of the session's address are replaced and its path is kept). An invalid value fails `build()` with `Error::Config`. The ticket is sent to that host: name only one you trust. |
| `timeout(..)` | 30 seconds | How long one request may take. A timeout is tried again like a failed connection. |
| `max_retries(..)` | 2 | How many times a call is tried again (0 sends it once). See [Retries and idempotency](#retries-and-idempotency). |
| `http_client(..)` | a new `reqwest::Client` | Your own `reqwest::Client`: proxy, TLS roots, connection pool. Its own timeout stays unless you set `timeout(..)`. |
| `user_agent_suffix(..)` | none | Added to the `User-Agent`: `traderspost-rust/0.1.0 my-app/2.0`. |

```rust
use std::time::Duration;
use traderspost::Client;

let client = Client::builder()
    .token(std::env::var("MY_TOKEN")?)
    .timeout(Duration::from_secs(10))
    .max_retries(3)
    .user_agent_suffix("my-app/2.0")
    .build()?;
```

### Trusting another certificate authority

A local API or a gateway behind your own certificate authority needs that CA trusted by the TLS of the crate. With the default `native-tls` it is the system's store (OpenSSL on Linux), and with `rustls` the platform's native roots; on Linux both read `SSL_CERT_FILE` and `SSL_CERT_DIR`, so one variable covers the REST calls **and** the streams, with no code:

```bash
export SSL_CERT_FILE=/etc/my-company/ca.pem
```

To trust it in code for the REST calls only, give the client your own HTTP client. `traderspost::reqwest` is the `reqwest` the crate uses, so the types match:

```rust
let ca = traderspost::reqwest::Certificate::from_pem(&std::fs::read("ca.pem")?)?;
let http = traderspost::reqwest::Client::builder().add_root_certificate(ca).build()?;
let client = traderspost::Client::builder().http_client(http).build()?;
```

A stream does not use that HTTP client: it opens its sockets with the system's trust (the variables above), or with the `Connector` you give it.

A `Client` is cheap to clone and safe to share between tasks and threads. The crate uses the platform's TLS (`native-tls`, the default); for `rustls` build with `default-features = false, features = ["rustls"]`. It needs Rust 1.89 or newer (tested in CI on 1.89, stable and beta). The reference of every method and type is the rustdoc of the crate: `cargo doc --open`, and [docs.rs/traderspost](https://docs.rs/traderspost) once it is published.

## The client

The client has one method per group of the API (`account()`, `strategies()`, `orders()`, `connection_accounts()`, ...) and each has one method per operation, named for what it does. A method takes the required parameters of the operation. When the operation has optional ones (filters, `limit`, the `Idempotency-Key`), it returns a request builder: set the ones you need by name, then `send().await`. Every call answers `Result<T, traderspost::Error>`.

```rust
let account = client.account().get().await?;
let page = client.strategies().list().owned(true).limit(10).send().await?;
let enabled = client.strategies().enable("strategy-id").send().await?;
let orders = client.orders().list("account-id").send().await?;
```

Ids and times are strings, and money and quantities are decimal strings, so nothing is rounded on the way and no other crate is needed to build a request. An optional field is an `Option` that is left out of the request while it is `None`; an enum answers `Unrecognized(raw)` for a value this version does not know, so a new server value never fails a whole page, and the raw value is sent back as it is. Scopes have readable constants (`Scope::WRITE_TRADING_LIVE`).

```rust
use traderspost::models::{CreateOrderInput, OrderSide, OrderTypeValue};

let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderTypeValue::Market);
input.quantity = Some("10.5".to_owned());

let order = client.orders().create("account-id", input).send().await?;
```

The answer of a call has a twin with the metadata: `send_with_meta()` answers a `Response<T>` with `data`, `status`, `request_id`, `replayed` (true when the API answers a repeated `Idempotency-Key` with the first result) and `headers`; a method without optional parameters has `get_with_meta()` and so on.

### Pagination

A list answers one page: `data` and `pagination`, whose `next_cursor` is the `cursor` of the next page. To walk every item without handling cursors, end the builder with `paginate()` instead of `send()`. It answers a `Pager`, a `futures::Stream` of `Result<Item, Error>` that fetches the next page only when the current one is used up, keeps the filters you set, owns the client it needs (return it, or move it to another task) and ends at the first error. Use `StreamExt` from `futures-util` (`take`, `try_collect`, `map`), or the `next()` of the pager itself.

```rust
let mut strategies = client.strategies().list().owned(true).paginate();
while let Some(strategy) = strategies.next().await {
    println!("{}", strategy?.name);
}
```

## Dry runs

Operations that change something can be previewed. Each has two methods: `enable(id)` does it and answers what it came to, `preview_enable(id)` answers what it would do and changes nothing. Both take the same parameters and builders.

```rust
let preview = client.strategies().preview_enable("strategy-id").send().await?;
for strategy in &preview.would_change {
    println!("would enable {}", strategy.name);
}

let enabled = client.strategies().enable("strategy-id").send().await?;
```

## Streaming

Real-time quotes, orders and positions need the `streaming` cargo feature, which adds the WebSocket library (`tokio-tungstenite`) and nothing else:

```toml
[dependencies]
traderspost = { git = "https://github.com/TradersPost/traderspost-rust", features = ["streaming"] }
```

`client.stream(Endpoint::Market)` is a stream of quotes and `client.stream(Endpoint::Trading)` one of orders and positions (the two endpoints of the [streaming API](public-api-streaming.md)). Add what you want with `subscribe(..)`, then `connect()` inside a Tokio runtime. The stream is a `futures::Stream` of `Result<Event, StreamError>`: read it with `next().await` (or `StreamExt`). The token needs the `stream:market` or `stream:trading` scope.

```rust
use traderspost::streaming::{Endpoint, Event, Message, Subscription};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder().build()?;

    // One stream for each endpoint: quotes on the market endpoint, orders and positions on the trading endpoint.
    let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250)).connect()?;
    let mut trading = client.stream(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect()?;

    loop {
        tokio::select! {
            Some(event) = quotes.next() => match event? {
                Event::Message(Message::Quote(quote)) => println!("{} {}", quote.data.symbol, quote.data.last.as_deref().unwrap_or("-")),
                Event::Reconnecting { reason, .. } => eprintln!("quotes: reconnecting: {reason}"),
                _ => {}
            },
            Some(event) = trading.next() => match event? {
                Event::Message(Message::Order(order)) => println!("order {} {}", order.data.symbol, order.data.status),
                Event::Message(Message::Position(position)) => println!("position {} {}", position.data.symbol, position.data.quantity),
                Event::Reconnecting { reason, .. } => eprintln!("trading: reconnecting: {reason}"),
                _ => {}
            },
            else => break,
        }
    }

    quotes.close().await;
    trading.close().await;

    Ok(())
}
```

An `Event` is a `Message` of the server (`Quote`, `Order`, `Position`, `Snapshot`, `AccountStatus`, `Hello`, `Goodbye`, ...) or a note that the client is reconnecting (`Event::Reconnecting { attempt, delay, reason }`: `attempt` counts from 1 since the last connection that stayed up, so attempt 1 is the first reconnect). Decimals are strings, as everywhere. `Message` and every enum in it are `#[non_exhaustive]`: keep a `_` arm. A message type this version does not know, or cannot read, is `Message::Unrecognized(json)` with the JSON as it came, so a new server message never stops a stream, and an unknown enum value is `Unrecognized(raw)`.

The client does the work of staying connected, so your loop only reads:

- **A new session for every connection**, because a ticket works once; the ticket goes in the `Authorization` header with the subprotocol `traderspost.v1`, and is never in a log line or an error message.
- **It subscribes after `hello`, and again after every reconnect.** Add and drop subscriptions of a running stream with `stream.control()` (`subscribe`, `unsubscribe`, `modify_symbols`, `resync`, `set_visible`); the control can be cloned and sent to other tasks.
- **It notices a dead connection**: a JSON `ping` every 20 seconds, and 60 seconds with nothing received reconnect.
- **It renews the session** three minutes before it ends (`reauthorize` with a new session's ticket), without dropping the stream.
- **It reconnects with a back-off**: 1 second doubling to 30 seconds, plus up to a second of jitter, starting again after a connection that stayed up 30 seconds. It waits what `goodbye.reconnect_after_ms` (plus jitter) or the `Retry-After` of a refused handshake say. Closing the stream ends the wait at once.
- **It stops** where retrying cannot help, with the reason as the last item of the stream: `StreamError::AccessRemoved` (`4403`), `Protocol` (`4400`), `Idle` (`4410`), and `Session` or `Handshake` for a token that cannot open a session. `StreamError::Replaced` (`4409`, a newer connection took over) is not reconnected unless you set `reconnect_on_replaced(true)`, because two programs that both reconnect would replace each other forever.

Events wait in a queue of 256 (`queue_capacity(..)`). When it is full the client stops reading the socket until you read: nothing is dropped, and a consumer that stays behind is handled by the server, which then sends only the latest quote of each symbol and finally closes the socket (`4509`), after which the client reconnects and the snapshots bring you up to date. `stream.close().await` stops the stream and waits for the socket to close; it can be called twice, and dropping the stream does the same without waiting. Neither leaves a task or a socket behind.

### Another gateway and your own connector

`gateway_url(..)` (or `TRADERSPOST_GATEWAY_URL`) makes the streams connect to a relay or a local gateway instead of the address the session gives; see [Trusting another certificate authority](#trusting-another-certificate-authority) for its certificate. For anything else (a pinned certificate, a proxy, a transport that is not a WebSocket), implement `Connector` (which opens a `Socket`) and give it to `connector(..)`; `session_source(..)` takes a `SessionSource` that answers the tickets from somewhere else than the API. The traits use the `async-trait` macro so that a stream can hold them as trait objects. The crate re-exports the macro, so you need no dependency of your own on it:

```rust
use traderspost::streaming::{async_trait, ConnectError, ConnectRequest, Connector, Frame, Socket, SocketError};

struct Relay;
struct RelaySocket;

#[async_trait]
impl Connector for Relay {
    async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
        // Open a socket to request.url with request.subprotocol and `Authorization: Bearer <request.ticket>`.
        Ok(Box::new(RelaySocket))
    }
}

#[async_trait]
impl Socket for RelaySocket {
    async fn send(&mut self, text: String) -> Result<(), SocketError> {
        Ok(())
    }

    async fn recv(&mut self) -> Result<Frame, SocketError> {
        Ok(Frame::Close(None))
    }

    async fn close(&mut self) {}
}
```

### Testing a stream

Enable the `testing` cargo feature (it includes `streaming`) for `traderspost::streaming::testing`: a `FakeGateway` that is the connector and the session source at once, with no network. Each time the stream connects, `gateway.peer().await` gives the server side of that connection, a `FakePeer`: `hello()`, `send(&json)`, `command("subscribe").await` (what the stream sent), `close(4503)`, `activity()`. Run the test with `#[tokio::test(start_paused = true)]` (the `test-util` feature of Tokio) and a minute of silence or an hour of back-off passes in no time.

```rust
use futures_util::StreamExt;
use serde_json::json;
use traderspost::streaming::testing::FakeGateway;
use traderspost::streaming::{Endpoint, Event, Message, Subscription};

#[tokio::test(start_paused = true)]
async fn the_code_reads_a_quote() -> Result<(), Box<dyn std::error::Error>> {
    let gateway = FakeGateway::new();
    let client = traderspost::Client::builder().token("test-token").build()?;
    let mut quotes = gateway.apply(client.stream(Endpoint::Market)).subscribe(Subscription::quotes(["AAPL"])).connect()?;

    let mut server = gateway.peer().await;
    server.hello();
    server.command("subscribe").await;
    server.send(&json!({
        "type": "quote", "ts": "2026-01-02T15:04:07Z", "subscriptions": ["sub_1"],
        "source": { "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca" },
        "data": { "symbol": "AAPL", "asset_class": "us_equity", "bid": "189.10", "ask": "189.12", "last": "189.11", "mark": null, "quoted_at": null, "status": "realtime", "source": null }
    }));

    while let Some(event) = quotes.next().await {
        if let Event::Message(Message::Quote(quote)) = event? {
            assert_eq!(quote.data.last.as_deref(), Some("189.11"));
            break;
        }
    }

    Ok(())
}
```

### Relaying messages

Every `Message` implements `serde::Serialize` and writes the JSON of the protocol, `type` included, so an application that forwards a stream to its own clients (a WebSocket of an axum server, a broadcast channel) does not convert anything: `serde_json::to_string(&message)`. `message.kind()` answers the `type` (`quote`, `order`, `account.status`, ...). The types stay `#[non_exhaustive]`, and what this version does not know is `Message::Unrecognized(json)`, forwarded as it came.

A **snapshot** is the full state of the orders or the positions of one account, sent when you subscribe, after a reconnect and after a `resync`. A large state comes in chunks:

| Field | Meaning |
|---|---|
| `part`, `parts` | This chunk is `part` of `parts` (from 1). The state is whole when `part == parts`. |
| `seq` | All the chunks of one state share the `seq` of the account and stream; the events that follow continue from it. |
| `reason` | Why it was sent: `subscribe`, `resync`, ... (`SnapshotReason`). |
| `stream()` | `orders` or `positions`; `data` is typed to match (`SnapshotData::Orders`, `SnapshotData::Positions`). |

A relay either forwards each chunk as it comes, or holds the chunks until the state is whole. Replace what you hold with a snapshot; do not merge it. A relay loop that holds them:

```rust
use futures_util::StreamExt;
use traderspost::streaming::{Endpoint, Event, Message, Subscription};

async fn relay(client: traderspost::Client, clients: tokio::sync::broadcast::Sender<String>) -> Result<(), Box<dyn std::error::Error>> {
    let mut trading = client.stream(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect()?;
    let mut chunks = Vec::new();

    while let Some(event) = trading.next().await {
        match event? {
            Event::Message(Message::Snapshot(snapshot)) => {
                let whole = snapshot.part == snapshot.parts;
                chunks.push(Message::Snapshot(snapshot));

                if whole {
                    for chunk in chunks.drain(..) {
                        let _ = clients.send(serde_json::to_string(&chunk)?);
                    }
                }
            }
            Event::Message(message @ (Message::Order(_) | Message::Position(_) | Message::AccountStatus(_))) => {
                let _ = clients.send(serde_json::to_string(&message)?);
            }
            _ => {}
        }
    }

    Ok(())
}
```

The stream's WebSocket library (`tokio-tungstenite`) is not part of the public API: a program that also depends on another version of it (axum's WebSocket support, for instance) has two in its tree, which is harmless.

See the [streaming guide](public-api-streaming.md) for the protocol, the close codes and the limits of a plan, and [Stream messages](public-api-reference/streaming.md) for every message.


## Errors

Every call answers `Result<T, traderspost::Error>`, one type for the whole client:

- `Error::Api(ApiError)`: the API answered with a problem. `status`, `code` (the stable name: `not_found`, `validation_failed`, `rate_limited`, ...), `message` (the problem's `detail`), `problem` (the whole body, with `errors` for a 422), `request_id` (quote it to support), `retry_after`, `outcome_unknown` (the call may have been applied: read the state before sending it again; also true when a 5xx kept the `Idempotency-Key`), `idempotency_key_kept`, `retryable` and `headers`. The `Display` of a 422 names the fields (`422 validation_failed: ... (quantity: Must be positive.)`).
- `Error::Transport { timeout, .. }`: no answer, the connection failed or the request timed out. The message has the causes (`error sending request: ... Connection refused`).
- `Error::Decode { .. }`: the answer could not be read.
- `Error::Config(..)`: the client is not set up right (no token).

`error.kind()` answers an `ErrorKind` (`Authentication` for 401, `Permission` for 403 and 402, `NotFound`, `Conflict`, `Validation`, `RateLimit`, `Server`, `Connection`, ...), with `is_authentication()`, `is_not_found()`, `is_validation()`, `is_rate_limit()` and so on, and `status()`, `code()`, `request_id()`, `retry_after()`, `retryable()` (by the same rules the client retries by) and `is_idempotency_in_progress()`. The message of an error never contains headers or the body, only the status, the code and the detail.

```rust
match client.strategies().enable("strategy-id").send().await {
    Ok(enabled) => println!("enabled: {}", enabled.enabled),
    Err(error) if error.is_not_found() => println!("no such strategy"),
    Err(error) if error.is_validation() => {
        for field in error.field_errors() {
            println!("{}: {}", field.field, field.message);
        }
    }
    Err(error) if error.is_rate_limit() => println!("wait {:?}", error.retry_after()),
    Err(error) if error.is_authentication() => println!("check the token"),
    Err(error) => return Err(error),
}
```

## Retries and idempotency

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) is sent with an `Idempotency-Key`: a random UUID for the call, or yours with `.idempotency_key("key")` on the builder. Every attempt of a call carries the same key. A call is tried again `max_retries` times (2 by default) with exponential backoff, jitter and the `Retry-After` the API sent (at most 30 seconds):

- A **read** (`GET`) is tried again after a 429, 502, 503 or 504 and after any connection failure or timeout.
- A **write** is tried again only after a 429, after a 503 that carries `Retry-After` (and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`), and after a connection that failed before the request was sent. A bare 502, a 503 without `Retry-After`, a 504 or a timeout while waiting for the answer may have been applied, so the write is not sent again: a missed order is better than a duplicate. Read the state, then decide.
- Placing or modifying an order, and closing a position or all of them, are stricter: they are tried again only after a 429 (the API's own rate limit, nothing reached the broker) and after a connection that failed before the request was sent, under the same key. Never after a 502, 503, 504, a timeout or a lost connection; read the orders or positions first.
- Any other 4xx is never tried again.

## Testing your code

Code that takes a `Client` is tested against a stub server: `base_url` points the client at it, and no network is used. Or keep what your application needs in a trait of your own, and give it a fake in tests (`+ Send` on the future lets `tokio::spawn` use it):

```rust
trait Trading {
    fn is_enabled(&self, strategy_id: &str) -> impl std::future::Future<Output = Result<bool, traderspost::Error>> + Send;
}

impl Trading for traderspost::Client {
    async fn is_enabled(&self, strategy_id: &str) -> Result<bool, traderspost::Error> {
        Ok(self.strategies().enable(strategy_id).send().await?.enabled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fake;

    impl Trading for Fake {
        async fn is_enabled(&self, _strategy_id: &str) -> Result<bool, traderspost::Error> {
            Ok(true)
        }
    }

    #[tokio::test]
    async fn the_fake_stands_in_for_the_client() {
        assert!(Fake.is_enabled("strategy-id").await.unwrap());
    }
}
```

## Versioning

The crate follows [semantic versioning](https://semver.org). While the version is `0.x`, a minor version may change the API; the API itself is versioned in the path (`/v1`). The error enums are `#[non_exhaustive]`: keep a wildcard arm.

## Safe trading

- Preview a write before you send it with its `preview_` method.
- Orders and other writes carry an `Idempotency-Key` automatically: the same key and request answers the first result and places nothing twice.
- Decimal amounts (quantities, prices) are **strings**, so nothing is rounded on the way.
- Errors are `application/problem+json` (RFC 9457) with a stable `code`.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
