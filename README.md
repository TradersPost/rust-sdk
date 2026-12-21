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

> **A TradersPost Paper account streams quotes, not orders or positions.** It is an account like any other in the streaming session, with `channels: ["quotes"]` only: its quotes arrive tagged with its `connection_account_id`, for `accounts` `"all"` or when you name it. A token whose only streamable account is a Paper account gets a market-only session. Orders and positions need a broker account that streams (a broker's own paper account, such as Alpaca Paper, does): naming a Paper account for them is refused with `insufficient_scope`, `client.stream(Endpoint::Trading)` ends with `StreamError::Session` wrapping `Error::Config` when the session has no trading endpoint, and you can poll them over REST. A token with only `stream:trading` and no account that streams orders gets `422 no_streamable_accounts`. See the [streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming).

## Quick start

```rust
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // The token is read from TRADERSPOST_TOKEN; the server is https://api.traderspost.io unless you call base_url(..).
    let client = Client::builder().build()?;

    let page = client.strategies().list().owned(true).send().await?;
    for strategy in page.data {
        println!("{}", strategy.name);
    }

    Ok(())
}
```

## Configuration

`Client::builder()` sets a client up; `Client::new(token)` is `Client::builder().token(token).build()`. The quick start talks to production: only `base_url(..)` points a client at another server, and no environment variable does (a stray variable must never send your token elsewhere). `build()` fails with `Error::Config` when there is no token, so a missing token never turns into a request with an empty bearer.

| Builder method | Default | |
|---|---|---|
| `token(..)` | `TRADERSPOST_TOKEN` from the environment | The personal API token or OAuth access token. |
| `base_url(..)` | `https://api.traderspost.io` (never read from the environment: see [Another environment](#another-environment-development-and-testing)) | Another server: a local API, a proxy, a stub in a test. An invalid URL fails `build()` with `Error::Config`. |
| `gateway_url(..)` | the address each streaming session gives (never read from the environment) | Moves the [streams](#streaming) to a relay, a proxy or a local gateway: `wss://relay.internal:8443`, no path (the scheme, host and port of the session's address are replaced and its path is kept). An invalid value fails `build()` with `Error::Config`. The ticket is sent to that host: name only one you trust. |
| `timeout(..)` | 30 seconds | How long one request may take, from sending to the whole answer (headers and body). A request that takes longer fails with a timeout error; the SDK never sends it again. |
| `http_client(..)` | a new `reqwest::Client` | Your own `reqwest::Client`: proxy, TLS roots, connection pool. Its own timeout stays unless you set `timeout(..)`. |
| `user_agent_suffix(..)` | none | Added to the `User-Agent`: `traderspost-rust/0.1.0 my-app/2.0`. |

```rust
use std::time::Duration;
use traderspost::Client;

let client = Client::builder()
    .token(std::env::var("MY_TOKEN")?)
    .timeout(Duration::from_secs(10))
    .user_agent_suffix("my-app/2.0")
    .build()?;
```

### Another environment (development and testing)

Production is the default: with no configuration a client talks to `https://api.traderspost.io` and the streams connect where the session says. The SDK never reads `TRADERSPOST_BASE_URL` or `TRADERSPOST_GATEWAY_URL` on its own (a stray variable must not send a real token to another server). A developer points it elsewhere in one of three explicit ways:

1. **Options:** `base_url(..)` (the API) and `gateway_url(..)` (the stream gateway; the default is the address the streaming session names).
2. **The opt-in helper `ClientBuilder::from_env()`**, which reads `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL` and nothing else. A variable that is empty counts as unset, and a method you call after it wins over the variable. It is for development, tests and the CI of your own app; a customer-facing app uses the plain constructor (`Client::new`, `Client::builder()`), which ignores both URL variables.
3. **A private certificate authority**, for a dev stack with its own CA (below).

```rust
use traderspost::{Client, ClientBuilder};

// 1. Options.
let staging = Client::builder().token("test-token").base_url("https://api.staging.example.com").gateway_url("wss://stream.staging.example.com").build()?;

// 2. The opt-in helper: TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, an option after it wins.
let from_env = ClientBuilder::from_env().timeout(std::time::Duration::from_secs(10)).build();
```

### Trusting a private certificate authority

A dev stack behind its own CA needs that CA trusted by the REST client **and** by the socket of a stream. The supported ways:

- **`ca_certificate_pem(pem)` or `ca_certificate_file(path)` on the builder** trusts the CA (as well as the system's) for the REST calls and for the sockets of the streams of that client, with no other code. It applies to the HTTP client the SDK builds: with your own `http_client(..)` add the certificate to that client instead (`build()` fails with `Error::Config` if both are set). For the streams it needs the default `native-tls` feature (with `rustls`, use the variables below or your own `Connector`).
- **`SSL_CERT_FILE` and `SSL_CERT_DIR`**: with the default `native-tls` the system's store (OpenSSL on Linux) reads them for the REST calls and the streams alike; with `rustls` the platform's native roots do on Linux.
- **Your own HTTP client** (`traderspost::reqwest::Client::builder().add_root_certificate(..)`) for the REST calls, and your own `Connector` for the sockets.

```rust
let client = traderspost::Client::builder().token("test-token").base_url("https://127.0.0.1:8443").ca_certificate_file("dev-ca.pem").build()?;
```

The REST client and the stream socket are tested against local TLS servers signed by a throwaway CA made in the test, with and without the CA.

A `Client` is cheap to clone and safe to share between tasks and threads. The crate uses the platform's TLS (`native-tls`, the default); for `rustls` build with `default-features = false, features = ["rustls"]`. It needs Rust 1.89 or newer (tested in CI on 1.89, stable and beta). The reference of every method and type is the rustdoc of the crate: `cargo doc --open`, and [docs.rs/traderspost](https://docs.rs/traderspost) once it is published.

## The client

The client has one method per group of the API (`account()`, `strategies()`, `orders()`, `connection_accounts()`, ...) and each has one method per operation, named for what it does. A method takes the required parameters of the operation. When the operation has optional ones (filters, `limit`, the `Idempotency-Key`), it returns a request builder: set the ones you need by name, then `send().await`. Every call answers `Result<T, traderspost::Error>`.

```rust
let account = client.account().get().await?;
let page = client.strategies().list().owned(true).limit(10).send().await?;
let enabled = client.strategies().enable("strategy-id").send().await?;
let orders = client.orders().list("account-id").send().await?;
```

Ids and times are strings (a model's `id` goes back as `&order.id`: a parameter that takes an id takes `&str`), and money and quantities are decimal strings, so nothing is rounded on the way and no other crate is needed to build a request. An optional field is an `Option` that is left out of the request while it is `None`; an enum answers `Unrecognized(raw)` for a value this version does not know, so a new server value never fails a whole page, and the raw value is sent back as it is. Scopes have readable constants (`TokenScope::WRITE_TRADING_LIVE`).

```rust
use traderspost::models::{CreateOrderInput, OrderSide, OrderType};

let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market);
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

`client.stream(Endpoint::Market)` is a stream of quotes and `client.stream(Endpoint::Trading)` one of orders and positions (the two endpoints of the [streaming API](https://docs.traderspost.io/docs/developer-resources/public-api-streaming)). Add what you want with `subscribe(..)`, then `connect()` inside a Tokio runtime. The stream is a `futures::Stream` of `Result<Event, StreamError>`: read it with `next().await` (or `StreamExt`). The token needs the `stream:market` or `stream:trading` scope.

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

A token whose only account is a TradersPost Paper account has a market-only session (no trading endpoint): the same quotes subscription works, and each quote is tagged with the Paper account's id (`quote.source.connection_account_id`). Take TradersPost's own market data feeds by name with `sources` (the ids are in `hello.sources`: `massive`, `traderspost`); naming only sources leaves `accounts` out of the subscribe:

```rust
use traderspost::streaming::{Endpoint, Subscription};

let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"]).sources(["massive"])).connect()?;
```

An `Event` is a `Message` of the server (`Quote`, `Order`, `Position`, `Snapshot`, `AccountStatus`, `Hello`, `Goodbye`, ...) or a note that the client is reconnecting (`Event::Reconnecting { attempt, delay, reason }`: `attempt` counts from 1 since the last connection that stayed up, so attempt 1 is the first reconnect). Decimals are strings, as everywhere. `Message` and every enum in it are `#[non_exhaustive]`: keep a `_` arm. A message type this version does not know, or cannot read, is `Message::Unrecognized(json)` with the JSON as it came, so a new server message never stops a stream, and an unknown enum value is `Unrecognized(raw)`.

The client does the work of staying connected, so your loop only reads:

- **A new session for every connection**, because a ticket works once; the ticket goes in the `Authorization` header with the subprotocol `traderspost.v1`, and is never in a log line or an error message.
- **It subscribes after `hello`, and again after every reconnect.** Add and drop subscriptions of a running stream with `stream.control()` (`subscribe`, `unsubscribe`, `modify_symbols`, `resync`, `set_visible`); the control can be cloned and sent to other tasks.
- **It notices a dead connection**: a JSON `ping` every 20 seconds, and 60 seconds with nothing received reconnect.
- **It renews the session** three minutes before it ends (`reauthorize` with a new session's ticket), without dropping the stream.
- **It reconnects with a back-off**: 1 second doubling to 30 seconds, plus up to a second of jitter, starting again after a connection that stayed up 30 seconds. It waits what `goodbye.reconnect_after_ms` (plus jitter) or the `Retry-After` of a refused session or handshake say, and never less than half a second or the back-off base, even after a clean close or a `0` from the server, so a server that closes at once cannot make a tight loop. A reconnect is one session request (a 429 or 503 waits its `Retry-After` first), and a session renewal that fails is asked again after 10 seconds doubling to 2 minutes, not at all after a refusal asking again cannot fix. Closing the stream ends the wait at once.
- **It stops** where retrying cannot help, with the reason as the last item of the stream: `StreamError::AccessRemoved` (`4403`), `Protocol` (`4400`), `Idle` (`4410`), and `Session` or `Handshake` for a refusal asking again cannot fix (a client error other than 408 and 429: a revoked token, a missing scope, no streamable account). A handshake refused with a 401 gets one retry with a fresh session; a second 401 in a row ends the stream, and a connection that reached `hello` gives the retry back. `StreamError::Replaced` (`4409`, a newer connection took over) is not reconnected unless you set `reconnect_on_replaced(true)`, because two programs that both reconnect would replace each other forever.

Events wait in a queue of 256 (`queue_capacity(..)`). When it is full the client stops reading the socket until you read: nothing is dropped, and a consumer that stays behind is handled by the server, which then sends only the latest quote of each symbol and finally closes the socket (`4509`), after which the client reconnects and the snapshots bring you up to date. `stream.close().await` stops the stream and waits for the socket to close; it can be called twice, and dropping the stream does the same without waiting. Neither leaves a task or a socket behind.

### Another gateway and your own connector

`gateway_url(..)` makes the streams connect to a relay or a local gateway instead of the address the session gives; see [Trusting a private certificate authority](#trusting-a-private-certificate-authority) for its certificate. For anything else (a pinned certificate, a proxy, a transport that is not a WebSocket), implement `Connector` (which opens a `Socket`) and give it to `connector(..)`; `session_source(..)` takes a `SessionSource` that answers the tickets from somewhere else than the API. The traits use the `async-trait` macro so that a stream can hold them as trait objects. The crate re-exports the macro, so you need no dependency of your own on it:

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

See the [streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming) for the protocol, the close codes and the limits of a plan, and [Stream messages](https://docs.traderspost.io/docs/developer-resources/public-api-reference/streaming) for every message.


## Errors

Every call answers `Result<T, traderspost::Error>`, one type for the whole client:

- `Error::Api(ApiError)`: the API answered with a problem. `status`, `code` (the stable name: `not_found`, `validation_failed`, `rate_limited`, ...), `message` (the problem's `detail`), `problem` (the whole body, with `errors` for a 422), `body` (the answer as text), `request_id` (quote it to support), `retry_after`, `idempotency_key` (what a write was sent with), `outcome_unknown` (see below), `idempotency_key_kept`, `retryable` (an advisory hint) and all the `headers`. The `Display` of a 422 names the fields (`422 validation_failed: ... (quantity: Must be positive.)`).
- `Error::Transport { timeout, outcome_unknown, idempotency_key, .. }`: no answer, the connection failed (`ErrorKind::Connection`) or the deadline passed (`ErrorKind::Timeout`). The message has the causes (`error sending request: ... Connection refused`) and `source()` is the cause.
- `Error::Decode { .. }`: the answer could not be read.
- `Error::Config(..)`: the client is not set up right (no token, a bad option), and `Error::InvalidArgument(..)`: an argument of the call is not usable (nothing was sent). Both are outside the API branch: `error.api()` is `None`.

`error.kind()` answers an `ErrorKind` (`BadRequest` for 400, `Authentication` for 401, `PaymentRequired` for 402, `Permission` for 403 (with `required_scopes()`), `NotFound`, `Conflict`, `Validation` for 422, `RateLimit`, `Server` for 5xx, `Other` for any other status such as 405, 410 or 413, with the status kept, and `Connection`, `Timeout`, `Decode`, `Config`, `InvalidArgument`), with `is_authentication()`, `is_not_found()`, `is_validation()`, `is_rate_limit()` and so on, and `status()`, `code()`, `request_id()`, `retry_after()`, `headers()`, `body()`, `idempotency_key()`, `retryable()` (an advisory hint: the SDK never retries; see [Retries and idempotency](#retries-and-idempotency)), `outcome_unknown()`, `required_scopes()`, `is_timeout()` and `is_idempotency_in_progress()`. The message of an error never contains headers or the body, only the status, the code and the detail.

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

**The SDK never retries a call: handle a failure yourself.** One call is one request: no repeat, no backoff, no sleeping on `Retry-After`. It is yours to decide whether to repeat it, when, and how many times.

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) is sent with an `Idempotency-Key`: a random UUID for the call, or yours with `.idempotency_key("key")` on the builder:

```rust
client.orders().create("account-id", input).idempotency_key("signal-4711").send().await?;
```

The error of a failed call has what you need to decide: `status()`, all the `headers()`, the parsed `problem()` and the raw `body()`, `request_id()`, `retry_after()` (a `Duration` from `Retry-After` in seconds or as an HTTP date, `None` when it is absent), and for a write the `idempotency_key()` it was sent with, also on a connection or timeout error, whose cause is `source()`. Repeat a write with that same key (`.idempotency_key(key)`) so the API does not do it twice: a repeat with the key gets the first answer back.

`error.outcome_unknown()` is true only for a **write** that may have been applied, with no definitive answer: a timeout, a lost connection or a stalled body after the request was sent, a 408, a bare 502, 503 or 504 (a 503 without `Retry-After`, or one that says `outcome_unknown` or `Idempotency-Key-Kept: true`). It is never true for a read, for a 4xx other than 408, or for a failure before the request was sent, and never together with `retryable()`. For placing, modifying or cancelling an order and closing a position, **any 5xx (500, 502, 503 with or without `Retry-After`, 504, ...) and a 408** is always unknown and never retryable, whatever `Retry-After` or the body say: the server cannot tell whether the order reached the broker. When `outcome_unknown` is true the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.

`error.retryable()` is an **advisory hint** only, true where repeating the same call (with the same key for a write) is safe:

- A **read** (`GET`): after a 429, 502, 503 or 504, and when there was no answer (a connection failure, a reset, a timeout).
- A **write**: only after a 429, after a 503 that carries `Retry-After` (and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`), and after a connection that failed before the request was sent.
- Placing, modifying or cancelling an order (or all of them), and closing a position or all of them: only after a 429 (the API's own rate limit, nothing reached the broker) and after a connection that failed before the request was sent. Never after a 503.
- It is false for a write after a bare 502, 503 or 504, a timeout, a reset or a body that stalled (it may have been applied: read the state, then decide; a missed order is better than a duplicate one), and for every other 4xx.

```rust
use std::time::Duration;

// The SDK sent the call once. Here the caller decides: wait what the API asked, then repeat the write with the same key.
match client.strategies().enable("strategy-id").send().await {
    Ok(enabled) => println!("enabled: {}", enabled.enabled),
    Err(error) if error.is_rate_limit() && error.retryable() => {
        let wait = error.retry_after().unwrap_or(Duration::from_secs(1));
        let key = error.idempotency_key().unwrap_or_default().to_owned();

        tokio::time::sleep(wait).await;
        client.strategies().enable("strategy-id").idempotency_key(key).send().await?;
    }
    Err(error) => return Err(error),
}
```

## Options of one call

Every call takes the same options, in every TradersPost SDK: a request has `.options(CallOptions)`, and an operation without optional parameters has a `*_with_options(.., CallOptions)` twin (it answers the `Response` with the metadata). `CallOptions` has `timeout` (the deadline of this call, headers and body, instead of the client's), `idempotency_key` (a write; the `.idempotency_key(..)` of the request wins; ignored on a read), `header(name, value)` (a trace id; it never replaces `Authorization`, `Content-Type`, `Accept` or `Idempotency-Key`, and a header that is not valid fails the call with `Error::InvalidArgument` before anything is sent) and `on_response` (a callback with the status, the headers and the request id of the final answer, a success or an error). **Cancellation is dropping the future** (a `tokio::select!` that lost, `tokio::time::timeout`, an aborted task). There is no `max_retries`: the SDK never retries.

```rust
use std::time::Duration;
use traderspost::CallOptions;

let options = CallOptions::new()
    .timeout(Duration::from_secs(5))
    .header("x-trace-id", "abc-123")
    .on_response(|info| println!("{} {:?}", info.status, info.request_id));

let strategies = client.strategies().list().options(options.clone()).send().await?;
let account = client.account().get_with_options(options).await?;
```

## Decimals

Money, quantities and prices are strings on the wire and stay strings in the answers, so nothing is rounded. `traderspost::Decimal` is a newtype over `String` (no extra crate): `"10.50".parse::<Decimal>()?` (it writes `1.5e3` out as `1500`, never in scientific notation, and `-0` as `0`), `Decimal::from(10)` for an integer, `Display`, `From<&str>`, and `.into()` for a field. There is no float constructor.

```rust
use traderspost::Decimal;

let mut input = input;
input.quantity = Some(Decimal::from(10).into());
input.limit_price = Some("189.50".parse::<Decimal>()?.into());
```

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
