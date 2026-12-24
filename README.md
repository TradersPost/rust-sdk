# TradersPost Rust SDK

The Rust client for the [TradersPost API](https://docs.traderspost.io), generated from the API's OpenAPI description. Use it to
read and change your account, strategies, subscriptions, orders and positions from Rust code.

| Property | Value |
|---|---|
| Package | crate `traderspost` (`use traderspost::Client;`) |
| Requires | Rust 1.89 or newer |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Version 0.5.0 is published to crates.io. |

## Install

```bash
cargo add traderspost --features streaming
cargo add tokio --features macros,rt-multi-thread
```

The `streaming` feature is for [real-time streams](#streaming): leave it out if you only call the REST API. The second line is what a program
with `#[tokio::main]` needs. Or name `traderspost = "0.5.0"` in `Cargo.toml`. The code says `use traderspost::Client;`.

The client is async and needs a runtime such as [Tokio](https://tokio.rs) to run. Real-time [streaming](#streaming) is the optional cargo feature `streaming`; the TLS library and the minimum Rust version are under [Configuration](#configuration).

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: read them from the environment. When you
pass no token, `Client::builder().build()` reads `TRADERSPOST_TOKEN`; with neither, building the client returns `Error::Config`,
and no call ever sends an empty bearer.

**The default API is production.** Unless you point it elsewhere with `base_url(..)`, the client talks to `https://api.traderspost.io`, and a token for a live account trades with real money: set it before you run an example against a
development or staging host, or the token goes to production. The only environment variable the client reads for its
settings is `TRADERSPOST_TOKEN`: no variable changes the address, so a stray one cannot send your token to another server.
A token without `write:trading:live` cannot place a live order whatever the address.

## Sign in with OAuth

An app that acts for other people asks each person to approve it instead of asking for their tokens: the OAuth 2.1 authorization code
flow with PKCE (`S256`), which the API supports with refresh tokens and apps that register themselves. The result is an OAuth access
token for [Authentication](#authentication): the account of the person who approved, and the scopes they approved.
`traderspost::oauth::OAuth` has one call for each step and needs neither a token nor a client. It sends nothing for the steps that need no server.

1. **Make the helpers** with your app: `OAuth::new(OAuthConfig::new(client_id))`. An app is a client id you registered (`oauth.register(name, &redirect_uris, ClientAuthMethod::None).await`), or the
   `https` address of a file it hosts (`ClientMetadataDocument` writes it). A server other than production says where its sign-in
   page is: read it with `oauth.discover().await` and give it to the helpers with `OAuthConfig::with_metadata(&metadata)`. Reading it checks that
   the server's `issuer` is exactly the address you asked, character for character. The helpers use `https` for every address; plain
   `http` is accepted only for `localhost`, `127.0.0.1` and `[::1]`.
2. **Build the authorization request** with `oauth.new_authorization_request(redirect_uri, &scopes, None, None)`: the address to send the person to, the redirect address you
   registered, and the scopes you ask for (`Scope` and `Scope::defaults()`; leave them out and the request names none, which the API reads as the
   two read scopes only; the helpers' default set, which you pass yourself, is read, configuration, paper trading and the two streams,
   never live trading). It returns `url`, `state` and `code_verifier`. Keep the state and the
   code verifier on your server, in the person's session, **never in the address or the browser**.
3. **Send the person to the address.** They sign in to TradersPost and approve or refuse.
4. **Read the redirect** with `parse_callback(callback_url, state, issuer)`: it gives the code only when the state is the one you kept and the answer
   comes from the authorization server you asked (the `iss` of RFC 9207). A redirect that repeats `state`, `iss` or `code` is refused.
   When the person said no, or anything is wrong, it raises `oauth::Error` (its `OAuth` variant holds an `OAuthError`), and the code is not used.
5. **Trade the code for tokens** with `oauth.exchange(code, redirect_uri, code_verifier, None).await` and the code verifier. A code works once: using it twice is an
   `invalid_grant` that also revokes the tokens it gave. If the call ends without an answer (a connection or timeout error, or a call
   you cancelled or aborted), or with an answer that cannot be used (a proxy's 5xx, not JSON, too large), the server may already have
   spent the code: start the sign-in again rather than send it twice.
6. **Use the access token** as the token of the client, where you would pass a personal API token ([Authentication](#authentication)).
7. **Renew it** with `oauth.refresh(refresh_token, &[], None).await` before it ends (`tokens.expired(margin)` (`margin` is a `Duration`) says when). The refresh token changes at each renewal:
   **store the new one**, and keep the tokens like passwords. A renewal may ask for fewer scopes than the approval gave, never more.
   A renewal that ends without an answer (a connection or timeout error, or a call you cancelled or aborted), or with an answer that
   cannot be used (a proxy's 5xx, not JSON, too large), may already have spent the old refresh token, and sending a spent one again
   revokes the whole grant: sign the person in again instead of retrying with it.
   A program that renews by itself (a token provider) therefore forgets the refresh token before it sends it, and keeps the new tokens in
   memory before it stores them, so a failure of either step never sends a spent token. It lets a renewal that has started finish and
   keeps its tokens, also when the caller that needed them gives up or the program is about to end.
   Programs that share one stored token need a lock that all of them take. Under it, each reads the stored tokens again and renews only
   if those have expired. It stores them **without** the refresh token before it sends it, so none is there to be sent twice, and stores
   the new tokens before it lets the lock go. If the renewal fails, it puts the old token back and never sends it again itself: another
   program, or a restart, may try it once. A program that finds no refresh token signs the person in again.

The tokens come back as `TokenSet`. The SDK does not store them, does not renew them by itself and does not listen for the
redirect: your app does, in the way its kind of app does it (a web page, a command line tool on a loopback address, a private-use
address scheme on a phone). Printing a `TokenSet` or turning it into JSON leaves the
tokens out on purpose, so store the access token, the refresh token, the expiry and the scopes yourself
(in an encrypted store, like a password) and rebuild the `TokenSet` from them with `TokenSet::new(access_token, "Bearer", Some(refresh_token), scopes, Some(expires_at))`.

**A server-side app with a secret** (a confidential app) passes it to the helpers (`OAuthConfig::new(client_id).client_secret(secret)`, and `.client_auth(ClientAuthMethod::ClientSecretBasic)` for Basic), which send it in the body of the
token request, or as HTTP Basic when you choose that: never both. Keep the secret out of source control, as for a token. A public app (a program people
install, a single-page app) has no secret and relies on PKCE.

**Errors.** Every refusal of an OAuth endpoint is `oauth::Error` (its `OAuth` variant holds an `OAuthError`), and it is not an error of a call of the API. It carries
`code`, `description`, `status`, `retry_after` and `challenge`: `invalid_grant` (a code or refresh token that is used, expired or revoked: sign the person in again),
`invalid_client` (a wrong secret), `invalid_scope`, `invalid_target`, and `temporarily_unavailable` with the wait it asks for when the
token endpoint's limit of 30 requests a minute for each app and address is passed. A server that cannot be reached is the connection or
timeout error of the SDK, as for any call. The helpers never follow a redirect, because a token request carries a secret: an answer that is
a redirect is a `bad_response`. If you give the helpers your own HTTP client, it must not follow redirects either.

```rust
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use traderspost::oauth::{parse_callback, OAuth, OAuthConfig, Scope, DEFAULT_AUTHORIZATION_URL};
use traderspost::Client;

const REDIRECT_URI: &str = "https://app.example/callback";

// The sign-in of an app, step by step, against a stand-in server on this machine: the credentials are made up and nothing leaves this
// program. In your app, leave out `base_url` and `authorization_endpoint`, keep the state and the code verifier in the person's session
// between steps 2 and 4, and send the person to `request.url`.
// Run: cargo run --bin oauth
#[tokio::main]
async fn main() -> Result<(), traderspost::oauth::Error> {
    let server = fake_server().await;

    if let Err(error) = sign_in(&server).await {
        match error.oauth_error() {
            // The person said no (access_denied), a wrong state, a refused code.
            Some(refusal) => println!("{}: {}", refusal.code, refusal.description),
            // No answer, a timeout.
            None => println!("{error}"),
        }

        return Err(error);
    }

    Ok(())
}

async fn sign_in(server: &str) -> Result<(), traderspost::oauth::Error> {
    // 1. Make the helpers with your app. They need no token and no client.
    let oauth = OAuth::new(OAuthConfig::new("my-app").client_secret("fake-client-secret").base_url(server).authorization_endpoint(DEFAULT_AUTHORIZATION_URL))?;

    // 2. Build the authorization request: keep state and code_verifier on your server, send the person to url.
    let request = oauth.new_authorization_request(REDIRECT_URI, &Scope::defaults(), None, None)?;
    println!("send the person to {}", request.url);

    // 3. The person approves, and the server sends them back to REDIRECT_URI. Here is that address, made up.
    let callback_url = format!("{REDIRECT_URI}?code=fake-code&state={}&iss={}", encode(&request.state), encode(server));

    // 4. Read the redirect: the code comes only when the state is yours and the answer is from the server you asked.
    let code = parse_callback(&callback_url, &request.state, server)?;

    // 5. Trade the code for tokens. A code works once.
    let mut tokens = oauth.exchange(&code, REDIRECT_URI, &request.code_verifier, None).await?;

    // 6. Use the access token: it is the token of a client, for the account of the person who approved.
    let _client = Client::new(tokens.access_token.clone())?;
    println!("signed in with the scopes {}", tokens.scopes.iter().map(Scope::as_str).collect::<Vec<_>>().join(" "));

    // 7. Renew before the access token ends, and store the new refresh token: it changes at each renewal. The margin of two hours is
    // longer than the hour this made-up token lives, so that this example takes the renewal path.
    if tokens.expired(Duration::from_secs(7200)) {
        if let Some(refresh_token) = tokens.refresh_token.clone() {
            tokens = oauth.refresh(&refresh_token, &[], None).await?;
            println!("renewed, with the scopes {}", tokens.scopes.iter().map(Scope::as_str).collect::<Vec<_>>().join(" "));
        }
    }

    Ok(())
}

fn encode(value: &str) -> String {
    value.bytes().map(|byte| if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) { char::from(byte).to_string() } else { format!("%{byte:02X}") }).collect()
}

// A stand-in for the token endpoint: it answers every request with a token that lives an hour and returns its address.
async fn fake_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a local port");
    let address = format!("http://{}", listener.local_addr().expect("its address"));

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];

                // Read the headers, then the body they announce.
                loop {
                    let read = socket.read(&mut chunk).await.unwrap_or(0);

                    if read == 0 {
                        return;
                    }

                    request.extend_from_slice(&chunk[..read]);

                    if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
                        let length = head.lines().find_map(|line| line.strip_prefix("content-length:")).and_then(|value| value.trim().parse::<usize>().ok()).unwrap_or(0);

                        if request.len() >= end + 4 + length {
                            break;
                        }
                    }
                }

                let body = r#"{"access_token":"fake-access-token","token_type":"Bearer","expires_in":3600,"refresh_token":"fake-refresh-token","scope":"read:account read:trading"}"#;
                let answer = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());

                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    address
}
```

[`examples/src/oauth.rs`](examples/src/oauth.rs) is compiled by CI.

**A token that changes while the program runs.** `token_provider` takes the place of `token`: the client asks your function before every
request and before every streaming session, keeps no value and refreshes nothing. Keep the `TokenSet`, refresh it when it has `expired`
and return `access_token`. The example follows the rules of [Sign in with OAuth](#sign-in-with-oauth) for a renewal:

- A renewal runs in a task of its own, shared by the calls: a call that is dropped or times out is not sent, and the renewal goes on.
- A program that ends while a renewal runs loses the new tokens, so wait for it first:

  ```text
  let (client, renewals) = client_for(oauth, store, traderspost::Client::builder())?;
  // ... use the client, then before the program ends:
  if let Err(error) = renewals.wait().await {
      eprintln!("the token was not renewed, sign in again: {error}");
  }
  ```

```rust
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use traderspost::oauth::{OAuth, TokenSet};

type Failure = Box<dyn std::error::Error + Send + Sync>;

/// Your storage of the tokens, shared by every process that uses them.
trait TokenStore: Send + Sync + 'static {
    /// A lock that holds across processes (a file or database lock), given up when it is dropped.
    fn lock(&self) -> Result<Box<dyn Send>, Failure>;
    fn load(&self) -> Result<TokenSet, Failure>;
    fn save(&self, tokens: &TokenSet) -> Result<(), Failure>;
}

#[derive(Default)]
struct State {
    tokens: Option<TokenSet>,
    /// Renewed here, but the store did not take them.
    unsaved: Option<TokenSet>,
    /// The refresh token this process must never send again.
    failed: Option<String>,
    /// Why the last renewal failed.
    error: Option<String>,
}

/// The renewals of a client. Call `wait` before the program ends: a renewal is a task, and ends with the runtime.
struct Renewals(Arc<Mutex<State>>);

impl Renewals {
    async fn wait(&self) -> Result<(), String> {
        self.0.lock().await.error.clone().map_or(Ok(()), Err)
    }
}

async fn renew<S: TokenStore>(oauth: &OAuth, store: Arc<S>, state: &mut State) -> Result<(), Failure> {
    let locking = store.clone();
    let _lock = tokio::task::spawn_blocking(move || locking.lock()).await??;
    let mut stored = store.load()?; // read again: another process may have renewed them

    if stored.refresh_token.is_none() {
        stored = state.unsaved.clone().unwrap_or(stored);
    }

    if !stored.expired(Duration::from_secs(60)) {
        state.tokens = Some(stored);

        return Ok(());
    }

    let token = stored.refresh_token.clone().filter(|token| state.failed.as_ref() != Some(token));
    let token = token.ok_or("sign in again: there is no refresh token that is safe to send")?;

    // Not in the store while it is sent: whoever sends it a second time revokes the grant, its access tokens too.
    let mut without = stored.clone();
    without.refresh_token = None;
    store.save(&without)?;
    state.unsaved = None;

    match oauth.refresh(&token, &[], None).await {
        Ok(next) => {
            if let Err(error) = store.save(&next) {
                eprintln!("the new tokens are not stored: {error}");
                state.unsaved = Some(next.clone());
            }

            state.tokens = Some(next);

            Ok(())
        }
        Err(error) => {
            state.failed = Some(token);

            if let Err(error) = store.save(&stored) {
                eprintln!("the refresh token is not put back, sign in again: {error}");
            }

            Err(error.into())
        }
    }
}

/// A client whose token is renewed when it expires.
fn client_for<S: TokenStore>(oauth: OAuth, store: Arc<S>, builder: traderspost::ClientBuilder) -> Result<(traderspost::Client, Renewals), traderspost::Error> {
    let state = Arc::new(Mutex::new(State::default()));
    let renewals = Renewals(state.clone());

    let client = builder
        .token_provider(move || {
            let (oauth, store, state) = (oauth.clone(), store.clone(), state.clone());

            async move {
                let mut state = state.lock_owned().await;

                if let Some(tokens) = state.tokens.as_ref().filter(|tokens| !tokens.expired(Duration::from_secs(60))) {
                    return Ok(tokens.access_token.clone());
                }

                // A task of its own, which holds the lock until it ends: the server may have rotated the token when this call is
                // dropped, and the answer must still be kept. The other calls wait for the lock.
                tokio::spawn(async move {
                    let renewed = renew(&oauth, store, &mut state).await;
                    state.error = renewed.as_ref().err().map(ToString::to_string);
                    renewed?;

                    Ok::<_, Failure>(state.tokens.as_ref().map(|tokens| tokens.access_token.clone()).unwrap_or_default())
                })
                .await?
            }
        })
        .build()?;

    Ok((client, renewals))
}
```

A provider that fails or returns an empty token fails the call with `Error::TokenProvider` before anything is sent, so a write is never of
unknown outcome because of it. A stream that has never connected ends with that error; once it has connected, a reconnect or a renewal asks the provider again after its back-off.

**A private certificate authority.** `OAuthConfig` has the same `ca_certificate_pem(..)` and `ca_certificate_file(..)` as the client:
`OAuthConfig::new(client_id).base_url(url).ca_certificate_file("ca.pem")`.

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

[`examples/src/quickstart.rs`](examples/src/quickstart.rs) is this snippet, and CI compiles it.
[`examples/src/dry-run-order.rs`](examples/src/dry-run-order.rs) previews an order: a dry run that changes nothing.
[`examples/src/another-environment.rs`](examples/src/another-environment.rs) points a client at another API, another gateway and a private certificate authority.
[`examples/src/stream-quotes.rs`](examples/src/stream-quotes.rs) streams quotes.
[`examples/src/stream-orders.rs`](examples/src/stream-orders.rs) streams orders and positions.

The quick start reads from the REST API, so it works with any token. The [streaming](#streaming) example's quotes work with any account, a TradersPost Paper account included; its orders and positions need a broker account that streams them (a Paper account carries quotes only).

## The client

`traderspost::Client` is the entry point. It has one method per group of the API (`account()`, `brokers()`, `connection_accounts()`, `connections()`, `options()`, `orders()`, `positions()`, `quotes()`, `signals()`, `strategies()`, `streaming()`, `subscriptions()`, `tickers()` and `trades()`) with one method per operation, named for what it does: the name the `tp` command line gives the operation.

A method takes the required parameters of the operation. When the operation has optional ones (filters, `limit`, the `Idempotency-Key`),
it returns a request builder: set the ones you need by name, then `send().await`. Every call answers `Result<T, traderspost::Error>`.

```rust
let account = client.account().get().await?;
let page = client.strategies().list().owned(true).limit(10).send().await?;
let orders = client.orders().list("account-id").send().await?;
```

Ids and times are strings (a model's `id` goes back as `&order.id`: a parameter that takes an id takes `&str`). An optional field is
an `Option` that is left out of the request while it is `None`. Scopes have readable constants
(`TokenScope::WRITE_TRADING_LIVE`).

```rust
use traderspost::models::{CreateOrderInput, OrderSide, OrderType};

let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market);
input.quantity = Some("10.5".to_owned());

let order = client.orders().create("account-id", input).send().await?;
```

**Clearing a setting.** A nullable optional field of a request is an `Option<Option<T>>`: `None` leaves it out, `Some(None)` sends `null`, which clears it, and `Some(Some(value))` sets it.

```rust
use traderspost::models::{QuantityCalculationMethod, UpdateStrategyInput};

let changes = UpdateStrategyInput {
    quantity_calculation_method: Some(Some(QuantityCalculationMethod::AmountPerPosition)),
    amount_per_position: Some(Some("1000".to_owned())),
    quantity: Some(None), // "quantity": null
    ..Default::default()
};
client.strategies().update("strategy-id").body(changes).send().await?;
```

The fields of an order (`CreateOrderInput`, `ModifyOrderInput`) stay a plain `Option`: an order has nothing to clear.

## Configuration

`Client::builder()` sets a client up; `Client::new(token)` is `Client::builder().token(token).build()`. The quick start talks to production: only `base_url(..)` points a client at another server.

| Builder method | Default | |
|---|---|---|
| `token(..)` | `TRADERSPOST_TOKEN` from the environment | The personal API token or OAuth access token. |
| `token_provider(..)` | none | In place of `token(..)`, never with it: an async function that returns the access token to send now, asked before every request and every streaming session. The wait for it counts against the timeout of the call: past it the call fails as a timeout with nothing sent. A function that blocks its thread is not covered. |
| `base_url(..)` | `https://api.traderspost.io` (never read from the environment: see [Another environment](#another-environment-development-and-testing)) | Another server: a local API, a proxy, a stub in a test. An invalid URL fails `build()` with `Error::Config`. |
| `gateway_url(..)` | the address each streaming session gives (never read from the environment) | Moves the [streams](#streaming) to a relay, a proxy or a local gateway: `wss://relay.internal:8443`. The scheme, host and port of the session's address are replaced, and the path of the gateway is the prefix of the session's path, as the path of `base_url(..)` is for REST (`https://proxy.example/tp` reaches `wss://proxy.example/tp/stream/market`; a trailing slash makes no difference). An invalid value fails `build()` with `Error::Config`. |
| `timeout(..)` | 30 seconds | How long one request may take, from sending to the whole answer (headers and body). A request that takes longer fails with a timeout error. |
| `http_client(..)` | a new `reqwest::Client` | Your own `reqwest::Client`: proxy, TLS roots, connection pool. Its own timeout stays unless you set `timeout(..)`. It must not retry: an error names one attempt, and an earlier one may have delivered the order. A write without an answer through it is of unknown outcome, also when the connection never opened. |
| `user_agent_suffix(..)` | none | Added to the `User-Agent`: `traderspost-rust/<version> my-app/2.0`. |

```rust
use std::time::Duration;
use traderspost::Client;

let client = Client::builder()
    .token(std::env::var("MY_TOKEN")?)
    .timeout(Duration::from_secs(10))
    .user_agent_suffix("my-app/2.0")
    .build()?;
```

The crate uses the platform's TLS (`native-tls`, the default); for `rustls` build with `default-features = false, features = ["rustls"]`. It needs Rust 1.89 or newer (tested in CI on 1.89, stable and beta).

The same in every SDK:

- **Token.** Pass it as `token(..)`, or set `TRADERSPOST_TOKEN`; [Authentication](#authentication) says what happens with neither.
- **Production by default.** The client calls `https://api.traderspost.io` unless you set `base_url(..)`; [Another environment](#another-environment-development-and-testing) shows the options and the opt-in helper that read an address.
- **Gateway.** `gateway_url(..)` moves the streams only (a path on it, such as a proxy at `/tp`, is kept in front of the stream path); left out, a stream connects to the address its streaming session names. The ticket is sent to that host: name only one you trust.
- **Timeout.** 30 seconds by default, for the headers and the body of one request.
- **Sharing.** A `Client` is cheap to clone and safe to share between tasks and threads.

## Another environment (development and testing)

A client talks to production unless you say otherwise ([Authentication](#authentication)). Pointing it elsewhere is always explicit, in one of
three ways, and the SDK never reads an address from the environment on its own.

1. **Options**: `base_url(..)` for the API and `gateway_url(..)` for the stream gateway (see [Configuration](#configuration)).
2. **The opt-in helper** `ClientBuilder::from_env()` reads `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL`, and nothing else, when you call it. A method you call after it wins over the variable. An empty variable counts as unset. It is for development, tests and the CI of your own app; a customer-facing app uses the plain constructor (`Client::new`, `Client::builder()`), which ignores both URL variables.
3. **A private certificate authority** (a development stack with its own CA): the builder trusts it for the REST calls and for the sockets of the streams, as [below](#trusting-a-private-certificate-authority).

Trust the CA rather than turning certificate verification off: the token travels in every request.

```rust
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // A development stack: its own API, its own stream gateway and a certificate authority of its own, which the client trusts for
    // the REST calls and for the streams. Nothing is read from the environment but the token (TRADERSPOST_TOKEN): to read the two
    // addresses from TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, start from `ClientBuilder::from_env()` instead.
    let client = Client::builder()
        .base_url("https://localhost:8443")
        .gateway_url("wss://localhost:8443")
        .ca_certificate_file("dev-ca.pem")
        .build()?;

    let account = client.account().get().await?;
    println!("{}", account.name);

    Ok(())
}
```

### Trusting a private certificate authority

A dev stack behind its own CA needs that CA trusted by the REST client **and** by the socket of a stream. The supported ways:

- **`ca_certificate_pem(pem)` or `ca_certificate_file(path)` on the builder** (and on `OAuthConfig`, for the [OAuth helpers](#sign-in-with-oauth)) trusts the CA (as well as the system's) for the REST calls and for the sockets of the streams of that client, with no other code. It applies to the HTTP client the SDK builds: with your own `http_client(..)` add the certificate to that client instead (`build()` fails with `Error::Config` if both are set). For the streams it needs the default `native-tls` feature (with `rustls`, use the variables below or your own `Connector`).
- **`SSL_CERT_FILE` and `SSL_CERT_DIR`**: with the default `native-tls` the system's store (OpenSSL on Linux) reads them for the REST calls and the streams alike; with `rustls` the platform's native roots do on Linux.
- **Your own HTTP client** (`traderspost::reqwest::Client::builder().add_root_certificate(..)`) for the REST calls, and your own `Connector` for the sockets.

```rust
let client = traderspost::Client::builder().token("test-token").base_url("https://127.0.0.1:8443").ca_certificate_file("dev-ca.pem").build()?;
```

The REST client and the stream socket are tested against local TLS servers signed by a throwaway CA made in the test, with and without the CA.

There is no option that turns certificate verification off: trust the CA instead. For a CA trusted by the system (and so by the streams), one variable is enough, with no code:

```bash
export SSL_CERT_FILE=/etc/my-company/ca.pem
```

To trust a CA in code for the REST calls only, give the client your own HTTP client. `traderspost::reqwest` is the `reqwest` the crate uses, so the types match; a stream does not use that HTTP client, it opens its sockets with the system's trust or with the [`Connector`](#another-gateway-and-your-own-connector) you give it:

```rust
let ca = traderspost::reqwest::Certificate::from_pem(&std::fs::read("ca.pem")?)?;
let http = traderspost::reqwest::Client::builder().add_root_certificate(ca).build()?;
let client = traderspost::Client::builder().http_client(http).build()?;
```

## Pagination

A list call answers one page: `data` holds the items and `pagination.next_cursor` is the `cursor` of the next page. To walk every item without handling cursors, use `paginate()` in place of `send()` at the end of the builder. It answers a `Pager`, a `futures::Stream` of `Result<Item, Error>`, which owns the client it needs (return it, or move it to another task). It requests a page only when the loop needs one, so you can stop early and the requests stop with you: nothing is read ahead, and no helper collects everything (each page is one request, so you decide how many to make). It keeps the filters you set, `limit` sets the size of a page, and the walk ends when the API says there is no next page or a page repeats its cursor. The stream yields the error and ends. Quotes and the expirations and strikes of options are not paged, so there is no next page to ask for: a call quotes at most 25 symbols, and strikes are the 12 rows nearest the current price unless you ask for more (200 at most).

```rust
let mut strategies = client.strategies().list().owned(true).paginate();
while let Some(strategy) = strategies.next().await {
    println!("{}", strategy?.name);
}
```

Use `StreamExt` from `futures-util` (`take`, `try_collect`, `map`), or the `next()` of the pager itself. A `cursor` you set on the builder starts the walk there.

## Per-call options

The options of a call apply to that call only; the client is untouched.

Every call takes the same options, in every TradersPost SDK: a request has `.options(CallOptions)`, and an operation without optional parameters has a `*_with_options(.., CallOptions)` twin (it answers the `Response` with the metadata). `CallOptions` has:

| Option | Meaning |
|---|---|
| `timeout` | This call's deadline, for the headers **and** the body, instead of the client's. |
| `idempotency_key` | A write only: the key this call is sent with, instead of the random one. A read or a preview given one is an invalid-argument error, since a key means nothing there. The `.idempotency_key(..)` of the request wins. A preview request has no `.idempotency_key(..)` and is sent with no key at all. The error is `Error::InvalidArgument`, returned before anything is sent. |
| `header(name, value)` | Extra request headers for this call (a trace id). `Authorization`, `Content-Type`, `Accept`, `User-Agent` and `Idempotency-Key` are the SDK's (add to the User-Agent with the client's own option): naming one is an invalid-argument error, and nothing is sent. The error is `Error::InvalidArgument`; so is a header name or value that is not valid. |
| `on_response` | A callback that receives the status, the headers and the request id of the final answer, an error answer included. |
| Cancelling: dropping the future | A `tokio::select!` that lost, `tokio::time::timeout` or an aborted task ends the call. |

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

`paginate()`, with the options set on the builder, passes the options to every page request. There is no per-call retry option: the SDK never retries.

## Dry runs

An operation that changes something and can be previewed comes as two methods: `enable(id)` does it and answers what
it came to, and `preview_enable(id)` sends the same request as a dry run (`dry_run=true`), changes **nothing** and answers
what the call would do. The API wraps a dry run as `{dry_run, result, preview}`; the SDK takes the member out for you, so a preview
is a model of its own (such as `StrategyTogglePreview`), never an envelope you have to take apart. A preview needs the same scopes
as the write. It changes nothing, so it takes no idempotency key.

```rust
use traderspost::models::{CreateOrderInput, OrderSide, OrderType};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // The token is read from TRADERSPOST_TOKEN.
    let client = Client::builder().build()?;

    // An order is placed on a connection account: take the first one of the token.
    let accounts = client.connection_accounts().list().send().await?;
    let Some(account) = accounts.data.first() else {
        println!("the token has no connection account");
        return Ok(());
    };

    let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market);
    input.quantity = Some("1".to_owned());

    // A preview sends the request as a dry run: every check of the real order, nothing is sent to the broker, and it takes no
    // idempotency key (it changes nothing). Call `create` with the same input to place the order.
    match client.orders().preview_create(&account.id.to_string(), input).send().await {
        Ok(plan) => {
            println!("{} on a {} account", plan.order.as_ref().map_or("no order", |order| order.symbol.as_str()), plan.mode);
            if let Some(estimated) = &plan.estimated {
                println!("about {} at {}", estimated.quantity.as_deref().unwrap_or("-"), estimated.price.as_deref().unwrap_or("-"));
            }
            for warning in &plan.warnings {
                println!("warning: {warning}");
            }
            for reason in &plan.blocked_by {
                println!("blocked: {reason}");
            }
        }
        Err(error) if error.is_validation() => {
            for field in error.field_errors() {
                println!("{}: {}", field.field, field.message);
            }
        }
        Err(error) => return Err(error),
    }

    Ok(())
}
```

## Errors

Every call answers `Result<T, traderspost::Error>`, one type for the whole client. `Error::Api(Box<ApiError>)` is the API's answer; `Error::Transport { .. }` no answer; `Error::Decode { .. }`, `Error::Config(..)` and `Error::InvalidArgument(..)` the rest. `error.kind()` answers an `ErrorKind` to branch on, with helpers (`is_not_found()`, `is_validation()`, `is_rate_limit()`, ...).

There is one kind for each status in the table below, and any other status has its own kind, so no refusal is lost. Connection, timeout, configuration and invalid-argument errors are not answers of the API: no whole answer arrived, or nothing was sent.

| Status | `ErrorKind` (helper) | When |
|---|---|---|
| 400 | `BadRequest` (`is_bad_request()`) | the request is malformed (a cursor that is not one, a body that is not JSON) |
| 401 | `Authentication` (`is_authentication()`) | the token is missing, wrong, expired or revoked |
| 402 | `PaymentRequired` (`is_payment_required()`) | the plan does not include it |
| 403 | `Permission` (`is_permission()`) | the token lacks a scope (`required_scopes()` names them), or the account may not do this |
| 404 | `NotFound` (`is_not_found()`) | there is no such thing on this account |
| 409 | `Conflict` (`is_conflict()`) | the call conflicts with the state, or its `Idempotency-Key` is in use by a call still running (`idempotency_in_progress`) |
| 422 | `Validation` (`is_validation()`) | a value is refused: `field_errors()` lists each field and why; the list is empty when the whole request is refused (`order_refused`, `idempotency_key_reused`), so switch on the code |
| 429 | `RateLimit` (`is_rate_limit()`) | too many requests; `retry_after()` says how long the API asks to wait |
| 5xx | `Server` (`is_server()`) | the API or a broker behind it failed |
| any other (405, 410, 413, ...) | `Other`, with the status kept | a refusal without a kind of its own |
| 2xx | `Decode` | the answer cannot be read as what the operation documents |
| none | `Connection` (`is_connection()`) | no whole answer arrived: refused, reset, cut off, DNS, TLS |
| none | `Timeout` (`is_timeout()`) | the deadline passed, before the headers or while the body was read |
| none | `Config` | the client was built without a token, or with an option that cannot work: nothing was sent |
| none | `InvalidArgument` (`is_invalid_argument()`) | an argument the client refuses before sending it: nothing was sent |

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

What an error holds (the status, the headers, the body and the problem only when the API answered):

| Member | Holds |
|---|---|
| `status()` | the HTTP status (`None` when there was no answer) |
| `code()` | the API's stable problem code (`not_found`, `validation_failed`, `rate_limited`, ...): switch on it, not on the message |
| `message` | what happened in a sentence: the problem's `detail`, else its `title`. The message of an error never contains headers or the body, only the status, the code and the detail. |
| `problem()` | the parsed `application/problem+json` body |
| `request_id()` | the id to quote to TradersPost support (the problem's, else the `X-Request-Id` header) |
| `retry_after()` | how long the API asked to wait, from `Retry-After` as seconds or as an HTTP date (an `Option<Duration>`) |
| `headers()` | all the headers of the answer |
| `body()` | the body of the answer, not parsed |
| `idempotency_key()` | for a write, the `Idempotency-Key` it was sent with (yours, or the one the SDK made), also when no whole answer came; empty for a read |
| `retryable()` | advice: whether sending the same call again is safe (below) |
| `outcome_unknown()` | whether a write may have been applied (below) |

`Error::Api(Box<ApiError>)` carries `status`, `code`, `message` (the problem's `detail`), `problem` (with `errors` for a 422), `body` (the answer as text), `request_id`, `retry_after`, `idempotency_key`, `outcome_unknown`, `retryable` and all the `headers` as fields, and `idempotency_key_kept` (the answer says `Idempotency-Key-Kept: true`: the key is still reserved). The `Display` of a 422 names the fields (`422 validation_failed: ... (quantity: Must be positive.)`). `error.api()` is the `ApiError`, and `None` for any error that is not an answer.

`Error::Transport { timeout, retryable, outcome_unknown, idempotency_key, .. }` is no answer: the connection failed (`ErrorKind::Connection`) or the deadline passed (`ErrorKind::Timeout`). Its message has the causes (`error sending request: ... Connection refused`) and `source()` is the cause. `Error::Decode { outcome_unknown, idempotency_key, .. }` is an answer that could not be read; for a write `outcome_unknown` is true and `idempotency_key` is the key it was sent with. `Error::Config(..)` is a client that is not set up right (no token, a bad option) and `Error::InvalidArgument(..)` an argument of the call that is not usable (nothing was sent); both are outside the API branch.

An error about a success answer keeps it in `body()`, except for an answer that holds a secret (`strategies().get_webhook`, `strategies().rotate_webhook`, `streaming().open`): there `body()` answers nothing, the message says it was left out, and there is no `source()`. An `OAuthError` never has the body. No error message repeats what a success answer held; the `source()` of other decode errors is the parser's, which may quote a value.

`retryable` is advice only: the SDK never retries a call, you decide. **`outcome_unknown`** is true only for a write that may have been applied and for which there is no definitive answer: a problem body that says `outcome_unknown: true` marks a write so on any status, a `4xx` included, as is a write answered `409` `idempotency_in_progress` (or a `409` whose body names no code), and a read and a preview never are; [Retries and idempotency](#retries-and-idempotency) says when, and what to do then.

## Retries and idempotency

**The SDK never retries a call: handle a failure yourself.** One call is one request: no repeat, no backoff, no sleeping on `Retry-After`, and no
option to turn retries on. Whether to repeat a call, when and how many times is yours to decide. A timeout, a `429`, a `5xx` or a lost connection
fails the call at once with an error (`Error`), and it holds what you need to decide (see [Errors](#errors)). A connection or timeout error has its cause as `source()`. A repeated key of `rotate_webhook` is the exception to the first result being answered: the new URL is a secret and is not kept, so the call fails with `Error::Api` and the code `secret_not_replayed`. So does any answer to a rotation (not a dry run) without a URL. Read the URL with `strategies().get_webhook()`, and do not rotate again with a new key. A `symbols` or `asset_classes` filter that names nothing (an empty list) is refused with `Error::InvalidArgument` before anything is sent: the API would refuse it with a `422`. The timeout covers
the whole answer, headers and body.

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) carries an `Idempotency-Key`: a random UUID for each call, or yours (`.idempotency_key("key")` on the builder). The error of a
failed write names the key it was sent with (`error.idempotency_key()`). To repeat a write, send it again with the **same** key: the API answers the first
result if the call was applied and applies it once if not, so nothing is done twice. A new key is a new call. The API keeps a key for 24 hours and answers a
repeated key with the first result and the header `Idempotent-Replayed: true`. One answer is not repeated in full: the new URL of a rotated
strategy webhook is a secret, so a repeated key of that call says the rotation was applied and leaves the URL out, and the SDK reports it as an
error with the code `secret_not_replayed`. Read the URL with the get-webhook call (`GET /v1/strategies/{id}/webhook`); do not
rotate again with a new key, which replaces the URL again. A call that failed before anything was applied does not use its key up. When
the answer says the key is kept (`Idempotency-Key-Kept: true`) the call may have been applied: the same key is refused with a `409`
`idempotency_in_progress` until the first call is settled, so read the state first. A missed order is better than a duplicate one.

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

`error.retryable()` is **advice only**, and the SDK never acts on it. It is true only where repeating the same call (a write: with the same idempotency key)
is safe:

- A read: after a `429`, `502`, `503` or `504`, and when no whole answer came (a timeout included).
- A write: only after a `429`, after a `503` that carries `Retry-After` and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`, and after a
  connection that failed before the request was sent (host not found, connection refused).
- A write that reaches a broker (placing, modifying or cancelling an order, cancelling all orders, closing a position, closing all positions, and the
  previews of them): only after a `429` (the API's own rate limit, nothing reached the broker) or a connection that failed before the request was sent,
  never after a `503`.
- It is false for a write after a bare `502`, `503` or `504`, a timeout, a lost connection or a body that stalled (it may have been applied: read the
  state, then decide), and for every other `4xx`.

`error.outcome_unknown()` is true only for a **write** that may have been applied, with no definitive answer. A problem body that says
`outcome_unknown: true`, or an answer with `Idempotency-Key-Kept: true`, marks a write unknown on **any** status, a `422` or a `500` included. It is also true for a write after a timeout, a lost connection or a
stalled body once the request was sent, a success answer that cannot be read, a `408`, or a bare `502`, `503` or `504` (a `503` without `Retry-After`); a `500` or any other `5xx` never counts on its own for a write that does not reach a broker. For a write
that reaches a broker (the list above) any `5xx` (`500`, `502`, `503` with or without `Retry-After`, `504`) and a `408` leave the outcome unknown,
whatever `Retry-After` or the body say: the API cannot tell whether the order reached the broker. A `5xx` whose
compressed body cannot be read leaves any write of unknown outcome, also with `Retry-After`: the unread body may have said so. It is never true for a read or a preview (a dry run
changes nothing), whatever the answer says, nor for a failure before the request was sent, nor for a `429` or another `4xx` whose body and headers do not say it
(one exception, below), and never together with the advice to retry. **When the
outcome is unknown the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.**

The exception is a write answered `409` `idempotency_in_progress`, or a `409` whose body names no code: its outcome is unknown too, because the answer does not say whether the first
call was applied. That code comes when a key is used again while the first call is still running (also when the HTTP library underneath sent the same request
a second time over a connection that had died), or when the key was kept by a call that may have been applied. With `Retry-After` the first call is
still running: wait that long and send the same request with the same key. Without `Retry-After` the same key is not run again: read the state, and
only if the change did not happen send it with a new key.

`error.is_idempotency_in_progress()` is true for the `409` `idempotency_in_progress`.

## The HTTP answer

A call answers the model, not the HTTP response. To read how the API answered (the status, the headers such as the rate limit, the request id to quote when you ask for help, and whether a repeated write was answered from its saved result by its `Idempotency-Key`), end the request with `send_with_meta()` in place of `send()`:

```rust
let answer = client.orders().create("account-id", input).send_with_meta().await?;
println!("{} {:?} {}", answer.status, answer.request_id, answer.replayed);
```

It answers a `Response<T>` with `data`, `status`, `request_id`, `replayed` (true when the API answers a repeated `Idempotency-Key` with the first result) and `headers`. A method without optional parameters has `get_with_meta()` and so on.

A call that fails gives you an error that carries the status, the headers and the request id (see Errors).

## Decimals

Money, quantities and prices are decimal strings on the wire and stay strings in every answer, so no digit is rounded or lost (`"190.45"`). The API takes a plain decimal in a request: digits, an optional minus sign and a fraction, no exponent. `traderspost::Decimal` is a newtype over `String` (no extra crate): `"10.50".parse::<Decimal>()?` (it writes `1.5e3` out as `1500`, never in scientific notation, and `-0` as `0`), `Decimal::from(10)` for an integer, `Display`, `From<&str>`, and `.into()` for a field. There is no float constructor.

Do not build an amount from a binary float: `0.1 + 0.2` is not `0.3`.

```rust
use traderspost::Decimal;

let mut input = input;
input.quantity = Some(Decimal::from(10).into());
input.limit_price = Some("189.50".parse::<Decimal>()?.into());
```

## Streaming

Streaming gives you real-time **quotes, orders and positions** over WebSockets, as typed messages. It speaks the protocol of the
[streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming), and a stream only reads: it never places,
changes or cancels an order. Decimals are strings, as everywhere in the SDK.

The API has two endpoints, one for market data and one for trading, and the token needs the scope of each one you use:

| Endpoint | Carries | Scope |
|---|---|---|
| market | `quotes` | `stream:market` |
| trading | `orders` and `positions` | `stream:trading` |

A **session** (`POST /v1/streaming/sessions`) lists the endpoints your token may use with one single-use **ticket** for each, the
`accounts` it can carry (with the `channels` each may receive) and the `limits` of your plan. The SDK opens a session for every connection,
connects each socket with its ticket, subscribes, and opens only the sockets your subscriptions need: quotes use the market endpoint,
orders and positions the trading endpoint. A plan allows a few connections for each endpoint (the `limits` of the session say how many), and
a newer connection beyond that closes the oldest with `4409`.

Real-time streams need the `streaming` cargo feature, which adds the WebSocket library (`tokio-tungstenite`) and nothing else:

```toml
[dependencies]
traderspost = { version = "0.5.0", features = ["streaming"] }
```

`client.stream(Endpoint::Market)` is a stream of quotes and `client.stream(Endpoint::Trading)` one of orders and positions. Add what you want with `subscribe(..)`, then `connect()` inside a Tokio runtime. The stream is a `futures::Stream` of `Result<Event, StreamError>`: read it with `next().await` (or `StreamExt`).

```rust
use traderspost::streaming::{Endpoint, Event, Message, Subscription};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The token is read from TRADERSPOST_TOKEN and needs the stream:market scope.
    let client = Client::builder().build()?;

    let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250)).connect()?;

    while let Some(event) = quotes.next().await {
        match event {
            Ok(Event::Message(Message::Quote(quote))) => println!("{} {}", quote.data.symbol, quote.data.last.as_deref().unwrap_or("-")),
            Ok(Event::Reconnecting { reason, .. }) => eprintln!("reconnecting: {reason}"),
            Ok(_) => {}
            // The stream ends by itself only for an error that asking again cannot fix (a revoked token, a missing scope).
            Err(error) => {
                eprintln!("the stream ended: {error}");
                break;
            }
        }
    }

    quotes.close().await;

    Ok(())
}
```

Orders and positions are one stream on the trading endpoint. After every connect and reconnect it begins with snapshots of the state, which replace what you hold:

```rust
use traderspost::streaming::{Endpoint, Event, Message, SnapshotData, Subscription};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The token is read from TRADERSPOST_TOKEN and needs the stream:trading scope.
    let client = Client::builder().build()?;

    let mut trading = client.stream(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect()?;

    while let Some(event) = trading.next().await {
        match event {
            // After every (re)connect the state arrives as a snapshot: replace what you hold with it, do not merge it.
            Ok(Event::Message(Message::Snapshot(snapshot))) => match &snapshot.data {
                SnapshotData::Orders(orders) => println!("{} orders, part {} of {}", orders.len(), snapshot.part, snapshot.parts),
                SnapshotData::Positions(positions) => println!("{} positions, part {} of {}", positions.len(), snapshot.part, snapshot.parts),
                _ => {}
            },
            Ok(Event::Message(Message::Order(order))) => println!("order {} {}", order.data.symbol, order.data.status),
            Ok(Event::Message(Message::Position(position))) => println!("position {} {}", position.data.symbol, position.data.quantity),
            Ok(Event::Reconnecting { reason, .. }) => eprintln!("reconnecting: {reason}"),
            Ok(_) => {}
            // The stream ends by itself only for an error that asking again cannot fix (a revoked token, a missing scope).
            Err(error) => {
                eprintln!("the stream ended: {error}");
                break;
            }
        }
    }

    trading.close().await;

    Ok(())
}
```

To read both in one task, `select!` over the two streams (`tokio::select! { Some(event) = quotes.next() => .., Some(event) = trading.next() => .. }`).

An `Event` is a `Message` of the server (`Quote`, `Order`, `Position`, `Snapshot`, `AccountStatus`, `Hello`, `Goodbye`, ...) or a note that the client is reconnecting (`Event::Reconnecting { attempt, delay, reason, error }`). `Message` and every enum in it are `#[non_exhaustive]`: keep a `_` arm. A message type this version does not know, or cannot read, is `Message::Unrecognized(json)` with the JSON as it came, so a new server message never stops a stream, and an unknown enum value is `Unrecognized(raw)`. A frame that repeats a JSON key of a type it reads (two `symbol` in one quote) is unreadable too, because which value is meant is not for the SDK to guess: it is `Unrecognized`, with the last value of the repeated key. The ticket goes in the `Authorization` header with the subprotocol `traderspost.v1`.

### Subscriptions

A subscription names what to watch:

- `quotes` take `symbols`, and optionally `min_interval_ms`: at most one quote of a symbol in that many milliseconds (the latest one).
- `orders` and `positions` take the `accounts` to follow, and can be narrowed by asset class and, for orders, by event.
- `accounts` is `"all"` (the default, accounts added later included) or a list of connection account ids.
- `sources` are TradersPost's own market data feeds (`massive`, `traderspost`: the `hello` lists them) for `quotes`. They are not accounts,
  they need no account at all, and naming only `sources` leaves `accounts` out.

Every subscription is sent again after each reconnect, so you subscribe once. A subscription over the limits of your plan is refused.

The gateway limits how fast commands may arrive, so the SDK paces what it sends: more than 15 subscriptions take a moment to start (100
take about 11 seconds), and so they do again after a reconnect. Those already accepted deliver meanwhile.

`Subscription::quotes(["AAPL"]).min_interval_ms(250).sources([..])` and `Subscription::orders_and_positions()` build one. Add and drop subscriptions of a running stream with `stream.control()` (`subscribe`, `unsubscribe`, `modify_symbols`, `resync`, `set_visible`); the control can be cloned and sent to other tasks.

### TradersPost Paper accounts

A TradersPost Paper account is an account like any other, and it **streams quotes only**: its `channels` are `["quotes"]`, there is no
orders or positions stream for it, and naming it for them is refused by the gateway with `insufficient_scope`. A token whose only streamable
account is a Paper account (with `stream:market`) therefore gets a **market-only session**: the market endpoint, no trading endpoint. Its
quotes arrive tagged with the Paper account's id, for `accounts` `"all"` or for its id. `sources` stay available to name TradersPost's own
feeds. For orders and positions, stream a broker account that carries them (a broker's own paper account works), or poll the REST API
for the Paper account.

A subscription to orders or positions on a session with no trading endpoint (the token lacks `stream:trading`, or none of its accounts
carries orders and positions) is never retried: the stream ends at once, without connecting, with an error that says the session has no
trading endpoint. A token with only `stream:trading` and no account that streams orders or positions has no session at all: the API
answers `422` `no_streamable_accounts`.

The same quotes subscription works on a market-only session, and each quote is tagged with the Paper account's id (`quote.source.connection_account_id`). Take TradersPost's own market data feeds by name with `sources` (the ids are in `hello.sources`: `massive`, `traderspost`); naming only sources leaves `accounts` out of the subscribe:

```rust
use traderspost::streaming::{Endpoint, Subscription};

let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"]).sources(["massive"])).connect()?;
```

`client.stream(Endpoint::Trading)` ends with `StreamError::Session` wrapping `Error::Config` ("the session has no trading endpoint") when the token has no trading stream endpoint; the `422 no_streamable_accounts` of a token with only `stream:trading` comes as `StreamError::Session` too, and `Error::code()` of its error is `no_streamable_accounts`.

### Staying connected

You read messages; the stream does the rest, for each socket on its own:

- **A new session for every connection**, because a ticket works once. It connects with the subprotocol `traderspost.v1` and the ticket,
  waits for `hello`, and subscribes. Each socket asks for its own session; a reconnect always opens a session of its own.
- **It notices a dead connection**: a `ping` every 20 seconds, and 60 seconds with nothing received end the socket and reconnect.
- **It renews the session** (about 15 minutes long) with `reauthorize` three minutes before it ends, using a new session's ticket, without
  dropping the socket. A renewal that fails is not asked again at once: the socket ends with its session and the reconnect opens the next.
- **It reconnects with a back-off**: before attempt `n` it waits `min(30 s, 1 s * 2^n)` plus up to a second of jitter, and starts again
  from the first wait only after a connection stayed up for 30 seconds. It never waits less than one second, even after a clean
  close, a `goodbye` of 0 ms or a `Retry-After` of 0, so a server that closes at once cannot make a tight loop. `goodbye.reconnect_after_ms`
  (with jitter) and the `Retry-After` of a refused session or handshake (seconds or a date, honored in full up to an hour) can only make the
  wait longer. Closing the stream ends a wait at once.
- **It tells you what it does**: every SDK reports a reconnect in its own messages, so a stream that cannot connect is never silent.

Delivery is at most once and there is no replay. After every reconnect the trading stream begins with new **snapshots** of orders and
positions: replace what you hold with a snapshot, do not merge it (a large state arrives in chunks that share a `seq`). Quotes have no
snapshots: the next quote replaces the last. Each order and position event carries a `seq` that rises by one for each account and stream,
so a `seq` that skips means you missed something: ask for new snapshots.

`Event::Reconnecting { attempt, delay, reason, error }`: `error` is why the session could not be opened, when that is what failed (a failing token provider's own error is its `source`), and `attempt` counts from 1 since the last connection that stayed up, so attempt 1 is the first reconnect. Add `stream.control().resync(..)` to ask for new snapshots after a gap in `seq`. A reconnect is one session request (a 429 or 503 waits its `Retry-After` first). A session renewal that fails is reported as `Event::RenewalFailed { reason }` and not asked again, unless it was your token provider that failed (that is asked again after the back-off): the socket ends with its session and the reconnect opens the next.

### Close codes and refusals

| Close | Means | The stream |
|---|---|---|
| `4403` | access removed (a revoked token, a lost scope) | stops with an error, no retry |
| `4400` | protocol error | stops with an error, no retry |
| `4410` | idle: nothing subscribed, or no ping answered | reconnects while you have a subscription there; otherwise ends that endpoint (a new subscribe opens it again, unless it was the last one and the stream has ended) |
| `4409` | a newer connection of yours replaced this one | stops with an error (both endpoints, when one stream carries both), unless you ask to reconnect: two programs that share a token would otherwise replace each other for ever |
| any other (`1006`, `4401`, `4408`, `4429`, `4500`, `4503`, `4509`...) | the connection ended | reconnects with the back-off, new session |

A session the API refuses with any 4xx but 408 and 429 (a revoked token, a missing scope, streaming not enabled, no streamable account),
and a WebSocket handshake refused with such a 4xx, end the stream with that error: asking again gets the same answer. A 429, a 5xx, a
refused connection and a lost one are waited out and tried again. The one exception is a handshake refused with `401` (an expired or used
ticket): it gets one more try with a fresh session, a second `401` in a row ends the stream, and a connection that reached `hello` gives the
retry back.

A subscription the server refuses (an `error` in answer to a subscribe) ends the stream with that error when it leaves nothing to watch: no
accepted and no pending subscription. While another subscription is live, the refusal arrives as a message and the stream goes on. Either way the
error says which subscription was refused.

The stream ends with the reason as its last item: `StreamError::AccessRemoved` (`4403`), `Protocol` (`4400`), `Idle` (`4410` with nothing subscribed; with a subscription the stream reconnects instead), and `Session` or `Handshake` for a refusal asking again cannot fix (a client error other than 408 and 429, 425 too for a session: a revoked token, a missing scope, no streamable account). `StreamError::Replaced` (`4409`) is not reconnected unless you set `reconnect_on_replaced(true)`. `StreamError::SubscriptionRefused { id, code, message }` ends it when the gateway refuses a subscribe and no other subscription is accepted or waiting; while another one is, the refusal is only a `Message::Error`. Once the stream has ended, `subscribe` answers `StreamError::Closed`: build a new one.

After `access.changed` takes an account away, the stream goes on with the accounts that are left, and after a reconnect it asks only for those. An account that comes back must be subscribed again.

### Slow readers

Quotes are conflated by design: you get the latest quote of a symbol, not every tick (ticks of one symbol within about 16 ms arrive as the
latest, and `min_interval_ms` paces them further). Between the socket and your code there is a bounded queue of 256 messages.
Orders, positions and snapshots are never dropped silently. A reader that stays far behind is handled by the server, which sends only the latest quote
of each symbol and, at a backlog of about 2 MiB, closes the socket with `4509`; the stream reconnects and the snapshots bring you up to date.

Events wait in a queue of 256 (`queue_capacity(..)`). When it is full the client stops reading the socket until you read: nothing is dropped.

### Closing

Close the stream when you are done: it closes the sockets, ends every wait and releases its tasks or threads. Closing it twice
is safe. The SDK never writes a ticket or a token to an error message, a message or a log.

`stream.close().await` stops the stream and waits for the socket to close; it can be called twice, and dropping the stream does the same without waiting. Neither leaves a task or a socket behind.

### Another gateway and your own connector

`gateway_url(..)` makes the streams connect to a relay or a local gateway instead of the address the session gives (its path, if it has one, is the prefix of the stream path: `https://proxy.example/tp` reaches `wss://proxy.example/tp/stream/market`); see [Trusting a private certificate authority](#trusting-a-private-certificate-authority) for its certificate. For anything else (a pinned certificate, a proxy, a transport that is not a WebSocket), implement `Connector` (which opens a `Socket`) and give it to `connector(..)`; `session_source(..)` takes a `SessionSource` that answers the tickets from somewhere else than the API. The traits use the `async-trait` macro so that a stream can hold them as trait objects. The crate re-exports the macro, so you need no dependency of your own on it:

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
| `reason` | Why it was sent: `subscribe`, `client_requested` after a `resync`, ... (`SnapshotReason`). |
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

## Testing your code

Code that uses the SDK is tested without a network, at one of two levels:

- **Put a double in place of the client**, or of the one group of calls your code uses, and the test decides what each call answers.
- **Keep the real client and replace its transport**: `base_url` points the client at a stub server you run in the test. The SDK's own code (decoding, errors, `retryable`, `outcome_unknown`) then
  runs against the answers you script, and nothing leaves the process.

Whichever you use, a good test double never reaches the network (a test needs no real token: any non-empty string builds a client); answers the
calls the test scripted and fails on any other, so a test never reaches the network by accident; and can answer a call with a failure built the way the
SDK builds one (a status, a code, `retry after`, the `retryable` and `outcome_unknown` advice), so the code that handles a failure is tested too. The SDK never retries, so a scripted failure is one call: a test of your own retry counts the calls itself.

Keep what your application needs in a trait of your own, and give it a fake in tests (`+ Send` on the future lets `tokio::spawn` use it):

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

To test code that reads a stream there is a fake gateway: see "Testing a stream" under Streaming.

To test against the real API, use a TradersPost Paper account and a token made with the **Paper trading** preset.

## Safe trading

- **Preview a write before you send it.** An operation that can be previewed has a `preview` twin that changes nothing and answers
  what the write would do (`preview_create` next to `create`); see [Dry runs](#dry-runs).
- **Send your own idempotency key on every order you may repeat.** Every write carries an `Idempotency-Key`: a random one the client
  makes, or yours (`.idempotency_key("signal-4711")` on the request builder). The same key and the same request answer the first result and place nothing
  twice (the API keeps a key for 24 hours), so a program that restarts after an unknown outcome repeats the order with the key it
  used. A new call with a new key is a new order.
- **Decimal amounts (quantities, prices) are strings**, so nothing is rounded on the way; see [Decimals](#decimals).
- **Errors are `application/problem+json`** (RFC 9457) with a stable `code` (the `code` of `ApiError`): switch on it, never on
  the message.
- **Do not log webhook URLs or stream tickets.** The object you ask for holds the real value, and what your program logs is up to
  it. Anyone with a webhook URL can send signals to the strategy.
- **The SDK never retries a call.** It sends each call once; the `retryable` and `outcome_unknown` flags of an error are advice for you to act
  on, spelled as the language does (see [Retries and idempotency](#retries-and-idempotency)).

## Versioning

The SDK follows [semantic versioning](https://semver.org): a patch release never changes the API. While it is in preview (`0.x`) a
minor version may change the API, so pin the minor version you use; every release is listed in the releases of the repository.

The API it talks to is versioned in the path (`/v1`), and a new version of this SDK never changes what `/v1` does. `/v1` changes only
in ways that keep working code working: a new member in an answer and a new value of an enumeration are not breaking changes, so the SDK
reads them instead of failing.

An enum answers `Unrecognized(raw)` for a value this version does not know, and sends the raw value back as it is. The error enums are `#[non_exhaustive]`: keep a wildcard arm.

The version is in the User-Agent (`traderspost-rust/<version>`) and is the `version` of the crate.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
