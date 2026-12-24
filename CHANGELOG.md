# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-24 (API description 0cbb87a8ad0e)

**Breaking changes**

- A base URL with credentials, a query or a fragment is refused: The client, and the OAuth helpers for a query or a fragment, raise a configuration error instead of using such an address. Use an `http` or `https` address with a host; the token is the only credential sent.
- A 409 with no readable code leaves a write of unknown outcome: Such an answer may mean that the first call with this key is still running or was applied. Read the state, or repeat the call with the same idempotency key, never a new one.
- An empty list in a stream subscription is no longer read as all: An empty list of sources, asset classes or events was left out, which the server reads as every one (PHP: sources only). It is now sent for the server to refuse, or refused at once in Java: leave the list out (`nil`, `None`) to mean all.
- A per-call header the SDK owns, such as Host, is refused: Naming `Host` in the headers of a call (in Go, `X-Idempotency-Key` in `WithHeaders`) raises the invalid-argument error and sends nothing. For an idempotency key use the SDK's own option.
- A write the API calls unknown or kept is unknown on any status, 429 too: A write whose answer says `outcome_unknown: true` or carries `Idempotency-Key-Kept: true` is now of unknown outcome and not retryable on any status, a 429 included. Read the state, or repeat the call with the same idempotency key.
- The SDK no longer follows a redirect: An order, its idempotency key, the token and a stream ticket are never sent to another address: a 3xx is an error, on a REST call or a stream handshake. Turn redirects off in an HTTP client you pass yourself.
- A write your own HTTP client fails without an answer is of unknown outcome: Your HTTP client may have sent the request more than once, so the SDK no longer takes its error as proof that nothing was sent, and does not advise a retry. Read the state, or repeat the call with the same idempotency key, never a new one.
- A webhook rotation answered without the new URL raises secret_not_replayed: A repeated idempotency key leaves the new URL out of the answer, which could come back as a blank address or a decoding error. Read the URL with the get-webhook call and do not rotate again; in Swift, a `switch` over every `TradersPostError.Kind` needs `.secretNotReplayed`.
- Rust: Error::Decode carries the request id, headers and body: The variant has new fields `request_id`, `headers` and `body`, so a pattern that names its fields needs `..`. `request_id()`, `headers()` and `body()` answer for it too.
- Rust: a default model no longer picks a side or an action: An enum left to `..Default::default()` is now `Unrecognized("")`, which the API refuses, not the first value. Set every side and action you mean.
- A token or header outside printable ASCII is refused before anything is sent: A token or user agent suffix with such a character is refused when the client is built, and an idempotency key or per-call header when the call is made, so a header is never dropped or cut and no error quotes the token.

**Fixed**

- A stream account id in upper case is accepted: The server compares ids exactly and answered `not_found`. The SDK now sends them in lower case.
- A stream waits as long as the server asks before it reconnects: The back-off no longer restarts at once when a server accepts and drops connections, and a `Retry-After` on a refused handshake or a short `goodbye` wait no longer shortens it.
- A connection that never opens is not an unknown outcome: A write that timed out before its connection was open is reported as not sent, with the client the SDK builds. In Swift this is so on Apple platforms only.
- Declared dependency minimums are ones the SDK works with: Ruby needs `logger` 1.4.1 or later, Swift needs `swift-nio-ssl` 2.26.0 or later, and Rust raises several crate minimums in `Cargo.toml`.
- An id that is empty, "." or ".." is refused before anything is sent: Such an id would have made the call reach another route. The call now raises the invalid-argument error and sends nothing.
- An empty symbols or asset classes filter is refused before it is sent: It raises the invalid-argument error instead of being answered with a 422. Leave the filter out to mean all.
- Errors no longer carry an answer that holds a secret: An error about a success answer with a webhook URL, stream tickets or OAuth tokens has no body, and no message quotes the text of a successful answer. A refused gateway, proxy or redirect address is not repeated where it may hold a password.
- An idle close reconnects while something is subscribed: A stream closed with 4410 ended even though it still had a subscription, so its updates stopped. It now reconnects, and ends only when nothing is subscribed.
- A write is called not sent only when that is certain: Where the HTTP library cannot show that the request never left, for example when a reused connection dies and the second attempt cannot connect, the outcome is now unknown and the write is not advised as retryable. This covers Swift on Linux, where a write with no answer is always unknown.
- A private CA file is read in full, or refused: Rust streams trust every certificate of the file, not only the first, and C# trusts a server that sends intermediate certificates. PHP refuses a `caFile` that holds no certificate when the client is built.
- A quotes subscription without symbols is refused at once: The server refuses it, with or without `sources`. The SDK now says so when the subscription is made or added.
- A stream stops asking for an account whose access was removed: After `access.changed`, or a `hello` that no longer lists an account, the account is taken out of the subscriptions that are sent again. Subscribe it again if it comes back.
- Many subscriptions are no longer refused for arriving too fast: A stream sends 15 commands at once, then one every 125 ms, the pace the server accepts. A hundred subscriptions take about 11 seconds to start, and again after a reconnect.
- A stream survives a session answer or message it cannot read: A session call answered 408, cut off or unreadable is asked again or fails with the SDK's own error. A session answer, and in Ruby, TypeScript, C# and Java a message, over 1 MiB is no longer read into memory.
- A ping interval or silence limit of zero is refused: A zero or negative value could make a stream drop its connection over and over.
- A refused symbol change is not asked for again: A change of symbols the server refuses is undone, so a reconnect subscribes to the symbols that were in force before it.
- New tokens are kept when the connection breaks after the answer: A token answer that arrived whole is used, so a rotated refresh token is not lost and you do not have to sign in again.
- The call's timeout covers the token provider: A token provider that hangs no longer holds a call for ever: the call fails with a timeout and nothing is sent.
- An error answer that cannot be unpacked keeps its status: A compressed error body that cannot be unpacked no longer hides the status of the answer behind a connection or decoding failure. After a 5xx of that kind a write is of unknown outcome and not retryable, also with `Retry-After`.
- Printing a model no longer shows a webhook URL or a stream ticket: Debug and string output masks both. The properties, and in most languages their JSON, still hold the values, so do not log those.

### 2026-12-22 (API description 0cbb87a8ad0e)

**Breaking changes**

- A request can send null to clear a setting: Nullable request fields now tell left out from null. Java: a setter given null sends null (in orders it is still left out), and your own ObjectMapper needs JsonNullableModule. Rust: these fields are Option<Option<T>>, so Some(x) becomes Some(Some(x)) and Some(None) clears. Swift: they are NullEncodable; literals still work, pass .encodeValue(x) for a variable or enum case and .encodeNull to clear.
- Rust: a stream whose only subscription is refused ends with an error: When the gateway refuses a subscribe and no other subscription is accepted or waiting, the stream yields the error message and then ends with `StreamError::SubscriptionRefused`. Beside a live subscription the refusal stays a message.
- An unreadable answer to a write leaves its outcome unknown: Error::Decode has two new fields, outcome_unknown and idempotency_key, so a pattern that names its fields needs `..`. For a write, outcome_unknown() is true and idempotency_key() answers the key it was sent with.

**New**

- The OAuth helpers add a dependency for SHA-256: Rust adds the `sha2` and `getrandom` crates; Swift adds `swift-crypto` on Linux, Windows and Android (Apple platforms use CryptoKit). They make the PKCE code challenge and its random verifier.
- Sign in with OAuth: the helpers for every step: Every SDK now has the OAuth authorization code flow with PKCE that the API supports: build the authorization request, read the redirect (state and issuer checked), trade the code for tokens, renew them, read the server's settings and register an app. Public apps and apps with a secret both work, scopes are typed, a refusal is an `OAuthError` with its code, status and wait, and every address must be `https`. The helpers need no token or client, and the SDK does not store or renew tokens for you.
- Positions have a current price; option positions and orders name their contract: A position now has `current_price`, null when the broker gives none. An option position has `underlying_symbol`, `strike_price`, `option_type` and `expiration_date`, and an option order and its legs add `underlying_symbol` and `strike_price`. All are null for anything that is not an option, and streamed orders and positions carry them too.
- Rust: the OAuth helpers take a CA certificate: `OAuthConfig::ca_certificate_pem` and `ca_certificate_file` trust a private certificate authority, as the methods of the same name on the client builder do.
- Rust: a token provider for access tokens that change while the client lives: `ClientBuilder::token_provider` takes the place of `token`: the client asks your async function before every request and streaming session. A provider that fails sends nothing and fails the call with the new `Error::TokenProvider`. A stream that never connected ends with the error; a connected one asks again.

**Fixed**

- A 409 idempotency_in_progress on a write is an unknown outcome: That answer does not say whether the first call was applied, so the error now reports outcome unknown and carries the key. Do not place the order again under a new key: with Retry-After, wait and repeat with the same key, otherwise read the state first.
- The reconnect notice of a stream carries what failed: When a session or a connection cannot be opened, the reconnect notice now has the error itself, not only a sentence: a token provider's own error is reachable through it.
- A huge or negative Retry-After is read safely: A `Retry-After` is read as at most ten years, so a hostile number can no longer overflow a duration or fail the call, and a negative value is no advice at all. The error still carries the wait for you to read.
- Rust: printing a client builder no longer shows the token: `{:?}` of a `ClientBuilder` shows `[redacted]` in place of the token.
- Rust: printed enums honor width and alignment: `format!("{:8}", order.side)` pads the model enums, `Scope` and `SubscriptionId` like a string, so table columns line up without `to_string()`.
- Rust: a write the API calls unknown is an unknown outcome on any status: `outcome_unknown()` is true when the answer to a write says `outcome_unknown: true`, also on a 4xx such as 422 `order_modify_failed`. A preview (dry run) is never of unknown outcome.
- Symbols changed before the subscribe is answered are not lost: `modify_symbols` called before the gateway answered the subscribe was not sent until the next reconnect. It is now sent when the answer arrives.
- Rust: a token with a line break around it is trimmed: A token given to the builder, or read from `TRADERSPOST_TOKEN`, with a line break around it is now sent without it instead of failing every call. A redirect URI with a backslash is refused by `ClientMetadataDocument`, as in the other SDKs.
- A short streaming session is not renewed in a loop: A session that lasts about three minutes or less is now renewed at half the time it has left, and never sooner than ten seconds, instead of at once and again after every answer.
- A slow reader no longer makes a live stream reconnect: Time spent waiting for your code to take a message no longer counts towards the silence timeout, so a reader that is behind for more than a minute keeps its connection.
- A stream waits at most an hour because a server asked: A stream that is refused with a `Retry-After` waits the time the server asked for, but never more than one hour, so a wrong or hostile value cannot park the stream for years. The other SDKs already did this.
- The token provider examples never send a spent refresh token again: They forget the refresh token before they send it and keep the new tokens in memory before they store them, so a failed refresh or store never revokes the sign-in.

### 2026-12-21 (API description e01f41e68979)

**Breaking changes**

- The path of the gateway URL is the prefix of the stream path: `gateway_url(..)` may now carry a path, which becomes the prefix of the stream path as the path of `base_url(..)` is for REST: `https://proxy.example/tp` reaches `wss://proxy.example/tp/stream/market`. A trailing slash makes no difference. A gateway URL with a path used to be refused.
- A plain 500 on a write that is not an order no longer has an unknown outcome: `outcome_unknown` is now the same rule as in the other SDKs: a 500, or any 5xx other than 502, 503 and 504, on a write that is not an order or position write leaves it false, whatever the answer says. A bare 502, 503 or 504 and a timeout still set it, and any 5xx of an order or position write always does.
- An idempotency key on a read or a preview is refused: Naming an idempotency key in the options of a read or of a preview now fails the call with `Error::InvalidArgument` before anything is sent; it used to be ignored. A preview request has no `idempotency_key(..)` method and is sent without a key.
- A stream waits at least one second before every reconnect: The shortest wait before a reconnect is one second, not half a second, whatever the back-off setting, `Retry-After` or a `goodbye` of 0 ms say. A back-off set below a second is raised to one.
- A per-call User-Agent header is refused: Naming `User-Agent` in the headers of a call now fails with `Error::InvalidArgument` before anything is sent, like `Authorization`, `Content-Type`, `Accept` and `Idempotency-Key`. Add to the User-Agent of every request with `user_agent_suffix(..)` on the builder.

**New**

- Install the SDK from its package registry: The README and the documentation now install the SDK from its registry (`pip install traderspost`, `npm install @traderspost/sdk`, `composer require traderspost/sdk`, `gem install traderspost`, `cargo add traderspost`, a Maven dependency on `io.traderspost:traderspost-sdk`, `dotnet add package TradersPost`, and `go get` for Go), instead of from a checkout of the repository.
- Five runnable examples: The repository carries the same five examples as the other SDKs (quickstart, dry-run-order, another-environment, stream-orders, stream-quotes), compiled by CI, and the README shows them.

**Fixed**

- The description says a preview takes no Idempotency-Key: The description of the `dry_run` parameter and of the `Idempotency-Key` header now say that a preview changes nothing and reserves no key, so there is no key to send with it. The behaviour of the API and the SDK methods is unchanged.
- A failed session renewal is not asked again: When renewing the session of a stream fails, the Rust SDK no longer retries the renewal every few seconds: it reports `Event::RenewalFailed`, the socket ends with its session and the usual reconnect opens the next one, as in the other SDKs.
- A frame that repeats a JSON key is Unrecognized: A stream frame that repeats a JSON key of the type it reads is read as `Message::Unrecognized` with its JSON, instead of one of the repeated values being chosen. The README says so.
- The Rust SDK reads each stream frame once: A stream message is now read straight into its type instead of through a generic JSON value first, and a snapshot is no longer copied. Messages are read the same as before, including unknown types and fields.

### 2026-12-21 (API description 9b82f676c0e3)

**New**

- TradersPost Paper accounts stream quotes: A TradersPost Paper account now streams quotes like any other account: it is listed in the session's accounts with the quotes channel, and its quotes arrive tagged with its id. With the market scope a session opens even when no account carries orders or positions, with only the market endpoint. Orders and positions still need a broker account that streams.

**Fixed**

- A missing trading endpoint is explained: Asking for orders or positions when the session has no trading endpoint now says why: the token lacks the trading scope or no account carries orders and positions. It used to blame only the scope.
- The READMEs match the code: The README of each SDK is corrected where it described something the code no longer does: supported versions, error classes, streaming helpers and links to the documentation.

