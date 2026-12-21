# Changelog

What changed in this SDK, newest first.

## Unreleased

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

