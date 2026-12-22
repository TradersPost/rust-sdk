//! What the client adds to every request, as a `reqwest-middleware` layer: the `Idempotency-Key` of a write, the timeout, and the
//! problem an error answer is. It never sends a request twice: a failure is the caller's to handle, and [`retryable`] is only a hint.

use reqwest::header::{HeaderName, HeaderValue};
use reqwest::{Method, Request, Response as HttpResponse};
use reqwest_middleware::{Middleware, Next};

use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;

use reqwest::header::HeaderMap;

use crate::apis;
use crate::error::ApiError;
use crate::options::{CallOptions, Prepared, ResponseInfo};
use crate::response::Response;
use crate::Error;

const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");

tokio::task_local! {
    /// The last successful answer of the call being made on this task: the generated functions answer the data only, so the status,
    /// the headers are kept here by the middleware for `send_with_meta()`.
    static CAPTURE: RefCell<Option<Captured>>;
}

struct Captured {
    status: u16,
    headers: HeaderMap,
    /// The `Idempotency-Key` of a write that changes something.
    key: Option<String>,
}

/// Runs a generated function and answers its result, with the answer it got.
async fn capture<F: Future>(call: F) -> (F::Output, Option<Captured>) {
    CAPTURE
        .scope(RefCell::new(None), async {
            let output = call.await;
            let captured = CAPTURE.with(|slot| slot.borrow_mut().take());

            (output, captured)
        })
        .await
}

tokio::task_local! {
    /// The options of the call being made on this task, checked once and read by the middleware; none when the call sets none.
    static OPTIONS: Option<Arc<Prepared>>;
}

/// A call of a generated function: its data and the metadata of the answer, or the one error.
#[allow(dead_code)]
pub(crate) async fn call<T, E>(generated: impl Future<Output = Result<T, apis::Error<E>>>) -> Result<Response<T>, Error> {
    call_with(generated, &CallOptions::default()).await
}

/// Like [`call`], with the options of the call: its deadline, its headers, its key and its callback.
pub(crate) async fn call_with<T, E>(generated: impl Future<Output = Result<T, apis::Error<E>>>, options: &CallOptions) -> Result<Response<T>, Error> {
    let prepared = options.prepare()?.map(Arc::new);
    let (outcome, captured) = OPTIONS.scope(prepared, capture(generated)).await;
    let data = match outcome {
        Ok(data) => data,
        Err(error) => {
            let error = Error::from(error);

            return Err(match captured.and_then(|captured| captured.key) {
                Some(key) => error.of_write(key),
                None => error,
            });
        }
    };
    let (status, headers, key) = captured.map_or((200, HeaderMap::new(), None), |captured| (captured.status, captured.headers, captured.key));
    let mut response = Response::new(data, status, headers);
    response.key = key;

    Ok(response)
}

#[derive(Debug)]
pub(crate) struct Transport {
    pub(crate) timeout: Option<std::time::Duration>,
    /// What gives the token of each request, in place of a fixed one.
    pub(crate) token_provider: Option<crate::builder::TokenProvider>,
}

/// What a call does, which decides what is safe to repeat.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CallKind {
    /// A `GET` or `HEAD`.
    Read,
    /// A `POST`, `PUT`, `PATCH` or `DELETE`.
    Write,
    /// Placing, modifying or cancelling an order, closing positions: the calls that move money at the broker.
    Order,
}

impl CallKind {
    fn of(method: &Method, path: &str) -> CallKind {
        if is_order(method, path) {
            CallKind::Order
        } else if is_write(method) {
            CallKind::Write
        } else {
            CallKind::Read
        }
    }
}

/// How a call failed.
pub(crate) enum Failure<'a> {
    /// The API answered with an error.
    Answer(&'a ApiError),
    /// No answer: `before_sending` is true when the request cannot have reached the server (the connection failed), and `network`
    /// is false for an error that is not about the network (a request that cannot be built).
    NoAnswer { before_sending: bool, network: bool },
}

/// What the SDK tells the caller about a failed call. Both are advice: the SDK itself never repeats a call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Advice {
    /// Repeating the same call (with the same idempotency key for a write) cannot do harm.
    pub(crate) retryable: bool,
    /// The call is a write that may have been applied, and the SDK has no definitive answer: read the state, or repeat it with the
    /// same idempotency key, never with a new one. Never true together with `retryable`.
    pub(crate) outcome_unknown: bool,
}

/// The one place that computes `retryable` and `outcome_unknown`.
///
/// `retryable`, a read: after a 429, 502, 503 or 504, or when there was no answer. A write: only after a 429, after a 503 that
/// carries `Retry-After` and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`, and after a connection that failed
/// before the request was sent. An order or a position close: only after a 429 or a failure before sending, never after a 503.
///
/// `outcome_unknown`, a write only (for an order or position write, any 5xx and a 408 always): a timeout, a reset or a stalled body after the request was sent, a 408, a bare 502, 503 or 504
/// (a 503 without `Retry-After`, or one the API says `outcome_unknown` or `Idempotency-Key-Kept: true`). A plain 500, or any other 5xx, of a write that is not an order
/// or a position write is not: nothing says it may have been applied. A write whose answer says `outcome_unknown: true` is unknown on any status.
/// So is a write answered 409 `idempotency_in_progress`: it does not say whether the first call was applied.
/// Never for a read, never for another 4xx, never for a failure before the request was sent.
pub(crate) fn advise(kind: CallKind, failure: Failure<'_>) -> Advice {
    let write = kind != CallKind::Read;

    match failure {
        Failure::NoAnswer { before_sending, network } => Advice {
            retryable: before_sending || (kind == CallKind::Read && network),
            outcome_unknown: write && network && !before_sending,
        },
        Failure::Answer(error) => {
            let declared = error.declared_outcome_unknown;
            let retryable = !declared
                && match (kind, error.status) {
                    (_, 429) => true,
                    (CallKind::Read, 502..=504) => true,
                    (CallKind::Write, 503) => error.retry_after.is_some() && !error.idempotency_key_kept,
                    _ => false,
                };
            let unknown = write
                && match error.status {
                    408 => true,
                    // An order or position write: the server cannot tell whether it reached the broker, whatever else the answer says.
                    500..=599 if kind == CallKind::Order => true,
                    502 | 504 => true,
                    503 => error.retry_after.is_none() || declared || error.idempotency_key_kept,
                    // Any other status of a write that is not at a broker: the API answered, and the status alone does not say that it
                    // may have been applied.
                    _ => false,
                };
            // What the body says is unknown is unknown, on any status. A key in progress or kept (409) does not say whether the first call was applied.
            let in_progress = error.status == 409 && error.code == "idempotency_in_progress";
            let unknown = unknown || (write && (error.says_outcome_unknown || in_progress));

            Advice { retryable, outcome_unknown: unknown && !retryable }
        }
    }
}

impl Transport {
    /// A request that got no answer, as the one error.
    fn failed(kind: CallKind, key: Option<&str>, error: reqwest::Error) -> reqwest_middleware::Error {
        let network = !(error.is_builder() || error.is_redirect());
        let mut advice = advise(kind, Failure::NoAnswer { before_sending: error.is_connect(), network });
        // Only a write that changes something has a key: a preview (a dry run) is never of unknown outcome.
        advice.outcome_unknown &= key.is_some();

        reqwest_middleware::Error::middleware(Error::from_transport(error, advice, key.map(str::to_owned)))
    }

    /// Tells the callback of the call, if it set one, about the final answer.
    fn notify(options: Option<&Prepared>, response: &HttpResponse) {
        let Some(options) = options.filter(|options| options.wants_response()) else {
            return;
        };
        let headers = response.headers().clone();
        let request_id = headers.get("x-request-id").and_then(|value| value.to_str().ok()).map(str::to_owned);

        options.notify(&ResponseInfo { status: response.status().as_u16(), headers, request_id });
    }

    /// A successful answer: its body is read here, inside the timeout and with the call's context, so a stalled body is the same
    /// timeout error as a missing answer. It is kept for the call that made the request when it asked for that, and handed on
    /// as it is.
    async fn keep(kind: CallKind, key: Option<&str>, mut response: HttpResponse) -> reqwest_middleware::Result<HttpResponse> {
        let status = response.status();
        let version = response.version();
        let headers = std::mem::take(response.headers_mut());
        let body = response.bytes().await.map_err(|error| Self::failed(kind, key, error))?;
        let mut rebuilt = http::Response::new(body);
        *rebuilt.status_mut() = status;
        *rebuilt.version_mut() = version;
        let _ = CAPTURE.try_with(|slot| *slot.borrow_mut() = Some(Captured { status: status.as_u16(), headers: headers.clone(), key: key.map(str::to_owned) }));
        *rebuilt.headers_mut() = headers;

        Ok(HttpResponse::from(rebuilt))
    }
}

/// Placing, modifying or cancelling one order or all of them, and closing one position or all of them: the calls that move money at the broker.
fn is_order(method: &Method, path: &str) -> bool {
    // How many segments follow the first one that is `name`, counted without collecting them.
    let after = |name: &str| {
        let mut segments = path.trim_end_matches('/').split('/');

        segments.position(|segment| segment == name).map(|_| segments.count())
    };

    match *method {
        Method::POST => after("orders") == Some(0),
        Method::PATCH => after("orders") == Some(1),
        Method::DELETE => matches!(after("positions"), Some(0 | 1)) || matches!(after("orders"), Some(0 | 1)),
        _ => false,
    }
}

/// Whether the request is a dry run: the generated functions send it as the query `dry_run=true`.
fn is_dry_run(url: &url::Url) -> bool {
    url.query().is_some_and(|query| query.split('&').any(|pair| pair == "dry_run=true"))
}

fn is_write(method: &Method) -> bool {
    matches!(*method, Method::POST | Method::PUT | Method::PATCH | Method::DELETE)
}

#[async_trait::async_trait]
impl Middleware for Transport {
    async fn handle(&self, mut request: Request, extensions: &mut http::Extensions, next: Next<'_>) -> reqwest_middleware::Result<HttpResponse> {
        // A write carries an `Idempotency-Key`: the caller's, or a new one. The error of a failed call tells which was sent, so the
        // caller can repeat the call with the same key.
        let options = OPTIONS.try_with(Clone::clone).unwrap_or_default();
        let options = options.as_deref();
        let mut key = None;

        if let Some(options) = options {
            for (name, value) in &options.headers {
                request.headers_mut().append(name.clone(), value.clone());
            }
        }

        // Only a write that changes something has an `Idempotency-Key`: a read and a dry run (`dry_run=true`) change nothing.
        let changes = is_write(request.method()) && !is_dry_run(request.url());

        if !changes {
            if options.is_some_and(|options| options.key.is_some()) {
                let what = if is_write(request.method()) { "a preview (a dry run)" } else { "a read" };

                return Err(reqwest_middleware::Error::middleware(Error::InvalidArgument(format!("{what} takes no idempotency key: only a write that changes something has one"))));
            }
        } else {
            if !request.headers().contains_key(&IDEMPOTENCY_KEY) {
                let key = options.and_then(|options| options.key.clone()).unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                let value = HeaderValue::from_str(&key).map_err(|_| reqwest_middleware::Error::middleware(Error::InvalidArgument("the idempotency key is not a valid header value".to_owned())))?;
                request.headers_mut().insert(IDEMPOTENCY_KEY, value);
            }

            key = request.headers().get(&IDEMPOTENCY_KEY).and_then(|value| value.to_str().ok()).map(str::to_owned);
        }

        if request.timeout().is_none() {
            *request.timeout_mut() = options.and_then(|options| options.timeout).or(self.timeout);
        }

        let kind = CallKind::of(request.method(), request.url().path());
        let key = key.as_deref();

        // Asked last, so that a call the client refuses asks for no token. A provider that fails sends nothing.
        if let Some(provider) = &self.token_provider {
            let authorization = provider.authorization().await.map_err(reqwest_middleware::Error::middleware)?;
            request.headers_mut().insert(reqwest::header::AUTHORIZATION, authorization);
        }

        // One attempt, whatever the outcome: this layer never sends a request again.
        match next.run(request, extensions).await {
            Ok(response) if response.status().is_success() => {
                Self::notify(options, &response);

                Self::keep(kind, key, response).await
            }
            Ok(mut response) => {
                Self::notify(options, &response);

                let status = response.status().as_u16();
                let headers = std::mem::take(response.headers_mut());
                let body = response.bytes().await.map_err(|error| Self::failed(kind, key, error))?;
                let mut error = ApiError::from_parts(status, headers, &body);
                error.idempotency_key = key.map(str::to_owned);
                let advice = advise(kind, Failure::Answer(&error));
                error.retryable = advice.retryable;
                error.outcome_unknown = advice.outcome_unknown && key.is_some();

                Err(reqwest_middleware::Error::middleware(Error::Api(Box::new(error))))
            }
            Err(reqwest_middleware::Error::Reqwest(error)) => Err(Self::failed(kind, key, error)),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(status: u16, headers: &[(&str, &str)], body: &str) -> ApiError {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            map.insert(HeaderName::from_bytes(name.as_bytes()).unwrap(), HeaderValue::from_str(value).unwrap());
        }

        ApiError::from_parts(status, map, body.as_bytes())
    }

    /// A server that answers one request with a 200 whose body is `body`.
    fn serves(body: &'static str) -> String {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut connection, _) = listener.accept().unwrap();
            let _ = connection.read(&mut [0; 8192]).unwrap();
            write!(connection, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        });

        url
    }

    #[tokio::test]
    async fn a_success_of_a_write_that_cannot_be_read_is_an_unknown_outcome_with_its_key() {
        for body in ["<html>Sign in</html>", r#"{"dry_run":"#] {
            let client = crate::Client::builder().token("t").base_url(serves(body)).build().unwrap();
            let error = client.strategies().enable("strat-1").idempotency_key("k-1").send().await.unwrap_err();

            assert!(matches!(error, Error::Decode { .. }), "{error:?}");
            assert!(error.outcome_unknown() && !error.retryable(), "{body}: {error:?}");
            assert_eq!(error.idempotency_key(), Some("k-1"), "{body}");

            let client = crate::Client::builder().token("t").base_url(serves(body)).build().unwrap();
            let read = client.account().get().await.unwrap_err();
            assert!(!read.outcome_unknown() && read.idempotency_key().is_none(), "{body}: {read:?}");
        }
    }

    #[tokio::test]
    async fn a_write_answered_as_a_dry_run_is_an_unknown_outcome_with_its_key() {
        let client = crate::Client::builder().token("t").base_url(serves(r#"{"dry_run":true,"result":null,"preview":{"would_change":[],"unchanged":[],"not_found":[]}}"#)).build().unwrap();
        let error = client.strategies().enable("strat-1").idempotency_key("k-1").send().await.unwrap_err();

        assert!(matches!(error, Error::Decode { .. }), "{error:?}");
        assert!(error.outcome_unknown() && !error.retryable(), "{error:?}");
        assert_eq!(error.idempotency_key(), Some("k-1"));
    }

    #[test]
    fn the_hint_follows_the_matrix_of_what_is_safe_to_repeat() {
        let retry_after = [("retry-after", "1")];
        let kept = [("retry-after", "1"), ("idempotency-key-kept", "true")];
        let advice = |kind, status, headers: &[(&str, &str)], body: &str| advise(kind, Failure::Answer(&answer(status, headers, body))).retryable;

        for kind in [CallKind::Read, CallKind::Write, CallKind::Order] {
            assert!(advice(kind, 429, &[], "{}"), "{kind:?} 429");
            assert!(!advice(kind, 404, &[], "{}"), "{kind:?} 404");
            assert!(!advice(kind, 422, &[], "{}"), "{kind:?} 422");
            assert!(!advice(kind, 500, &[], "{}"), "{kind:?} 500");
            assert!(!advice(kind, 503, &retry_after, r#"{"outcome_unknown":true}"#), "{kind:?} outcome_unknown");
        }

        for status in [502, 503, 504] {
            assert!(advice(CallKind::Read, status, &[], "{}"), "read {status}");
            assert!(!advice(CallKind::Write, status, &[], "{}"), "write {status}");
            assert!(!advice(CallKind::Order, status, &retry_after, "{}"), "order {status}");
        }

        assert!(advice(CallKind::Write, 503, &retry_after, "{}"));
        assert!(!advice(CallKind::Write, 503, &kept, "{}"));
        assert!(!advice(CallKind::Read, 503, &kept, "{}"), "a kept key on a 5xx means the outcome is unknown");
    }

    #[test]
    fn the_hint_after_no_answer() {
        let failure = |before_sending, network| Failure::NoAnswer { before_sending, network };

        for kind in [CallKind::Read, CallKind::Write, CallKind::Order] {
            assert!(advise(kind, failure(true, true)).retryable, "{kind:?} failed before sending");
        }

        assert!(advise(CallKind::Read, failure(false, true)).retryable, "a read with no answer");
        assert!(!advise(CallKind::Write, failure(false, true)).retryable, "a write with no answer");
        assert!(!advise(CallKind::Order, failure(false, true)).retryable, "an order with no answer");
        assert!(!advise(CallKind::Read, failure(false, false)).retryable, "not a network error");
    }

    #[test]
    fn orders_and_position_closes_are_told_from_other_writes() {
        let kind = |method: &Method, path: &str| CallKind::of(method, path);

        assert_eq!(kind(&Method::POST, "/v1/connection-accounts/a/orders"), CallKind::Order);
        assert_eq!(kind(&Method::PATCH, "/v1/connection-accounts/a/orders/1"), CallKind::Order);
        assert_eq!(kind(&Method::DELETE, "/v1/connection-accounts/a/orders/1"), CallKind::Order, "cancel");
        assert_eq!(kind(&Method::DELETE, "/v1/connection-accounts/a/orders"), CallKind::Order, "cancel all");
        assert_eq!(kind(&Method::DELETE, "/v1/connection-accounts/a/positions"), CallKind::Order);
        assert_eq!(kind(&Method::DELETE, "/v1/connection-accounts/a/positions/AAPL"), CallKind::Order);
        assert_eq!(kind(&Method::DELETE, "/v1/connection-accounts/a/orders/1/legs"), CallKind::Write);
        assert_eq!(kind(&Method::POST, "/v1/strategies/s/enable"), CallKind::Write);
        assert_eq!(kind(&Method::GET, "/v1/connection-accounts/a/orders"), CallKind::Read);
    }

    #[test]
    fn outcome_unknown_is_for_a_write_that_may_have_been_applied_and_never_with_retryable() {
        let retry_after = [("retry-after", "1")];
        let kept = [("retry-after", "1"), ("idempotency-key-kept", "true")];
        let advice = |kind, status, headers: &[(&str, &str)], body: &str| advise(kind, Failure::Answer(&answer(status, headers, body)));

        for kind in [CallKind::Write, CallKind::Order] {
            for status in [408, 502, 504] {
                assert!(advice(kind, status, &[], "{}").outcome_unknown, "{kind:?} {status}");
            }

            assert!(advice(kind, 503, &[], "{}").outcome_unknown, "a bare 503");
            assert!(advice(kind, 503, &kept, "{}").outcome_unknown, "a 503 that kept the key");
            assert!(advice(kind, 503, &retry_after, r#"{"outcome_unknown":true}"#).outcome_unknown, "a declared one");
            for headers in [&[][..], &kept[..]] {
                for body in ["{}", r#"{"outcome_unknown":true}"#] {
                    let unknown = kind == CallKind::Order || body != "{}";
                    assert_eq!(advice(kind, 500, headers, body).outcome_unknown, unknown, "a 500 is unknown for an order, or when it says so: {headers:?} {body}");
                    assert_eq!(advice(kind, 501, headers, body).outcome_unknown, unknown, "a 501: {headers:?} {body}");
                }
            }

            for status in [400, 401, 402, 403, 404, 409, 422, 429] {
                assert!(!advice(kind, status, &[], "{}").outcome_unknown, "{kind:?} {status}: no 4xx but 408 by itself");
                assert!(advice(kind, status, &[], r#"{"outcome_unknown":true}"#).outcome_unknown, "{kind:?} {status}: the server says so");
            }
        }

        assert!(!advice(CallKind::Write, 503, &retry_after, "{}").outcome_unknown, "a 503 with Retry-After is a refusal that did nothing");
        assert!(!advice(CallKind::Write, 500, &[], "{}").outcome_unknown, "a plain 500 of another write says nothing");

        // An order or position write: any 5xx and a 408 are unknown and never retryable, whatever Retry-After and the body say.
        for status in [408, 500, 501, 502, 503, 504, 599] {
            for headers in [&[][..], &retry_after[..], &kept[..]] {
                for body in ["{}", r#"{"outcome_unknown":false}"#] {
                    let advice = advice(CallKind::Order, status, headers, body);
                    assert!(advice.outcome_unknown && !advice.retryable, "order {status} {headers:?} {body}");
                }
            }
        }

        assert!(advice(CallKind::Order, 429, &retry_after, "{}").retryable && !advice(CallKind::Order, 429, &retry_after, "{}").outcome_unknown, "429 is never unknown");

        for status in [408, 429, 500, 502, 503, 504] {
            assert!(!advice(CallKind::Read, status, &[], "{}").outcome_unknown, "a read after {status}");
        }

        for kind in [CallKind::Read, CallKind::Write, CallKind::Order] {
            for status in [200, 400, 404, 408, 409, 422, 429, 500, 502, 503, 504] {
                for headers in [&[][..], &retry_after[..], &kept[..]] {
                    let advice = advice(kind, status, headers, "{}");
                    assert!(!(advice.retryable && advice.outcome_unknown), "{kind:?} {status} {headers:?}");
                }
            }
        }
    }

    #[test]
    fn outcome_unknown_after_no_answer_is_for_a_write_whose_request_was_sent() {
        let none = |kind, before_sending, network| advise(kind, Failure::NoAnswer { before_sending, network });

        assert!(none(CallKind::Write, false, true).outcome_unknown, "a timeout or a reset");
        assert!(none(CallKind::Order, false, true).outcome_unknown);
        assert!(!none(CallKind::Write, true, true).outcome_unknown, "a connection that failed before sending");
        assert!(!none(CallKind::Read, false, true).outcome_unknown, "never for a read");
        assert!(!none(CallKind::Write, false, false).outcome_unknown, "not a network error");
    }
}
