//! What the client adds to every request, as a `reqwest-middleware` layer: the `Idempotency-Key` of a write, the timeout, and the
//! problem an error answer is. It never sends a request twice: a failure is the caller's to handle, and [`retryable`] is only a hint.

use reqwest::header::{HeaderName, HeaderValue};
use reqwest::{Method, Request, Response as HttpResponse};
use reqwest_middleware::{Middleware, Next};

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use reqwest::header::HeaderMap;
use tokio::time::Instant;

use crate::apis;
use crate::error::ApiError;
use crate::options::{CallOptions, Prepared, ResponseInfo};
use crate::response::Response;
use crate::Error;
use bytes::Bytes;

const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");

/// The most bytes an answer of the streaming session call may have: a session is small, so a larger answer is not one, and it would
/// be held in memory whole.
const SESSION_BODY_LIMIT: usize = 1 << 20;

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
    /// The body, for an error about the answer to keep; none when it holds a secret.
    body: Option<Bytes>,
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

/// An id that goes into the path of a request. An empty one, `.` or `..` would be resolved to another route.
pub(crate) fn path_id(name: &str, value: &str) -> Result<(), Error> {
    if matches!(value, "" | "." | "..") {
        return Err(Error::InvalidArgument(format!("\"{value}\" is not a usable {name}: it must not be empty, \".\" or \"..\"")));
    }

    Ok(())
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
            let mut error = Error::from(error);

            if let Some(captured) = captured {
                error = error.answered(&captured.headers, captured.body.as_deref());

                if let Some(key) = captured.key {
                    error = error.of_write(key);
                }
            }

            return Err(error);
        }
    };
    let (status, headers, key, body) = captured.map_or((200, HeaderMap::new(), None, None), |captured| (captured.status, captured.headers, captured.key, captured.body));
    let mut response = Response::new(data, status, headers);
    response.key = key;
    response.body = body;

    Ok(response)
}

#[derive(Debug)]
pub(crate) struct Transport {
    pub(crate) timeout: Option<std::time::Duration>,
    /// What gives the token of each request, in place of a fixed one.
    pub(crate) token_provider: Option<crate::builder::TokenProvider>,
    /// The path of the base URL, without its last slash: what a request's path starts with before the route of its operation.
    pub(crate) prefix: String,
    /// The HTTP client is the caller's: it may retry by itself or raise anything after sending, so no failure it reports says that a
    /// request was never sent.
    pub(crate) foreign: bool,
}

/// How long before the timeout of a call a connection still opening is given up.
const CONNECT_MARGIN: Duration = Duration::from_millis(50);

tokio::task_local! {
    /// By when the connection of the call being made has to be open.
    static CONNECT_BY: Option<Instant>;
}

/// The connector of the HTTP client the SDK builds, bounded by [`CONNECT_BY`]. `reqwest` reports the timeout of a whole call the
/// same way whether it struck while connecting or after the request was sent; a failure of the connector says which it was. A
/// request that went out on a pooled connection meanwhile does not wait for the connector, so its error is never this one.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ConnectDeadline;

impl<S> tower::Layer<S> for ConnectDeadline {
    type Service = BoundedConnect<S>;

    fn layer(&self, inner: S) -> Self::Service {
        BoundedConnect(inner)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BoundedConnect<S>(S);

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl<S, R> tower::Service<R> for BoundedConnect<S>
where
    S: tower::Service<R, Error = BoxError>,
    S::Future: Send + 'static,
    S::Response: 'static,
{
    type Response = S::Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        self.0.poll_ready(context)
    }

    fn call(&mut self, request: R) -> Self::Future {
        let connect = self.0.call(request);
        let by = CONNECT_BY.try_with(|by| *by).ok().flatten();

        Box::pin(async move {
            match by {
                Some(by) => tokio::time::timeout_at(by, connect)
                    .await
                    .unwrap_or_else(|_| Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "the connection did not open in time").into())),
                None => connect.await,
            }
        })
    }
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
/// or a position write is not: nothing says it may have been applied. A write whose answer says `outcome_unknown: true` or carries
/// `Idempotency-Key-Kept: true` is unknown on any status, and nothing with either is retryable.
/// So is a write answered 409 `idempotency_in_progress`, or a 409 whose code cannot be read: it does not say whether the first call
/// was applied.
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
                    (CallKind::Write, 503) => error.retry_after.is_some(),
                    _ => false,
                };
            let unknown = write
                && match error.status {
                    408 => true,
                    // An order or position write: the server cannot tell whether it reached the broker, whatever else the answer says.
                    500..=599 if kind == CallKind::Order => true,
                    502 | 504 => true,
                    503 => error.retry_after.is_none(),
                    // Any other status of a write that is not at a broker: the API answered, and the status alone does not say that it
                    // may have been applied.
                    _ => false,
                };
            // What the body says is unknown is unknown, on any status. A key in progress or kept (409) does not say whether the first call was applied.
            // Every documented 409 has a code: one without a readable one (`http_409`) may have been that one.
            let in_progress = error.status == 409 && matches!(error.code.as_str(), "idempotency_in_progress" | "http_409" | "");
            let unknown = unknown || (write && (declared || in_progress));

            Advice { retryable, outcome_unknown: unknown && !retryable }
        }
    }
}

impl Transport {
    /// A request that got no answer, as the one error.
    fn failed(&self, kind: CallKind, key: Option<&str>, error: reqwest::Error) -> reqwest_middleware::Error {
        // Only a client of the caller's follows a redirect, or fails on one: after it sent the request.
        let network = !(error.is_builder() || (error.is_redirect() && !self.foreign));
        // A read is safe to repeat either way.
        let before_sending = error.is_connect() && !(self.foreign && kind != CallKind::Read);
        let mut advice = advise(kind, Failure::NoAnswer { before_sending, network });
        // Only a write that changes something has a key: a preview (a dry run) is never of unknown outcome.
        advice.outcome_unknown &= key.is_some();

        reqwest_middleware::Error::middleware(Error::from_transport(error, advice, key.map(str::to_owned)))
    }

    /// The token provider used up the time of the call. Nothing was sent, so it is safe to repeat, an order too.
    fn no_token_in_time(key: Option<&str>) -> reqwest_middleware::Error {
        reqwest_middleware::Error::middleware(Error::Transport {
            message: "the token provider did not answer within the timeout of the call, so nothing was sent".to_owned(),
            timeout: true,
            retryable: true,
            outcome_unknown: false,
            idempotency_key: key.map(str::to_owned),
            source: None,
        })
    }

    /// The body of an answer, read inside the timeout. One past `limit` is cut off, so no whole answer came.
    async fn read(&self, kind: CallKind, key: Option<&str>, response: &mut HttpResponse, limit: Option<usize>) -> reqwest_middleware::Result<Vec<u8>> {
        let mut body = Vec::new();

        while let Some(chunk) = response.chunk().await.map_err(|error| self.failed(kind, key, error))? {
            if let Some(limit) = limit.filter(|limit| body.len() + chunk.len() > *limit) {
                return Err(Self::too_large(kind, key, limit));
            }

            body.extend_from_slice(&chunk);
        }

        Ok(body)
    }

    /// Whether a read failed in unpacking bytes that arrived: the error of a decoder is an I/O error, that of a connection that
    /// was cut off is not. Anything else counts as cut off, which claims less.
    fn not_unpacked(error: &reqwest_middleware::Error) -> bool {
        let reqwest_middleware::Error::Middleware(error) = error else { return false };
        let mut cause = error.downcast_ref::<Error>().and_then(std::error::Error::source);

        while let Some(error) = cause {
            if !error.is::<reqwest::Error>() {
                return error.is::<std::io::Error>();
            }

            cause = error.source();
        }

        false
    }

    fn too_large(kind: CallKind, key: Option<&str>, limit: usize) -> reqwest_middleware::Error {
        let advice = advise(kind, Failure::NoAnswer { before_sending: false, network: true });

        reqwest_middleware::Error::middleware(Error::Transport {
            message: format!("the answer is larger than {limit} bytes"),
            timeout: false,
            retryable: advice.retryable,
            outcome_unknown: advice.outcome_unknown && key.is_some(),
            idempotency_key: key.map(str::to_owned),
            source: None,
        })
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
    async fn keep(&self, kind: CallKind, key: Option<&str>, mut response: HttpResponse, limit: Option<usize>) -> reqwest_middleware::Result<(HttpResponse, Option<Error>)> {
        let status = response.status();
        let version = response.version();
        let headers = std::mem::take(response.headers_mut());
        let rotation = response.url().path().ends_with("/rotate-webhook") && !is_dry_run(response.url());
        let secret = holds_secret(response.url().path());
        let body = Bytes::from(self.read(kind, key, &mut response, limit).await?);
        let header_says = headers.get("idempotent-replayed").is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"true"));
        let unrepeated = lost_rotation(&body).filter(|_| rotation).map(|replayed| secret_not_replayed(status.as_u16(), headers.clone(), &body, key, replayed || header_says));
        let kept = (!secret).then(|| body.clone());
        let mut rebuilt = http::Response::new(reqwest::Body::from(body));
        *rebuilt.status_mut() = status;
        *rebuilt.version_mut() = version;
        let _ = CAPTURE.try_with(|slot| *slot.borrow_mut() = Some(Captured { status: status.as_u16(), headers: headers.clone(), key: key.map(str::to_owned), body: kept }));
        *rebuilt.headers_mut() = headers;

        Ok((HttpResponse::from(rebuilt), unrepeated))
    }
}

/// Whether the success answer of this path holds a secret (a webhook address, a stream ticket): no error about it keeps the body.
fn holds_secret(path: &str) -> bool {
    ["/webhook", "/rotate-webhook", "/streaming/sessions"].iter().any(|end| path.ends_with(end))
}

/// For the answer to a rotation that is not a dry run and has no usable URL, whether its body says that the rotation had been
/// applied before (a repeated key: the URL is a secret and is not kept); `None` for any other answer.
fn lost_rotation(body: &[u8]) -> Option<bool> {
    let answer = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    let usable = answer["result"]["url"].as_str().is_some_and(|url| !url.is_empty());

    (answer.is_object() && answer["dry_run"] != true && !usable).then(|| answer["result"]["replayed"] == true)
}

fn secret_not_replayed(status: u16, headers: HeaderMap, body: &[u8], key: Option<&str>, replayed: bool) -> Error {
    let mut error = ApiError::from_parts(status, headers, body);
    error.body = String::new();
    error.code = "secret_not_replayed".to_owned();
    let what = if replayed { "the webhook was already rotated: the answer to a repeated idempotency key leaves out the new URL" } else { "the answer to the rotation had no URL" };
    error.message = format!("{what}. Read it with strategies().get_webhook(); do not rotate again with a new key, which replaces the URL again; the body is left out, as it holds a secret");
    error.idempotency_key = key.map(str::to_owned);

    Error::Api(Box::new(error))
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

        // A list that came out empty is a mistake of the caller, which the API would refuse with a 422: it is refused before it is sent.
        let empty = request.url().query_pairs().find(|(name, value)| matches!(&**name, "symbols" | "asset_classes") && value.split(',').all(|part| part.trim().is_empty()));

        if let Some((name, _)) = empty {
            let why = format!("{name} names nothing: name at least one, or leave an optional filter out to mean all");

            return Err(reqwest_middleware::Error::middleware(Error::InvalidArgument(why)));
        }

        // Only a write that changes something has an `Idempotency-Key`: a read and a dry run (`dry_run=true`) change nothing.
        let changes = is_write(request.method()) && !is_dry_run(request.url());

        if !changes {
            if options.is_some_and(|options| options.key.is_some()) {
                let what = if is_write(request.method()) { "a preview (a dry run)" } else { "a read" };

                return Err(reqwest_middleware::Error::middleware(Error::InvalidArgument(format!("{what} takes no idempotency key: only a write that changes something has one"))));
            }
        } else {
            // An empty key is none: the SDK makes one in its place.
            if request.headers().get(&IDEMPOTENCY_KEY).is_none_or(|value| value.as_bytes().trim_ascii().is_empty()) {
                let key = options.and_then(|options| options.key.clone()).filter(|key| !key.trim().is_empty()).unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                let value = HeaderValue::from_str(&key).map_err(|_| reqwest_middleware::Error::middleware(Error::InvalidArgument("the idempotency key is not a valid header value".to_owned())))?;
                request.headers_mut().insert(IDEMPOTENCY_KEY, value);
            }

            // A header takes other bytes too, which would reach the API as another key and be lost from the error of the call.
            if request.headers().get(&IDEMPOTENCY_KEY).is_some_and(|value| !value.as_bytes().iter().all(|byte| matches!(byte, 0x20..=0x7e))) {
                return Err(reqwest_middleware::Error::middleware(Error::InvalidArgument("the idempotency key must be printable ASCII text".to_owned())));
            }

            key = request.headers().get(&IDEMPOTENCY_KEY).and_then(|value| value.to_str().ok()).map(str::to_owned);
        }

        if request.timeout().is_none() {
            *request.timeout_mut() = options.and_then(|options| options.timeout).or(self.timeout);
        }

        // Classified by the operation's route: a word in the path of the base URL says nothing about what the call does.
        let path = request.url().path();
        let kind = CallKind::of(request.method(), path.strip_prefix(&self.prefix).unwrap_or(path));
        let limit = request.url().path().ends_with("/v1/streaming/sessions").then_some(SESSION_BODY_LIMIT);
        let key = key.as_deref();

        // Asked last, so that a call the client refuses asks for no token. A provider that fails sends nothing.
        if let Some(provider) = &self.token_provider {
            // The wait for the token is part of the time of the call. Past it the provider's future is dropped, which cancels it.
            let authorization = match request.timeout().copied() {
                None => provider.authorization().await,
                Some(timeout) => {
                    let asked = tokio::time::Instant::now();
                    let answer = tokio::time::timeout(timeout, provider.authorization()).await;
                    let left = timeout.saturating_sub(asked.elapsed());

                    match answer {
                        Ok(answer) if !left.is_zero() => {
                            *request.timeout_mut() = Some(left);
                            answer
                        }
                        _ => return Err(Self::no_token_in_time(key)),
                    }
                }
            };
            let authorization = authorization.map_err(reqwest_middleware::Error::middleware)?;
            request.headers_mut().insert(reqwest::header::AUTHORIZATION, authorization);
        }

        // A connection that is still opening is given up just before the timeout of the whole call, so that its error says that
        // nothing was sent.
        let connect_by = request.timeout().and_then(|timeout| Instant::now().checked_add(*timeout - (*timeout / 10).min(CONNECT_MARGIN)));

        // One attempt, whatever the outcome: this layer never sends a request again.
        match CONNECT_BY.scope(connect_by, next.run(request, extensions)).await {
            // The callback of the call hears of an answer once its body is whole: one that was cut off is no answer.
            Ok(response) if response.status().is_success() => {
                let (response, unrepeated) = self.keep(kind, key, response, limit).await?;
                Self::notify(options, &response);

                match unrepeated {
                    Some(error) => Err(reqwest_middleware::Error::middleware(error)),
                    None => Ok(response),
                }
            }
            Ok(mut response) => {
                // A body that arrived and cannot be unpacked still leaves the status. One the connection cut off is no answer.
                let (body, unpacked) = match self.read(kind, key, &mut response, limit).await {
                    Ok(body) => (body, true),
                    Err(error) if Self::not_unpacked(&error) => (Vec::new(), false),
                    Err(error) => return Err(error),
                };

                if unpacked {
                    Self::notify(options, &response);
                }

                // An encoding the HTTP client did not take off leaves a body that says nothing, unless it is the problem after all.
                let encoded = response.headers().get(reqwest::header::CONTENT_ENCODING).is_some_and(|encoding| encoding != "identity");
                let unread = !unpacked || (encoded && serde_json::from_slice::<serde_json::Value>(&body).is_err());

                let status = response.status().as_u16();
                let headers = std::mem::take(response.headers_mut());
                let mut error = ApiError::from_parts(status, headers, &body);
                error.idempotency_key = key.map(str::to_owned);
                let advice = advise(kind, Failure::Answer(&error));
                // What a 5xx said that was not read may be that the outcome is unknown.
                let unread_failure = unread && kind != CallKind::Read && status >= 500;
                error.retryable = advice.retryable && !unread_failure;
                error.outcome_unknown = (advice.outcome_unknown || unread_failure) && key.is_some();

                Err(reqwest_middleware::Error::middleware(Error::Api(Box::new(error))))
            }
            Err(reqwest_middleware::Error::Reqwest(error)) => Err(self.failed(kind, key, error)),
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
            // A client that refuses the answer closes the connection before all of it is written.
            let _ = write!(connection, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Request-Id: req_9\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        });

        url
    }

    /// A session answer is small: one that is not is cut off instead of being read into memory whole.
    #[tokio::test]
    async fn a_session_answer_over_the_cap_is_refused_and_other_answers_are_not_capped() {
        let padding = "x".repeat(2 << 20);
        let session = serves(format!(r#"{{"subprotocol":"traderspost.v1","endpoints":{{}},"accounts":[],"limits":{{"max_connections":2,"max_subscriptions":25,"max_symbols":100,"max_message_bytes":16384}},"padding":"{padding}"}}"#).leak());
        let error = crate::Client::builder().token("t").base_url(session).build().unwrap().streaming().open().send().await.unwrap_err();

        assert!(error.to_string().contains("larger than 1048576 bytes"), "{error}");
        assert_eq!((error.kind(), error.retryable(), error.outcome_unknown()), (crate::ErrorKind::Connection, false, true));

        let list = serves(format!(r#"{{"data":[],"pagination":{{"limit":1,"has_more":false,"next_cursor":null}},"padding":"{padding}"}}"#).leak());
        crate::Client::builder().token("t").base_url(list).build().unwrap().strategies().list().send().await.unwrap();
    }

    #[tokio::test]
    async fn an_idempotency_key_that_is_not_printable_ascii_is_refused_before_anything_is_sent() {
        let client = crate::Client::builder().token("t").base_url("http://127.0.0.1:1").build().unwrap();

        for key in ["a\r\nb: c", "line\n", "cl\u{e9}", "\u{2603}", "tab\there"] {
            let request = client.strategies().enable("strat-1").idempotency_key(key).send().await.unwrap_err();
            let options = client.strategies().enable("strat-1").options(CallOptions::new().idempotency_key(key)).send().await.unwrap_err();

            for error in [request, options] {
                assert_eq!(error.kind(), crate::ErrorKind::InvalidArgument, "{key:?}: {error}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_whose_connection_never_opens_in_time_is_not_an_unknown_outcome() {
        // It takes the TCP connection into its backlog and never answers the TLS handshake.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let client = crate::Client::builder().token("t").base_url(url).timeout(std::time::Duration::from_millis(200)).build().unwrap();

        let error = client.strategies().enable("strat-1").send().await.unwrap_err();

        let crate::Error::Transport { timeout, retryable, outcome_unknown, .. } = &error else { panic!("{error:?}") };
        assert_eq!((*timeout, *retryable, *outcome_unknown), (true, true, false), "{error}");
    }

    /// A token provider that never answers is part of the call's time, and nothing was sent when that runs out.
    #[tokio::test(start_paused = true)]
    async fn a_hung_token_provider_times_the_call_out_with_nothing_sent() {
        struct Dropped(std::sync::Arc<std::sync::atomic::AtomicUsize>);

        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }

        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = cancelled.clone();
        let client = crate::Client::builder()
            .token_provider(move || {
                let asked = Dropped(seen.clone());

                async move {
                    let _asked = asked;
                    std::future::pending::<Result<String, std::io::Error>>().await
                }
            })
            .base_url("http://127.0.0.1:1")
            .timeout(std::time::Duration::from_secs(1))
            .build()
            .unwrap();

        let errors = [
            client.strategies().enable("strat-1").send().await.unwrap_err(),
            client.strategies().list().send().await.unwrap_err(),
            client.streaming().open().send().await.unwrap_err(),
        ];

        for error in errors {
            assert_eq!((error.kind(), error.retryable(), error.outcome_unknown()), (crate::ErrorKind::Timeout, true, false), "{error}");
        }

        assert_eq!(cancelled.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn an_answer_cut_off_is_not_reported_to_on_response() {
        use std::io::{Read, Write};

        for status in ["200 OK", "503 Service Unavailable"] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            std::thread::spawn(move || {
                let (mut connection, _) = listener.accept().unwrap();
                let _ = connection.read(&mut [0; 8192]).unwrap();
                write!(connection, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{{\"data\":").unwrap();
            });
            let reported = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let seen = reported.clone();
            let options = CallOptions::new().on_response(move |_| {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            });
            let client = crate::Client::builder().token("t").base_url(url).build().unwrap();
            let error = client.strategies().list().options(options).send().await.unwrap_err();

            assert_eq!(error.kind(), crate::ErrorKind::Connection, "{status}: {error}");
            assert_eq!(reported.load(std::sync::atomic::Ordering::SeqCst), 0, "{status}");
        }
    }

    /// A server that answers one request with these bytes and closes.
    fn answers_bytes(bytes: Vec<u8>) -> String {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut connection, _) = listener.accept().unwrap();
            let _ = connection.read(&mut [0; 8192]).unwrap();
            let _ = connection.write_all(&bytes);
        });

        url
    }

    #[tokio::test]
    async fn an_error_answer_whose_body_cannot_be_read_keeps_its_status_and_a_write_stays_unknown() {
        // The start of a gzip member whose one block says more follows: the text unpacks and then the data ends.
        let cut_gzip: &[u8] = b"\x1f\x8b\x08\0\0\0\0\0\0\x03\0\x05\0\xfa\xffhello";
        let answer = |status: u16, encoding: &str, body: &[u8], retry_after: &str| {
            let mut answer = format!("HTTP/1.1 {status} No\r\nContent-Encoding: {encoding}\r\n{retry_after}X-Request-Id: req_9\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).into_bytes();
            answer.extend_from_slice(body);

            answer
        };
        let client = |answer: &[u8]| crate::Client::builder().token("t").base_url(answers_bytes(answer.to_vec())).build().unwrap();
        let bodies: [(&str, &[u8]); 5] = [("gzip", b"plain text"), ("gzip", cut_gzip), ("deflate", b"plain text"), ("br", b"plain text"), ("unknown-encoding", b"plain text")];

        for status in [408_u16, 409, 422, 500, 502, 503, 504] {
            let unknown = status != 422;

            for (encoding, body) in bodies {
                let case = format!("{status} {encoding} {}", body.len());
                let answer = answer(status, encoding, body, "Retry-After: 1\r\n");
                let writes = [
                    client(&answer).orders().cancel_all("a").idempotency_key("k-1").send().await.unwrap_err(),
                    client(&answer).strategies().enable("s").idempotency_key("k-1").send().await.unwrap_err(),
                ];

                for write in writes {
                    assert_eq!((write.status(), write.retryable(), write.outcome_unknown(), write.idempotency_key()), (Some(status), false, unknown, Some("k-1")), "{case}: {write:?}");
                    assert_eq!(write.request_id(), Some("req_9"), "{case}");
                }

                let read = client(&answer).account().get().await.unwrap_err();
                assert_eq!((read.status(), read.retryable(), read.outcome_unknown()), (Some(status), matches!(status, 502..=504), false), "{case}: {read:?}");
            }
        }

        // An empty body marked as compressed unpacks to an empty one: the status says what it says.
        for status in [408_u16, 409, 500, 502, 503, 504] {
            let write = client(&answer(status, "gzip", b"", "")).orders().cancel_all("a").idempotency_key("k-1").send().await.unwrap_err();
            assert_eq!((write.status(), write.retryable(), write.outcome_unknown()), (Some(status), false, true), "{status}: {write:?}");
        }

        // A compressed answer that the connection cut off is no answer, whatever its status line said.
        let mut short = answer(422, "gzip", cut_gzip, "");
        short.truncate(short.len() - 1);
        let write = client(&short).orders().cancel_all("a").idempotency_key("k-1").send().await.unwrap_err();
        assert_eq!((write.kind(), write.status(), write.retryable(), write.outcome_unknown()), (crate::ErrorKind::Connection, None, false, true), "{write:?}");
    }

    #[tokio::test]
    async fn a_success_of_a_write_that_cannot_be_read_is_an_unknown_outcome_with_its_key() {
        for body in ["<html>Sign in</html>", r#"{"dry_run":"#] {
            let client = crate::Client::builder().token("t").base_url(serves(body)).build().unwrap();
            let error = client.strategies().enable("strat-1").idempotency_key("k-1").send().await.unwrap_err();

            assert!(matches!(error, Error::Decode { .. }), "{error:?}");
            assert!(error.outcome_unknown() && !error.retryable(), "{body}: {error:?}");
            assert_eq!(error.request_id(), Some("req_9"), "{body}");
            assert!(error.headers().is_some_and(|headers| headers.contains_key("x-request-id")), "{body}");
            assert_eq!(error.idempotency_key(), Some("k-1"), "{body}");

            let client = crate::Client::builder().token("t").base_url(serves(body)).build().unwrap();
            let read = client.account().get().await.unwrap_err();
            assert!(!read.outcome_unknown() && read.idempotency_key().is_none(), "{body}: {read:?}");
        }
    }

    #[tokio::test]
    async fn a_decode_error_keeps_the_body_and_its_message_does_not_repeat_it() {
        let client = crate::Client::builder().token("t").base_url(serves(r#"{"id":"s3cret-marker","name":5}"#)).build().unwrap();
        let error = client.account().get().await.unwrap_err();

        assert_eq!(error.body(), Some(r#"{"id":"s3cret-marker","name":5}"#));
        assert!(!error.to_string().contains("s3cret-marker"), "{error}");
        assert!(!format!("{:?}", error.body()).is_empty());

        let client = crate::Client::builder().token("t").base_url(serves(r#"{"dry_run":true,"result":null,"preview":{"would_change":[],"unchanged":[],"not_found":[]}}"#)).build().unwrap();
        let error = client.strategies().enable("strat-1").send().await.unwrap_err();
        assert!(error.body().is_some_and(|body| body.contains("would_change")), "{error:?}");
    }

    #[tokio::test]
    async fn an_error_about_a_secret_answer_holds_none_of_it() {
        let holds_nothing = |error: Error| {
            assert_eq!(error.body().unwrap_or_default(), "", "{error}");
            assert!(std::error::Error::source(&error).is_none(), "{error:?}");
            assert!(error.to_string().contains("body is left out"), "{error}");
            assert!(!format!("{error} {error:?}").contains("s3cret-marker"), "{error:?}");
            assert_eq!(error.request_id(), Some("req_9"), "{error:?}");
        };
        let client = |body| crate::Client::builder().token("t").base_url(serves(body)).build().unwrap();

        holds_nothing(client(r#"{"url":["s3cret-marker"]}"#).strategies().get_webhook("strat-1").await.unwrap_err());
        holds_nothing(client(r#"{"endpoints":"s3cret-marker"}"#).streaming().open().send().await.unwrap_err());
        holds_nothing(client(r#"{"dry_run":false,"result":{"url":["s3cret-marker"]}}"#).strategies().rotate_webhook("strat-1").send().await.unwrap_err());
        holds_nothing(client(r#"{"dry_run":false,"result":{"replayed":true,"note":"s3cret-marker"}}"#).strategies().rotate_webhook("strat-1").send().await.unwrap_err());
    }

    #[tokio::test]
    async fn a_rotation_without_a_url_is_never_a_success_or_a_decode_error() {
        let rotate = |body| async move {
            let client = crate::Client::builder().token("t").base_url(serves(body)).build().unwrap();

            client.strategies().rotate_webhook("strat-1").send().await.unwrap_err()
        };

        for body in [r#"{"dry_run":false,"result":{}}"#, r#"{"dry_run":false,"result":{"url":null}}"#, r#"{"dry_run":false,"result":{"url":""}}"#, r#"{"dry_run":false,"result":null}"#] {
            let error = rotate(body).await;
            let crate::Error::Api(api) = &error else { panic!("{body}: {error:?}") };
            assert_eq!(api.code, "secret_not_replayed", "{body}");
            assert!(!error.outcome_unknown() && !error.retryable(), "{body}: {error:?}");
            assert!(!api.message.contains("already") && api.message.contains("get_webhook"), "{body}: {}", api.message);
        }

        let replayed = rotate(r#"{"dry_run":false,"result":{"replayed":true,"url":""}}"#).await;
        assert!(replayed.to_string().contains("already rotated"), "{replayed}");
    }

    /// The API would refuse an empty filter with a 422: the SDK refuses it before it is sent.
    #[tokio::test]
    async fn a_list_filter_that_names_nothing_is_refused_before_anything_is_sent() {
        let client = crate::Client::builder().token("t").base_url("http://127.0.0.1:1").build().unwrap();
        let none = Vec::<String>::new();
        let errors = [
            client.orders().cancel_all("a").symbols(&none).send().await.unwrap_err(),
            client.positions().close_all("a").symbols([""]).send().await.unwrap_err(),
            client.positions().close_all("a").asset_classes([" ", ""]).send().await.unwrap_err(),
        ];

        for error in errors {
            assert!(matches!(error, Error::InvalidArgument(_)), "{error:?}");
            assert!(!error.outcome_unknown() && !error.retryable(), "{error:?}");
        }
    }

    /// A client of the caller may retry by itself, and the error names its last attempt only: nothing it raises says that the
    /// request was never sent.
    #[tokio::test]
    async fn a_write_without_an_answer_through_your_own_client_is_of_unknown_outcome() {
        let client = crate::Client::builder().token("t").base_url("http://127.0.0.1:1").http_client(reqwest::Client::new()).build().unwrap();

        for error in [client.strategies().enable("strat-1").idempotency_key("k-1").send().await.unwrap_err(), client.orders().cancel_all("a").idempotency_key("k-1").send().await.unwrap_err()] {
            assert!(error.outcome_unknown() && !error.retryable(), "{error:?}");
            assert_eq!(error.idempotency_key(), Some("k-1"));
        }

        let preview = client.strategies().preview_enable("strat-1").send().await.unwrap_err();
        assert!(!preview.outcome_unknown(), "a preview changes nothing: {preview:?}");
        let read = client.account().get().await.unwrap_err();
        assert!(read.retryable() && !read.outcome_unknown(), "{read:?}");
    }

    /// A redirect the caller's client will not follow is raised after the request was sent.
    #[tokio::test]
    async fn a_redirect_error_of_your_own_client_is_an_unknown_outcome() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut connection, _) = listener.accept().unwrap();
            let _ = connection.read(&mut [0; 8192]).unwrap();
            write!(connection, "HTTP/1.1 307 Temporary Redirect\r\nLocation: /elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        });
        let http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::custom(|attempt| attempt.error("no redirects"))).build().unwrap();
        let error = crate::Client::builder().token("t").base_url(url).http_client(http).build().unwrap().strategies().enable("strat-1").send().await.unwrap_err();

        assert!(error.outcome_unknown() && !error.retryable(), "{error:?}");
    }

    #[tokio::test]
    async fn a_write_answered_as_a_dry_run_is_an_unknown_outcome_with_its_key() {
        let client = crate::Client::builder().token("t").base_url(serves(r#"{"dry_run":true,"result":null,"preview":{"would_change":[],"unchanged":[],"not_found":[]}}"#)).build().unwrap();
        let error = client.strategies().enable("strat-1").idempotency_key("k-1").send().await.unwrap_err();

        assert!(matches!(error, Error::Decode { .. }), "{error:?}");
        assert!(error.outcome_unknown() && !error.retryable(), "{error:?}");
        assert_eq!(error.idempotency_key(), Some("k-1"));
        assert_eq!(error.request_id(), Some("req_9"));
        assert!(error.headers().is_some());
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

    /// A server that answers one request with `status` and `Retry-After: 1`, under `prefix`.
    fn refuses(status: u16, prefix: &str) -> String {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}{prefix}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut connection, _) = listener.accept().unwrap();
            let _ = connection.read(&mut [0; 8192]).unwrap();
            let _ = write!(connection, "HTTP/1.1 {status} No\r\nRetry-After: 1\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}");
        });

        url
    }

    /// The path of the base URL is a prefix of every route, and says nothing about what a call does.
    #[tokio::test]
    async fn a_base_url_prefix_does_not_change_which_calls_are_orders() {
        let client = |status, prefix| crate::Client::builder().token("t").base_url(refuses(status, prefix)).build().unwrap();
        let input = || crate::models::CreateOrderInput::new("AAPL".to_owned(), crate::models::OrderSide::Buy, crate::models::OrderType::Market);

        for prefix in ["", "/orders", "/positions", "/tp", "/orders/positions"] {
            for status in [500, 503] {
                let errors = [
                    client(status, prefix).orders().create("a", input()).send().await.unwrap_err(),
                    client(status, prefix).orders().modify("a", "o").send().await.unwrap_err(),
                    client(status, prefix).orders().cancel("a", "o").send().await.unwrap_err(),
                    client(status, prefix).orders().cancel_all("a").send().await.unwrap_err(),
                    client(status, prefix).positions().close("a", "AAPL").send().await.unwrap_err(),
                    client(status, prefix).positions().close_all("a").send().await.unwrap_err(),
                ];

                for (call, error) in errors.iter().enumerate() {
                    assert!(error.outcome_unknown() && !error.retryable(), "{prefix} {status} call {call}: {error:?}");
                }
            }

            // Not an order: a 503 with Retry-After may be repeated, and a 500 says nothing.
            let repeatable = client(503, prefix).strategies().enable("s").send().await.unwrap_err();
            assert!(repeatable.retryable() && !repeatable.outcome_unknown(), "{prefix}: {repeatable:?}");
            let failed = client(500, prefix).strategies().enable("s").send().await.unwrap_err();
            assert!(!failed.retryable() && !failed.outcome_unknown(), "{prefix}: {failed:?}");
        }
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
                    let unknown = kind == CallKind::Order || body != "{}" || headers == &kept[..];
                    assert_eq!(advice(kind, 500, headers, body).outcome_unknown, unknown, "a 500 is unknown for an order, or when it says so or keeps the key: {headers:?} {body}");
                    assert_eq!(advice(kind, 501, headers, body).outcome_unknown, unknown, "a 501: {headers:?} {body}");
                }
            }

            for status in [400, 401, 402, 403, 404, 422, 429] {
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

    /// The 409 of a key in progress has a code: one that cannot be read may have been it.
    #[test]
    fn a_write_answered_409_without_a_readable_code_is_of_unknown_outcome() {
        for (body, unknown) in [("", true), (r#"{"code":"idempotency_in_prog"#, true), ("<html>", true), ("{}", true), (r#"{"code":"position_close_in_progress"}"#, false)] {
            for kind in [CallKind::Write, CallKind::Order] {
                let advice = advise(kind, Failure::Answer(&answer(409, &[], body)));

                assert!(advice.outcome_unknown == unknown && !advice.retryable, "{kind:?} {body}: {advice:?}");
            }

            assert!(!advise(CallKind::Read, Failure::Answer(&answer(409, &[], body))).outcome_unknown, "{body}");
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

    /// A server that gives every request `answer` and keeps the head of each.
    fn records(answer: String) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = seen.clone();
        std::thread::spawn(move || {
            for connection in listener.incoming() {
                let mut connection = connection.unwrap();
                let mut buffer = [0; 8192];
                let read = connection.read(&mut buffer).unwrap();
                kept.lock().unwrap().push(String::from_utf8_lossy(&buffer[..read]).to_lowercase());
                let _ = connection.write_all(answer.as_bytes());
            }
        });

        (url, seen)
    }

    fn client(url: &str) -> crate::Client {
        crate::Client::builder().token("t").base_url(url).build().unwrap()
    }

    fn answering(status: &str, extra: &str, body: &str) -> String {
        format!("HTTP/1.1 {status}\r\n{extra}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
    }

    #[tokio::test]
    async fn a_write_answered_with_a_kept_key_is_unknown_and_not_retryable_on_any_status() {
        for status in ["422 Unprocessable Entity", "429 Too Many Requests", "500 Internal Server Error", "503 Service Unavailable"] {
            let (url, _) = records(answering(status, "Idempotency-Key-Kept: true\r\nRetry-After: 1\r\n", "{}"));
            let error = client(&url).strategies().enable("strat-1").send().await.unwrap_err();

            assert!(error.outcome_unknown() && !error.retryable(), "{status}: {error:?}");
        }
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed() {
        let (elsewhere, moved) = records(answering("200 OK", "", "{}"));
        let (url, _) = records(answering("307 Temporary Redirect", &format!("Location: {elsewhere}/v1/strategies/strat-1/enable\r\n"), ""));
        let error = client(&url).strategies().enable("strat-1").send().await.unwrap_err();

        assert_eq!(error.status(), Some(307), "{error:?}");
        assert!(moved.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_id_that_would_change_the_route_is_refused_with_nothing_sent() {
        let (url, seen) = records(answering("200 OK", "", "{}"));
        let client = client(&url);

        for id in ["", ".", ".."] {
            let errors = [
                client.strategies().get(id).await.unwrap_err(),
                client.strategies().enable(id).send().await.unwrap_err(),
                client.strategies().preview_enable(id).send().await.unwrap_err(),
                client.orders().cancel("account", id).send().await.unwrap_err(),
                client.positions().close(id, "AAPL").send().await.unwrap_err(),
            ];

            for error in errors {
                assert!(matches!(error, Error::InvalidArgument(_)) && !error.outcome_unknown(), "{id:?}: {error:?}");
            }
        }

        assert!(seen.lock().unwrap().is_empty(), "{:?}", seen.lock().unwrap());
    }

    #[tokio::test]
    async fn an_empty_idempotency_key_is_replaced_by_one_the_sdk_makes() {
        let (url, seen) = records(answering("422 Unprocessable Entity", "", "{}"));
        let client = client(&url);
        let errors = [
            client.strategies().enable("strat-1").idempotency_key("").send().await.unwrap_err(),
            client.strategies().enable("strat-1").options(CallOptions::new().idempotency_key("")).send().await.unwrap_err(),
        ];

        for (error, request) in errors.iter().zip(seen.lock().unwrap().iter()) {
            let key = error.idempotency_key().unwrap();
            assert_eq!(key.len(), 36, "{key:?}");
            assert_eq!(request.matches("idempotency-key:").count(), 1, "{request}");
            assert!(request.contains(&format!("idempotency-key: {key}\r\n")), "{request}");
        }
    }

    #[tokio::test]
    async fn a_timeout_too_long_for_the_clock_does_not_end_the_call_at_once() {
        let (url, _) = records(answering("200 OK", "", "{}"));
        let client = crate::Client::builder().token("t").base_url(&url).timeout(std::time::Duration::MAX).build().unwrap();

        for error in [client.account().get().await.unwrap_err(), client.account().get_with_options(CallOptions::new().timeout(std::time::Duration::MAX)).await.unwrap_err()] {
            // The answer came: `{}` is no account, but it is not a timeout.
            assert!(matches!(error, Error::Decode { .. }), "{error:?}");
        }
    }

    #[tokio::test]
    async fn a_repeated_key_of_a_rotation_says_the_secret_is_not_replayed_and_it_was_applied() {
        let replay = r#"{"dry_run":false,"result":{"applied":true,"replayed":true,"message":"This change was already applied."},"preview":null}"#;
        let client = crate::Client::builder().token("t").base_url(serves(replay)).build().unwrap();
        let error = client.strategies().rotate_webhook("strat-1").idempotency_key("k-1").send().await.unwrap_err();

        assert_eq!((error.code(), error.status(), error.request_id()), (Some("secret_not_replayed"), Some(200), Some("req_9")), "{error:?}");
        assert_eq!(error.idempotency_key(), Some("k-1"));
        assert!(!error.retryable() && !error.outcome_unknown() && error.headers().is_some(), "{error:?}");
        assert!(error.to_string().contains("get_webhook"), "{error}");

        let first = r#"{"dry_run":false,"result":{"webhook_id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","url":"https://webhooks.example/trading/webhook/a/b"},"preview":null}"#;
        let client = crate::Client::builder().token("t").base_url(serves(first)).build().unwrap();
        assert!(client.strategies().rotate_webhook("strat-1").send().await.unwrap().url.contains("/trading/webhook/"));
    }
}
