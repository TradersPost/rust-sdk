//! What the client adds to every request, as a `reqwest-middleware` layer: the `Idempotency-Key` of a write, the timeout, the
//! retries, and the problem an error answer is.

use std::time::Duration;

use reqwest::header::{HeaderName, HeaderValue};
use reqwest::{Method, Request, Response as HttpResponse};
use reqwest_middleware::{Middleware, Next};

use std::cell::RefCell;
use std::future::Future;

use reqwest::header::HeaderMap;

use crate::apis;
use crate::error::ApiError;
use crate::response::Response;
use crate::Error;

const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");

/// A pause is never longer than this, whatever `Retry-After` says.
const LONGEST_WAIT: Duration = Duration::from_secs(30);

tokio::task_local! {
    /// The last successful answer of the call being made on this task: the generated functions answer the data only, so the status,
    /// the headers are kept here by the middleware for `send_with_meta()`.
    static CAPTURE: RefCell<Option<Captured>>;
}

struct Captured {
    status: u16,
    headers: HeaderMap,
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

/// A call of a generated function: its data and the metadata of the answer, or the one error.
pub(crate) async fn call<T, E>(generated: impl Future<Output = Result<T, apis::Error<E>>>) -> Result<Response<T>, Error> {
    let (outcome, captured) = capture(generated).await;
    let data = outcome.map_err(Error::from)?;
    let (status, headers) = captured.map_or((200, HeaderMap::new()), |captured| (captured.status, captured.headers));

    Ok(Response::new(data, status, headers))
}

#[derive(Debug)]
pub(crate) struct Transport {
    pub(crate) max_retries: u32,
    pub(crate) timeout: Option<Duration>,
}

impl Transport {
    /// The wait before attempt `attempt + 1`: what `Retry-After` asks, else an exponential backoff (0.5 s, 1 s, 2 s, ... at most 8 s)
    /// with jitter.
    fn delay(attempt: u32, retry_after: Option<Duration>) -> Duration {
        if let Some(wait) = retry_after {
            return wait.min(LONGEST_WAIT);
        }

        let backoff = Duration::from_millis(500).saturating_mul(2u32.saturating_pow(attempt)).min(Duration::from_secs(8));
        let jitter = (uuid::Uuid::new_v4().as_u128() % 1000) as f64 / 1000.0;

        backoff.mul_f64(0.5 + 0.5 * jitter)
    }
}

impl Transport {
    /// A request that got no answer, as the one error (and whether the same call is worth sending again).
    fn failed(write: bool, error: reqwest::Error) -> reqwest_middleware::Error {
        let retryable = Self::retries_failure(write, &error);

        reqwest_middleware::Error::middleware(Error::from_transport(error, retryable))
    }

    /// A successful answer: kept for the call that made the request when it asked for that, and handed on as it is.
    async fn keep(response: HttpResponse) -> reqwest_middleware::Result<HttpResponse> {
        if CAPTURE.try_with(|_| ()).is_err() {
            return Ok(response);
        }

        let status = response.status();
        let version = response.version();
        let headers = response.headers().clone();
        let body = response.bytes().await.map_err(reqwest_middleware::Error::Reqwest)?;
        let mut rebuilt = http::Response::new(body.clone());
        *rebuilt.status_mut() = status;
        *rebuilt.version_mut() = version;
        *rebuilt.headers_mut() = headers.clone();
        let _ = CAPTURE.try_with(|slot| *slot.borrow_mut() = Some(Captured { status: status.as_u16(), headers }));

        Ok(HttpResponse::from(rebuilt))
    }

    /// Whether an error answer is tried again. Placing or changing an order and closing positions (`is_order`): only a 429. A read: 429, 502, 503 and 504. A write is tried again only when the API says nothing
    /// was done or asks for it: a 429, or a 503 that carries `Retry-After` and does not say the outcome is unknown or that the key
    /// was kept. A bare 502, a 503 without `Retry-After` and a 504 may have been applied, so a missed order is better than a double one.
    fn retries_answer(write: bool, order: bool, error: &ApiError) -> bool {
        if error.outcome_unknown {
            return false;
        }

        // An order that reached the broker may be live: only the API's own rate limit, which nothing got past, is tried again.
        if order {
            return error.status == 429;
        }

        match error.status {
            429 => true,
            503 if write => error.retry_after.is_some() && !Self::key_kept(error),
            502..=504 => !write,
            _ => false,
        }
    }

    fn key_kept(error: &ApiError) -> bool {
        error.headers.get("idempotency-key-kept").and_then(|value| value.to_str().ok()).is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }

    /// Whether a request that got no answer is tried again. A read: any connection failure or timeout. A write: only a connection
    /// that failed before the request was sent; a timeout or a reset while waiting for the answer may have been applied.
    fn retries_failure(write: bool, error: &reqwest::Error) -> bool {
        error.is_connect() || (!write && error.is_timeout())
    }
}

/// Placing or modifying an order, and closing one position or all of them: the calls that move money at the broker. Cancelling is not one.
fn is_order(method: &Method, path: &str) -> bool {
    let segments: Vec<&str> = path.trim_end_matches('/').split('/').collect();
    let after = |name: &str| segments.iter().position(|segment| *segment == name).map(|index| segments.len() - index - 1);

    match *method {
        Method::POST => after("orders") == Some(0),
        Method::PATCH => after("orders") == Some(1),
        Method::DELETE => matches!(after("positions"), Some(0 | 1)),
        _ => false,
    }
}

fn is_write(method: &Method) -> bool {
    matches!(*method, Method::POST | Method::PUT | Method::PATCH | Method::DELETE)
}

#[async_trait::async_trait]
impl Middleware for Transport {
    async fn handle(&self, mut request: Request, extensions: &mut http::Extensions, next: Next<'_>) -> reqwest_middleware::Result<HttpResponse> {
        // One key for the whole call: a retry of a write carries the key of the first attempt, so the API never does it twice.
        if is_write(request.method()) && !request.headers().contains_key(&IDEMPOTENCY_KEY) {
            let key = uuid::Uuid::new_v4().to_string();
            request.headers_mut().insert(IDEMPOTENCY_KEY, HeaderValue::from_str(&key).expect("a UUID is a valid header value"));
        }

        if request.timeout().is_none() {
            *request.timeout_mut() = self.timeout;
        }

        let write = is_write(request.method());
        let order = is_order(request.method(), request.url().path());
        let mut attempt = 0;

        loop {
            // The API's requests have JSON or no bodies, which can be sent again; a stream could not.
            let Some(current) = request.try_clone() else {
                return Err(reqwest_middleware::Error::middleware(crate::Error::Config("the request body cannot be sent twice".to_owned())));
            };
            let retry = attempt < self.max_retries;
            let outcome = next.clone().run(current, extensions).await;

            let wait = match outcome {
                Ok(response) if response.status().is_success() => return Self::keep(response).await,
                Ok(response) => {
                    let status = response.status().as_u16();
                    let headers = response.headers().clone();
                    let body = response.bytes().await.map_err(|error| Self::failed(write, error))?;
                    let mut error = ApiError::from_parts(status, headers, &body);
                    let again = Self::retries_answer(write, order, &error);
                    error.retryable = again;

                    if !retry || !again {
                        return Err(reqwest_middleware::Error::middleware(Error::Api(Box::new(error))));
                    }

                    Self::delay(attempt, error.retry_after)
                }
                // The request never got an answer.
                Err(reqwest_middleware::Error::Reqwest(error)) if retry && Self::retries_failure(write, &error) => Self::delay(attempt, None),
                Err(reqwest_middleware::Error::Reqwest(error)) => return Err(Self::failed(write, error)),
                Err(error) => return Err(error),
            };

            tokio::time::sleep(wait).await;
            attempt += 1;
        }
    }
}
