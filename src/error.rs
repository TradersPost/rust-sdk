//! The one error of the client: every call answers `Result<T, traderspost::Error>`.

use std::fmt;
use std::time::Duration;

use reqwest::header::HeaderMap;

use crate::apis;
use crate::models::{self, Problem};

/// The kind of failure an [`Error`] is, to branch on without matching the variants.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// 400: the request is malformed.
    BadRequest,
    /// 401: the token is missing, wrong, expired or revoked.
    Authentication,
    /// 402: the plan does not include this (`api_plan_required`, `plan_upgrade_required`).
    PaymentRequired,
    /// 403: the token may not do this; [`Error::required_scopes`] lists what it needs.
    Permission,
    /// 404: there is no such thing on the account.
    NotFound,
    /// 409: the request conflicts with the state of the account.
    Conflict,
    /// 422: the request was not valid; [`Error::field_errors`] lists the fields.
    Validation,
    /// 429: too many requests; [`Error::retry_after`] says how long the API asks to wait.
    RateLimit,
    /// 5xx: the API failed.
    Server,
    /// Any other status the API answered with.
    Other,
    /// No answer: the connection was refused or lost (DNS, TLS, reset); `source()` is the cause.
    Connection,
    /// The deadline passed, waiting for the headers or the body; `source()` is the cause.
    Timeout,
    /// An argument of the call is not usable (a header name or value that is not valid, one the SDK owns).
    InvalidArgument,
    /// The answer could not be read.
    Decode,
    /// The client is not set up right (no token, ...).
    Config,
}

/// A problem the API answered with (`application/problem+json`, RFC 9457).
#[derive(Clone)]
#[non_exhaustive]
pub struct ApiError {
    /// The HTTP status.
    pub status: u16,
    /// The stable name of the problem (`not_found`, `validation_failed`, `rate_limited`, ...): branch on it, not on `message`.
    pub code: String,
    /// What happened, for a person: the problem's `detail`, or its title.
    pub message: String,
    /// The problem body, with `errors` (`field`, `message`) for a 422. `None` when the answer was not a problem.
    pub problem: Option<Box<Problem>>,
    /// Quote it when contacting support: from the problem, or the `X-Request-Id` header.
    pub request_id: Option<String>,
    /// How long the API asks to wait before trying again (`Retry-After`).
    pub retry_after: Option<Duration>,
    /// True when the answer carries `Idempotency-Key-Kept: true`: the key is still reserved, so the same key is refused (409
    /// `idempotency_in_progress`) until the call is settled.
    pub idempotency_key_kept: bool,
    #[doc(hidden)]
    pub(crate) declared_outcome_unknown: bool,
    /// An advisory hint, never an instruction: true only where repeating the same call (with the same idempotency key for a write)
    /// is safe. The SDK itself never retries; see [`Error::retryable`].
    pub retryable: bool,
    /// True for a write that may have been applied, with no definitive answer (a 408, a bare 502, 503 or 504, any 5xx of an order or position write, a 5xx whose compressed body cannot be read, and any answer whose body says `outcome_unknown: true` or that carries `Idempotency-Key-Kept: true`). Read the state, or repeat the call with the same
    /// idempotency key; never with a new one. Never true together with `retryable`, never for a read or a preview. A write
    /// answered 409 `idempotency_in_progress` (its key is in progress or kept), or a 409 whose code cannot be read, is unknown too.
    pub outcome_unknown: bool,
    /// All the headers of the answer.
    pub headers: HeaderMap,
    /// The body of the answer as text, as it came (what `problem` was parsed from); empty when there was none.
    pub body: String,
    /// The `Idempotency-Key` the call was sent with, for a write (yours, or the one the SDK made): repeat the call with it to get
    /// the first answer back instead of doing it twice. `None` for a read.
    pub idempotency_key: Option<String>,
}

impl fmt::Debug for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiError")
            .field("status", &self.status)
            .field("code", &self.code)
            .field("message", &self.message)
            .field("request_id", &self.request_id)
            .field("retry_after", &self.retry_after)
            .field("outcome_unknown", &self.outcome_unknown)
            .field("retryable", &self.retryable)
            .field("idempotency_key", &self.idempotency_key)
            .finish_non_exhaustive()
    }
}

impl ApiError {
    pub(crate) fn from_parts(status: u16, headers: HeaderMap, body: &[u8]) -> ApiError {
        let value: serde_json::Value = serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
        let text = |name: &str| value.get(name).and_then(serde_json::Value::as_str).map(str::to_owned);
        let problem = serde_json::from_value::<Problem>(value.clone()).ok().or_else(|| {
            // A problem with a member this version cannot read still tells what happened.
            let code = text("code")?;
            let mut problem = Problem::new(text("type").unwrap_or_else(|| "about:blank".to_owned()), text("title").unwrap_or_default(), i32::from(status), code);
            problem.detail = text("detail");
            problem.request_id = text("request_id");
            problem.docs_url = text("docs_url");

            Some(problem)
        });
        let code = problem.as_ref().map(|problem| problem.code.clone()).unwrap_or_else(|| format!("http_{status}"));
        let message = problem
            .as_ref()
            .and_then(|problem| problem.detail.clone().or_else(|| Some(problem.title.clone()).filter(|title| !title.is_empty())))
            .unwrap_or_else(|| reqwest::StatusCode::from_u16(status).ok().and_then(|status| status.canonical_reason()).unwrap_or("Unexpected response").to_owned());
        let request_id = problem
            .as_ref()
            .and_then(|problem| problem.request_id.clone())
            .or_else(|| headers.get("x-request-id").and_then(|value| value.to_str().ok()).map(str::to_owned));
        let retry_after = headers.get(reqwest::header::RETRY_AFTER).and_then(|value| value.to_str().ok()).and_then(parse_retry_after);

        let kept = headers.get("idempotency-key-kept").and_then(|value| value.to_str().ok()).is_some_and(|value| value.eq_ignore_ascii_case("true"));
        // What the API itself says about a failed call; the SDK's `outcome_unknown` is computed from it (see `transport::advise`).
        let says_unknown = value.get("outcome_unknown").and_then(serde_json::Value::as_bool).unwrap_or(false);
        let declared_outcome_unknown = says_unknown || code == "outcome_unknown" || kept;

        ApiError {
            status,
            code,
            message,
            request_id,
            retry_after,
            outcome_unknown: false,
            declared_outcome_unknown,
            idempotency_key_kept: kept,
            retryable: false,
            problem: problem.map(Box::new),
            headers,
            body: String::from_utf8_lossy(body).into_owned(),
            idempotency_key: None,
        }
    }

    /// What kind of failure the status says.
    pub fn kind(&self) -> ErrorKind {
        match self.status {
            400 => ErrorKind::BadRequest,
            401 => ErrorKind::Authentication,
            402 => ErrorKind::PaymentRequired,
            403 => ErrorKind::Permission,
            404 => ErrorKind::NotFound,
            409 => ErrorKind::Conflict,
            422 => ErrorKind::Validation,
            429 => ErrorKind::RateLimit,
            500..=599 => ErrorKind::Server,
            _ => ErrorKind::Other,
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.status, self.code, self.message)?;

        let fields: Vec<String> = self
            .problem
            .iter()
            .flat_map(|problem| problem.errors.iter().flatten())
            .filter_map(|error| match error {
                models::ProblemError::FieldError(error) => Some(format!("{}: {}", error.field, error.message)),
                _ => None,
            })
            .collect();

        if fields.is_empty() {
            return Ok(());
        }

        write!(f, " ({})", fields.join("; "))
    }
}

impl std::error::Error for ApiError {}

/// The longest wait a server can ask for (ten years): a larger or hostile `Retry-After` is cut to it, never an overflow.
pub(crate) const MAX_WAIT_SECONDS: f64 = 315_360_000.0;

/// `Retry-After`: delta-seconds, or an HTTP date (how long from now; zero when it is past). A negative or not-a-number value is none,
/// and a huge one is cut to [`MAX_WAIT_SECONDS`].
pub(crate) fn parse_retry_after(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.trim().parse::<f64>() {
        return (seconds >= 0.0).then(|| Duration::from_secs_f64(seconds.min(MAX_WAIT_SECONDS)));
    }

    let moment = httpdate::parse_http_date(value.trim()).ok()?;

    Some(moment.duration_since(std::time::SystemTime::now()).unwrap_or(Duration::ZERO).min(Duration::from_secs_f64(MAX_WAIT_SECONDS)))
}

/// The body of a success answer an error keeps. Its `Debug` leaves the text out, so that printing an error does not print the answer.
#[derive(Clone)]
pub struct AnswerBody(pub(crate) Box<str>);

impl std::ops::Deref for AnswerBody {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for AnswerBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes>", self.0.len())
    }
}

/// What can go wrong with a call. Match on it, or use the helpers ([`Error::kind`], [`Error::status`], [`Error::code`],
/// [`Error::is_not_found`], ...).
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The API answered with a problem.
    Api(Box<ApiError>),
    /// No answer: the connection failed or the request timed out (`timeout` tells which).
    Transport {
        /// What failed, with its causes (`error sending request: client error (Connect): tcp connect error: Connection refused`).
        message: String,
        /// True when the request timed out.
        timeout: bool,
        /// An advisory hint, never an instruction: see [`Error::retryable`].
        retryable: bool,
        /// True for a write whose request was sent and got no answer: it may have been applied; see [`Error::outcome_unknown`].
        outcome_unknown: bool,
        /// The `Idempotency-Key` the call was sent with, for a write: repeat the call with it. `None` for a read.
        idempotency_key: Option<String>,
        /// The cause: the `reqwest` error (and the errors behind it).
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    /// The answer could not be read as what the operation answers.
    Decode {
        /// What could not be read.
        message: String,
        /// True for a write whose success answer could not be read: it may have been applied; see [`Error::outcome_unknown`].
        outcome_unknown: bool,
        /// The `Idempotency-Key` the call was sent with, for a write: repeat the call with it. `None` for a read.
        idempotency_key: Option<String>,
        /// The cause.
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
        /// The `X-Request-Id` of the answer: quote it when contacting support.
        request_id: Option<String>,
        /// The headers of the answer, when there was one.
        headers: Option<Box<HeaderMap>>,
        /// The body of the answer, as it came. `None` for an operation whose answer holds a secret (a webhook address, a stream
        /// ticket): no error keeps it, nor a `source` that would quote it.
        body: Option<AnswerBody>,
    },
    /// The client is not set up right: no token, an unusable base URL.
    Config(String),
    /// An argument of the call is not usable: a header name or value that is not valid, or one the SDK owns (`Authorization`,
    /// `Content-Type`, `Accept`, `Idempotency-Key`). Nothing was sent.
    InvalidArgument(String),
    /// [`ClientBuilder::token_provider`](crate::ClientBuilder::token_provider) failed, or answered no usable token. Nothing was
    /// sent. Its kind is [`ErrorKind::Config`].
    TokenProvider {
        /// What went wrong, with no token in it.
        message: String,
        /// The provider's own error.
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

impl Error {
    /// What kind of failure it is.
    pub fn kind(&self) -> ErrorKind {
        match self {
            Error::Api(error) => error.kind(),
            Error::Transport { timeout: true, .. } => ErrorKind::Timeout,
            Error::Transport { .. } => ErrorKind::Connection,
            Error::Decode { .. } => ErrorKind::Decode,
            Error::Config(_) | Error::TokenProvider { .. } => ErrorKind::Config,
            Error::InvalidArgument(_) => ErrorKind::InvalidArgument,
        }
    }

    /// The HTTP status, when the API answered.
    pub fn status(&self) -> Option<u16> {
        self.api().map(|error| error.status)
    }

    /// The problem code (`not_found`, `validation_failed`, `rate_limited`, ...), when the API answered.
    pub fn code(&self) -> Option<&str> {
        self.api().map(|error| error.code.as_str())
    }

    /// The request id to quote to support, when the API answered.
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Error::Decode { request_id, .. } => request_id.as_deref(),
            _ => self.api().and_then(|error| error.request_id.as_deref()),
        }
    }

    /// How long the API asks to wait (`Retry-After`), when it did.
    pub fn retry_after(&self) -> Option<Duration> {
        self.api().and_then(|error| error.retry_after)
    }

    /// The problem body, when the API answered with one.
    pub fn problem(&self) -> Option<&Problem> {
        self.api().and_then(|error| error.problem.as_deref())
    }

    /// The fields of a 422 that were not valid, `field` and `message` each.
    pub fn field_errors(&self) -> Vec<&models::FieldError> {
        self.problem()
            .and_then(|problem| problem.errors.as_ref())
            .map(|errors| {
                errors
                    .iter()
                    .filter_map(|error| match error {
                        models::ProblemError::FieldError(error) => Some(error.as_ref()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// All the headers of the answer, when the API answered (`Retry-After`, `RateLimit-*`, `Idempotency-Key-Kept`, ...).
    pub fn headers(&self) -> Option<&HeaderMap> {
        match self {
            Error::Decode { headers, .. } => headers.as_deref(),
            _ => self.api().map(|error| &error.headers),
        }
    }

    /// The body of the answer as text, as it came, when the API answered. `None` for a success answer that could not be read and
    /// holds a secret.
    pub fn body(&self) -> Option<&str> {
        match self {
            Error::Decode { body, .. } => body.as_deref(),
            _ => self.api().map(|error| error.body.as_str()),
        }
    }

    /// The `Idempotency-Key` a write was sent with (yours or the SDK's), for an answer or a connection failure: repeat the call with
    /// it (`.idempotency_key(key)`) so the API does not do it twice. `None` for a read.
    pub fn idempotency_key(&self) -> Option<&str> {
        match self {
            Error::Api(error) => error.idempotency_key.as_deref(),
            Error::Transport { idempotency_key, .. } | Error::Decode { idempotency_key, .. } => idempotency_key.as_deref(),
            _ => None,
        }
    }

    /// An advisory hint, never an instruction. **The SDK never retries a call: the caller decides.** This is true only where
    /// repeating the same call (with the same idempotency key for a write) is safe: a read after a 429, 502, 503 or 504 or when
    /// there was no answer; a write only after a 429, after a 503 that carries `Retry-After` and is not `outcome_unknown` nor
    /// `Idempotency-Key-Kept: true`, and after a connection that failed before the request was sent; placing or changing an order
    /// or closing positions only after a 429 or a failure before sending, never after a 503. It is false for a write after a bare
    /// 502, 503 or 504, a timeout, a reset or a stalled body (it may have been applied: read the state first) and for every other
    /// 4xx.
    pub fn retryable(&self) -> bool {
        match self {
            Error::Api(error) => error.retryable,
            Error::Transport { retryable, .. } => *retryable,
            _ => false,
        }
    }

    /// True only for a **write** that may have been applied, with no definitive answer: a timeout, a lost connection or a stalled
    /// body after the request was sent, a success answer that cannot be read, a 408, a bare 502, 503 or 504 (a 503 without `Retry-After`, or one the API says is unknown or
    /// kept the key). A plain 500, or any other 5xx, of a write that is not an order or a position write is not: it is a refusal. It is
    /// true on any status when the answer says `outcome_unknown: true` or carries `Idempotency-Key-Kept: true`. Otherwise never for a 4xx but 408; never for a read, a
    /// preview (dry run) or a failure before the request was sent, and never together with [`Error::retryable`].
    /// For an order write (place, modify, cancel) or a position close, any 5xx and a 408 always count. For any write, so does a 5xx whose compressed body cannot be read.
    /// A write answered 409 `idempotency_in_progress` (its key is in progress or kept), or a 409 whose code cannot be read, is unknown too: that answer does not say
    /// whether the first call was applied.
    ///
    /// When `outcome_unknown` is true the call may have been applied: read the state, or repeat it with the same idempotency key
    /// ([`Error::idempotency_key`]); never repeat it with a new key.
    pub fn outcome_unknown(&self) -> bool {
        match self {
            Error::Api(error) => error.outcome_unknown,
            Error::Transport { outcome_unknown, .. } | Error::Decode { outcome_unknown, .. } => *outcome_unknown,
            _ => false,
        }
    }

    /// The scopes a 403 says the token needs, when the problem lists them.
    pub fn required_scopes(&self) -> Option<&[models::TokenScope]> {
        self.problem().and_then(|problem| problem.required_scopes.as_deref())
    }

    /// 409 `idempotency_in_progress`: the key is reserved by a call that is not settled; do not send the same call again with a new key.
    pub fn is_idempotency_in_progress(&self) -> bool {
        self.code() == Some("idempotency_in_progress")
    }

    /// 401.
    pub fn is_authentication(&self) -> bool {
        self.kind() == ErrorKind::Authentication
    }

    /// 400.
    pub fn is_bad_request(&self) -> bool {
        self.kind() == ErrorKind::BadRequest
    }

    /// 402: the plan does not include this.
    pub fn is_payment_required(&self) -> bool {
        self.kind() == ErrorKind::PaymentRequired
    }

    /// 403.
    pub fn is_permission(&self) -> bool {
        self.kind() == ErrorKind::Permission
    }

    /// 404.
    pub fn is_not_found(&self) -> bool {
        self.kind() == ErrorKind::NotFound
    }

    /// 409.
    pub fn is_conflict(&self) -> bool {
        self.kind() == ErrorKind::Conflict
    }

    /// 422.
    pub fn is_validation(&self) -> bool {
        self.kind() == ErrorKind::Validation
    }

    /// 429.
    pub fn is_rate_limit(&self) -> bool {
        self.kind() == ErrorKind::RateLimit
    }

    /// 5xx.
    pub fn is_server(&self) -> bool {
        self.kind() == ErrorKind::Server
    }

    /// No answer: the connection was refused or lost.
    pub fn is_connection(&self) -> bool {
        self.kind() == ErrorKind::Connection
    }

    /// The deadline passed, waiting for the headers or the body.
    pub fn is_timeout(&self) -> bool {
        self.kind() == ErrorKind::Timeout
    }

    /// An argument of the call is not usable; nothing was sent.
    pub fn is_invalid_argument(&self) -> bool {
        self.kind() == ErrorKind::InvalidArgument
    }

    /// The problem the API answered with.
    pub fn api(&self) -> Option<&ApiError> {
        match self {
            Error::Api(error) => Some(error),
            _ => None,
        }
    }

    pub(crate) fn unexpected(what: &str) -> Error {
        Error::Decode {
            message: format!("the API answered {what}, which this call does not expect"),
            source: None,
            outcome_unknown: false,
            idempotency_key: None,
            request_id: None,
            headers: None,
            body: None,
        }
    }

    /// The same error with what the success answer that could not be read says of itself. `answer_body` is `None` for an answer that
    /// holds a secret: then nothing of it stays on the error, the parser's cause included.
    pub(crate) fn answered(mut self, answer: &HeaderMap, answer_body: Option<&[u8]>) -> Error {
        if let Error::Decode { message, source, request_id, headers, body, .. } = &mut self {
            *request_id = answer.get("x-request-id").and_then(|value| value.to_str().ok()).map(str::to_owned);
            *headers = Some(Box::new(answer.clone()));

            match answer_body {
                Some(answer_body) => *body = Some(AnswerBody(String::from_utf8_lossy(answer_body).into())),
                None => {
                    *source = None;
                    message.push_str("; the body is left out, as it holds a secret");
                }
            }
        }

        self
    }

    /// The same error for a write sent with `key`: a success answer that cannot be read says the API may have done it.
    pub(crate) fn of_write(mut self, key: String) -> Error {
        if let Error::Decode { outcome_unknown, idempotency_key, .. } = &mut self {
            *outcome_unknown = true;
            *idempotency_key = Some(key);
        }

        self
    }

    pub(crate) fn from_transport(error: reqwest::Error, advice: crate::transport::Advice, idempotency_key: Option<String>) -> Error {
        // Everything here happened while sending the request or reading the body (a stalled body is a timeout, a body that was
        // cut is a lost connection); an answer that cannot be read as JSON is a `Decode` error made elsewhere.
        let timeout = error.is_timeout();
        let error = error.without_url();

        Error::Transport {
            message: with_causes(&error),
            timeout,
            retryable: advice.retryable,
            outcome_unknown: advice.outcome_unknown,
            idempotency_key,
            source: Some(Box::new(error)),
        }
    }
}

/// The text of an error and of the errors behind it, `outer: inner: innermost`.
fn with_causes(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();

    while let Some(inner) = cause {
        let inner_text = inner.to_string();

        if !text.contains(&inner_text) {
            text.push_str(": ");
            text.push_str(&inner_text);
        }

        cause = inner.source();
    }

    text
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Api(error) => error.fmt(f),
            Error::Transport { message, timeout: true, .. } => write!(f, "the request timed out: {message}"),
            Error::Transport { message, .. } => write!(f, "the request failed: {message}"),
            Error::Decode { message, .. } => write!(f, "the answer could not be read: {message}"),
            Error::Config(message) => write!(f, "the client is not set up right: {message}"),
            Error::InvalidArgument(message) => write!(f, "invalid argument: {message}"),
            Error::TokenProvider { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Transport { source: Some(source), .. } | Error::Decode { source: Some(source), .. } | Error::TokenProvider { source: Some(source), .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl From<ApiError> for Error {
    fn from(error: ApiError) -> Self {
        Error::Api(Box::new(error))
    }
}

impl<T> From<apis::Error<T>> for Error {
    fn from(error: apis::Error<T>) -> Self {
        match error {
            // A request that cannot be built was never sent: an argument of it is not usable, such as a key with a line break.
            apis::Error::Reqwest(error) | apis::Error::ReqwestMiddleware(reqwest_middleware::Error::Reqwest(error)) if error.is_builder() => {
                Error::InvalidArgument(format!("the request cannot be built: {}", with_causes(&error.without_url())))
            }
            apis::Error::Reqwest(error) => Error::from_transport(error, crate::transport::Advice { retryable: false, outcome_unknown: false }, None),
            apis::Error::ReqwestMiddleware(reqwest_middleware::Error::Reqwest(error)) => Error::from_transport(error, crate::transport::Advice { retryable: false, outcome_unknown: false }, None),
            apis::Error::ReqwestMiddleware(reqwest_middleware::Error::Middleware(error)) => match error.downcast::<Error>() {
                Ok(error) => error,
                Err(error) => Error::Transport {
                    message: error.to_string(),
                    timeout: false,
                    retryable: false,
                    outcome_unknown: false,
                    idempotency_key: None,
                    source: None,
                },
            },
            apis::Error::Serde(error) => Error::Decode {
                outcome_unknown: false,
                idempotency_key: None,
                // A parser's text quotes the values it read, so the message says only where it stopped; `source` has the rest.
                message: format!("the JSON is not what the operation answers (line {}, column {})", error.line(), error.column()),
                source: Some(Box::new(error)),
                request_id: None,
                headers: None,
                body: None,
            },
            apis::Error::Io(error) => Error::Transport {
                message: error.to_string(),
                timeout: false,
                retryable: false,
                outcome_unknown: false,
                idempotency_key: None,
                source: Some(Box::new(error)),
            },
            apis::Error::ResponseError(response) if response.status.is_success() => Error::Decode {
                outcome_unknown: false,
                idempotency_key: None,
                message: format!("the answer ({}) could not be read as what the operation answers", response.status),
                source: None,
                request_id: None,
                headers: None,
                body: None,
            },
            apis::Error::ResponseError(response) => Error::Api(Box::new(ApiError::from_parts(response.status.as_u16(), HeaderMap::new(), response.content.as_bytes()))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(status: u16, retry_after: &str) -> Error {
        let mut headers = HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, retry_after.parse().unwrap());
        let body = format!(r#"{{"type":"about:blank","title":"t","status":{status},"code":"x"}}"#);

        Error::Api(Box::new(ApiError::from_parts(status, headers, body.as_bytes())))
    }

    #[test]
    fn retry_after_is_read_from_the_header_of_a_429_and_a_503() {
        assert_eq!(answer(429, "7").retry_after(), Some(Duration::from_secs(7)));
        assert_eq!(answer(503, "2").retry_after(), Some(Duration::from_secs(2)));
        assert_eq!(answer(503, "1.5").retry_after(), Some(Duration::from_millis(1500)));
        assert!(answer(503, "Wed, 21 Oct 2015 07:28:00 GMT").retry_after().is_some_and(|wait| wait == Duration::ZERO));
        assert_eq!(answer(429, "soon").retry_after(), None);
    }

    #[test]
    fn retry_after_as_an_http_date_is_the_time_from_now_and_zero_when_past() {
        let later = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(120));
        let wait = answer(429, &later).retry_after().unwrap();

        assert!(wait > Duration::from_secs(110) && wait <= Duration::from_secs(120), "{wait:?}");
        assert_eq!(answer(429, &httpdate::fmt_http_date(std::time::SystemTime::now() - Duration::from_secs(60))).retry_after(), Some(Duration::ZERO));
    }

    #[test]
    fn a_hostile_retry_after_is_cut_or_ignored_and_never_panics() {
        let ten_years = Duration::from_secs(315_360_000);

        for huge in ["1e30", "9223372036854775807", "99999999999999999999999999", "inf", "Fri, 31 Dec 9999 23:59:59 GMT"] {
            assert_eq!(parse_retry_after(huge), Some(ten_years), "{huge}");
        }

        for none in ["NaN", "-1", "-1e30", "-inf", "soon", ""] {
            assert_eq!(parse_retry_after(none), None, "{none}");
        }

        assert_eq!(parse_retry_after("0"), Some(Duration::ZERO));
        assert_eq!(parse_retry_after("-0"), Some(Duration::ZERO));
    }

    #[test]
    fn the_retry_after_table_of_the_oauth_vectors_is_read_the_same_way_by_the_client() {
        let vectors: serde_json::Value = serde_json::from_str(include_str!("testdata/oauth_vectors.json")).unwrap();
        let cap = Duration::from_secs(vectors["capSeconds"].as_u64().unwrap());
        let table = vectors["retryAfter"]["cases"].as_array().unwrap();

        assert!(!table.is_empty());

        for case in table {
            let (name, header) = (case["name"].as_str().unwrap(), case["header"].as_str().unwrap());
            let want = match &case["expect"] {
                serde_json::Value::Number(number) => Some(Duration::from_secs(number.as_u64().unwrap())),
                serde_json::Value::String(kind) if kind == "none" => None,
                serde_json::Value::String(kind) if kind == "capped" => Some(cap),
                other => panic!("{name}: unknown expectation {other}"),
            };

            assert_eq!(parse_retry_after(header), want, "{name}");
            assert_eq!(answer(429, header).retry_after(), want, "{name}");
        }
    }

    #[test]
    fn there_is_no_retry_after_without_the_header_or_an_answer() {
        let error = Error::Api(Box::new(ApiError::from_parts(503, HeaderMap::new(), b"{}")));

        assert_eq!(error.retry_after(), None);
        assert_eq!(Error::Config("x".to_owned()).retry_after(), None);
    }
}
