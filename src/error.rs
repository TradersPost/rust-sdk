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
    /// 401: the token is missing, wrong, expired or revoked.
    Authentication,
    /// 403, or 402 when the plan does not include the API: the token may not do this.
    Permission,
    /// 404: there is no such thing on the account.
    NotFound,
    /// 409: the request conflicts with the state of the account.
    Conflict,
    /// 422: the request was not valid; [`Error::field_errors`] lists the fields.
    Validation,
    /// 429: too many requests; wait [`Error::retry_after`].
    RateLimit,
    /// 5xx: the API failed.
    Server,
    /// Any other status the API answered with.
    Other,
    /// No answer: the connection failed or the request timed out.
    Connection,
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
    /// True when the API says the call may have been applied although it failed (`outcome_unknown` in the problem, the code
    /// `outcome_unknown`, or a 5xx that kept the `Idempotency-Key`): read the state before sending it again.
    pub outcome_unknown: bool,
    /// True when the answer carries `Idempotency-Key-Kept: true`: the key is still reserved, so the same key is refused (409
    /// `idempotency_in_progress`) until the call is settled.
    pub idempotency_key_kept: bool,
    /// Whether the same call is worth sending again as it is, by the client's retry rules (it was already retried `max_retries` times).
    pub retryable: bool,
    /// The headers of the answer.
    pub headers: HeaderMap,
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
        let outcome_unknown = value.get("outcome_unknown").and_then(serde_json::Value::as_bool).unwrap_or(false) || code == "outcome_unknown" || (kept && status >= 500);

        ApiError {
            status,
            code,
            message,
            request_id,
            retry_after,
            outcome_unknown,
            idempotency_key_kept: kept,
            retryable: false,
            problem: problem.map(Box::new),
            headers,
        }
    }

    /// What kind of failure the status says.
    pub fn kind(&self) -> ErrorKind {
        match self.status {
            401 => ErrorKind::Authentication,
            402 | 403 => ErrorKind::Permission,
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
                models::ProblemErrorsInner::FieldError(error) => Some(format!("{}: {}", error.field, error.message)),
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

/// Seconds, or an HTTP date.
fn parse_retry_after(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.trim().parse::<f64>() {
        return (seconds.is_finite() && seconds >= 0.0).then(|| Duration::from_secs_f64(seconds));
    }

    let moment = httpdate::parse_http_date(value.trim()).ok()?;

    Some(moment.duration_since(std::time::SystemTime::now()).unwrap_or(Duration::ZERO))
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
        /// Whether the same call is worth sending again, by the client's retry rules.
        retryable: bool,
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    /// The answer could not be read as what the operation answers.
    Decode {
        message: String,
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    /// The client is not set up right: no token, an unusable base URL.
    Config(String),
}

impl Error {
    /// What kind of failure it is.
    pub fn kind(&self) -> ErrorKind {
        match self {
            Error::Api(error) => error.kind(),
            Error::Transport { .. } => ErrorKind::Connection,
            Error::Decode { .. } => ErrorKind::Decode,
            Error::Config(_) => ErrorKind::Config,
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
        self.api().and_then(|error| error.request_id.as_deref())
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
                        models::ProblemErrorsInner::FieldError(error) => Some(error.as_ref()),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// True for a failure that is worth sending again as it is, by the same rules the client retries by (and it already did, up to
    /// `max_retries` times): a 429, a 503 that carries `Retry-After`, and for a read also a bare 502, 503 or 504 and a timeout; a
    /// connection that failed before the request was sent. A write that may have been applied (a bare 502, a 504, a timeout, an
    /// `outcome_unknown` answer) is not: read the state first.
    pub fn retryable(&self) -> bool {
        match self {
            Error::Api(error) => error.retryable,
            Error::Transport { retryable, .. } => *retryable,
            _ => false,
        }
    }

    /// 409 `idempotency_in_progress`: the key is reserved by a call that is not settled; do not send the same call again with a new key.
    pub fn is_idempotency_in_progress(&self) -> bool {
        self.code() == Some("idempotency_in_progress")
    }

    /// 401.
    pub fn is_authentication(&self) -> bool {
        self.kind() == ErrorKind::Authentication
    }

    /// 403, or 402 when the plan does not include the API.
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

    /// No answer: the connection failed or timed out.
    pub fn is_connection(&self) -> bool {
        self.kind() == ErrorKind::Connection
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
        }
    }

    pub(crate) fn from_transport(error: reqwest::Error, retryable: bool) -> Error {
        if error.is_decode() {
            return Error::Decode {
                message: error.to_string(),
                source: Some(Box::new(error)),
            };
        }

        let timeout = error.is_timeout();
        let error = error.without_url();

        Error::Transport {
            message: with_causes(&error),
            timeout,
            retryable,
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
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Transport { source: Some(source), .. } | Error::Decode { source: Some(source), .. } => Some(source.as_ref()),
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
            apis::Error::Reqwest(error) => Error::from_transport(error, false),
            apis::Error::ReqwestMiddleware(reqwest_middleware::Error::Reqwest(error)) => Error::from_transport(error, false),
            apis::Error::ReqwestMiddleware(reqwest_middleware::Error::Middleware(error)) => match error.downcast::<Error>() {
                Ok(error) => error,
                Err(error) => Error::Transport {
                    message: error.to_string(),
                    timeout: false,
                    retryable: false,
                    source: None,
                },
            },
            apis::Error::Serde(error) => Error::Decode {
                message: error.to_string(),
                source: Some(Box::new(error)),
            },
            apis::Error::Io(error) => Error::Transport {
                message: error.to_string(),
                timeout: false,
                retryable: false,
                source: Some(Box::new(error)),
            },
            apis::Error::ResponseError(response) if response.status.is_success() => Error::Decode {
                message: format!("the answer ({}) could not be read as what the operation answers", response.status),
                source: None,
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
    fn there_is_no_retry_after_without_the_header_or_an_answer() {
        let error = Error::Api(Box::new(ApiError::from_parts(503, HeaderMap::new(), b"{}")));

        assert_eq!(error.retry_after(), None);
        assert_eq!(Error::Config("x".to_owned()).retry_after(), None);
    }
}
