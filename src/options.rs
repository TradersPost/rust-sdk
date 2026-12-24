//! The options of one call: a deadline, a header, the idempotency key, a callback for the answer.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

use crate::Error;

/// The headers the SDK owns: a call cannot set them with [`CallOptions::header`].
const OWNED_HEADERS: [&str; 6] = ["authorization", "content-type", "accept", "user-agent", "idempotency-key", "host"];

/// What came back for a call: given to [`CallOptions::on_response`] for the final answer, a success or an error answer.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ResponseInfo {
    /// The HTTP status.
    pub status: u16,
    /// All the headers of the answer.
    pub headers: HeaderMap,
    /// The `X-Request-Id` of the answer: quote it when contacting support.
    pub request_id: Option<String>,
}

type OnResponse = Arc<dyn Fn(&ResponseInfo) + Send + Sync>;

/// The options of one call, the same in every TradersPost SDK: pass them to a request with `.options(..)`, or to the `*_with_options`
/// method of an operation that takes no optional parameter.
///
/// ```no_run
/// # async fn run(client: traderspost::Client) -> Result<(), traderspost::Error> {
/// use std::time::Duration;
/// use traderspost::CallOptions;
///
/// let options = CallOptions::new().timeout(Duration::from_secs(5)).header("x-trace-id", "abc-123");
/// let accounts = client.connection_accounts().list().options(options).send().await?;
/// # Ok(()) }
/// ```
///
/// **Cancellation** is the future itself: drop it (a `tokio::select!` arm that lost, `tokio::time::timeout`, an aborted task) and the
/// request is abandoned. A dropped write may have been applied: repeat it with the same idempotency key, never a new one.
///
/// There is no `max_retries`: the SDK never retries a call.
#[derive(Clone, Default)]
pub struct CallOptions {
    timeout: Option<Duration>,
    idempotency_key: Option<String>,
    headers: Vec<(String, String)>,
    on_response: Option<OnResponse>,
}

impl CallOptions {
    /// No options: the client's defaults.
    pub fn new() -> CallOptions {
        CallOptions::default()
    }

    /// The deadline of this call, from sending to the whole answer (headers and body): it replaces the client's `timeout`. A call
    /// that takes longer fails with a timeout error ([`ErrorKind::Timeout`](crate::ErrorKind::Timeout)).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The `Idempotency-Key` of a write, instead of the one the SDK makes (the `.idempotency_key(..)` of a request, when it has one,
    /// wins). A read has no key: naming one on a read, or on a preview (a dry run changes nothing), fails the call with
    /// [`Error::InvalidArgument`] before anything is sent. The options of a call hold one key: make the options of each write.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Adds a request header (a trace id, for instance). It never replaces `Authorization`, `Content-Type`, `Accept`, `Host`, `User-Agent` (add to it with
    /// [`ClientBuilder::user_agent_suffix`](crate::ClientBuilder::user_agent_suffix)) or `Idempotency-Key` (use [`CallOptions::idempotency_key`]): naming one, or a name or value that is not valid, fails the call with
    /// [`Error::InvalidArgument`] before anything is sent.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Calls `callback` with the status, the headers and the request id of the final answer, whether it is a success or an error
    /// answer. It runs on the task of the call: keep it short.
    pub fn on_response(mut self, callback: impl Fn(&ResponseInfo) + Send + Sync + 'static) -> Self {
        self.on_response = Some(Arc::new(callback));
        self
    }

    /// The options as the transport reads them, with the headers checked and built once; `None` when no option is set, so the
    /// common call carries nothing.
    pub(crate) fn prepare(&self) -> Result<Option<Prepared>, Error> {
        let headers = self.header_map()?;

        if self.timeout.is_none() && self.idempotency_key.is_none() && headers.is_empty() && self.on_response.is_none() {
            return Ok(None);
        }

        Ok(Some(Prepared { timeout: self.timeout, key: self.idempotency_key.clone(), headers, on_response: self.on_response.clone() }))
    }

    /// The extra headers, checked.
    fn header_map(&self) -> Result<HeaderMap, Error> {
        let mut map = HeaderMap::new();

        for (name, value) in &self.headers {
            let parsed = HeaderName::from_bytes(name.as_bytes()).map_err(|_| Error::InvalidArgument(format!("\"{name}\" is not a valid header name")))?;

            if OWNED_HEADERS.contains(&parsed.as_str()) {
                return Err(Error::InvalidArgument(format!("the header {parsed} is set by the SDK and cannot be replaced by a call")));
            }

            let value = HeaderValue::from_str(value).map_err(|_| Error::InvalidArgument(format!("the value of the header {parsed} is not valid")))?;
            map.append(parsed, value);
        }

        Ok(map)
    }
}

/// The options of the call being made, read by the transport for each request of it (a pager makes one per page).
pub(crate) struct Prepared {
    pub(crate) timeout: Option<Duration>,
    pub(crate) key: Option<String>,
    pub(crate) headers: HeaderMap,
    on_response: Option<OnResponse>,
}

impl Prepared {
    /// Whether a callback wants the final answer: the headers are copied for it only then.
    pub(crate) fn wants_response(&self) -> bool {
        self.on_response.is_some()
    }

    pub(crate) fn notify(&self, info: &ResponseInfo) {
        if let Some(callback) = &self.on_response {
            callback(info);
        }
    }
}

impl fmt::Debug for CallOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallOptions")
            .field("timeout", &self.timeout)
            .field("idempotency_key", &self.idempotency_key)
            .field("headers", &self.headers.iter().map(|(name, _)| name).collect::<Vec<_>>())
            .field("on_response", &self.on_response.is_some())
            .finish()
    }
}

#[cfg(test)]
mod owned_header_tests {
    use super::*;

    #[test]
    fn a_call_cannot_name_the_host() {
        let error = CallOptions::new().header("Host", "elsewhere.example").header_map().unwrap_err();

        assert!(error.to_string().contains("host"), "{error}");
    }
}
