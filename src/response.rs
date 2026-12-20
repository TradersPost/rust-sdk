//! A successful answer with what came with it.

use reqwest::header::HeaderMap;

/// What a call answered, and the metadata of the HTTP answer. `send()` gives the data only; `send_with_meta()` gives this.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Response<T> {
    /// What the operation answers.
    pub data: T,
    /// The HTTP status.
    pub status: u16,
    /// The `X-Request-Id` of the answer: quote it when contacting support.
    pub request_id: Option<String>,
    /// True when the API says this is the answer of an earlier call with the same `Idempotency-Key` (`Idempotent-Replayed`), not a new one.
    pub replayed: bool,
    /// The headers of the answer (`RateLimit-*`, ...).
    pub headers: HeaderMap,
}

impl<T> Response<T> {
    pub(crate) fn new(data: T, status: u16, headers: HeaderMap) -> Self {
        let request_id = headers.get("x-request-id").and_then(|value| value.to_str().ok()).map(str::to_owned);
        let replayed = headers.get("idempotent-replayed").and_then(|value| value.to_str().ok()).is_some_and(|value| value.eq_ignore_ascii_case("true"));

        Response { data, status, request_id, replayed, headers }
    }

    /// The data.
    pub fn into_inner(self) -> T {
        self.data
    }

    #[allow(dead_code)]
    pub(crate) fn map<U>(self, change: impl FnOnce(T) -> U) -> Response<U> {
        Response {
            data: change(self.data),
            status: self.status,
            request_id: self.request_id,
            replayed: self.replayed,
            headers: self.headers,
        }
    }

    pub(crate) fn try_map<U, E>(self, change: impl FnOnce(T) -> Result<U, E>) -> Result<Response<U>, E> {
        Ok(Response {
            data: change(self.data)?,
            status: self.status,
            request_id: self.request_id,
            replayed: self.replayed,
            headers: self.headers,
        })
    }
}
