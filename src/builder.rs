//! `Client::builder()`: the token, the address, the timeout, the retries and the HTTP client of a [`Client`].

use std::time::Duration;

use crate::apis::configuration::Configuration;
use crate::error::Error;
use crate::transport::Transport;
use crate::Client;

/// The address of the API.
pub const DEFAULT_BASE_URL: &str = "https://api.traderspost.io";

/// How long a request may take before it fails (and is tried again): 30 seconds.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// How many times a failed call is tried again: 2.
pub const DEFAULT_MAX_RETRIES: u32 = 2;

const USER_AGENT: &str = concat!("traderspost-rust/", env!("CARGO_PKG_VERSION"));

/// Sets up a [`Client`]. Everything is optional but the token, which is read from the environment variable `TRADERSPOST_TOKEN`
/// when it is not given (and the base URL from `TRADERSPOST_BASE_URL`).
#[derive(Clone, Debug, Default)]
pub struct ClientBuilder {
    token: Option<String>,
    base_url: Option<String>,
    timeout: Option<Duration>,
    max_retries: Option<u32>,
    http_client: Option<reqwest::Client>,
    user_agent_suffix: Option<String>,
}

impl ClientBuilder {
    /// The personal API token or OAuth access token. When it is not set, the environment variable `TRADERSPOST_TOKEN` is read.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sends the requests to another server than `https://api.traderspost.io` (a test server, a proxy). When it is not set, the
    /// environment variable `TRADERSPOST_BASE_URL` is read, so a program can be pointed at another server without a change.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    /// How long one request may take, from sending to the whole answer: 30 seconds when it is not set. A timed-out request is
    /// tried again like any connection failure.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// How many times a call is tried again after a 429, 502, 503 or 504 answer or a connection failure: 2 when it is not set, 0
    /// sends every call once. A write carries the same `Idempotency-Key` in every attempt.
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// Sends the requests with this `reqwest::Client` (its proxy, TLS roots, pool, connector). Its own timeout stays unless
    /// [`ClientBuilder::timeout`] is set.
    pub fn http_client(mut self, http_client: reqwest::Client) -> Self {
        self.http_client = Some(http_client);
        self
    }

    /// Adds text to the `User-Agent` (`traderspost-rust/0.1.0 my-app/2.0`).
    pub fn user_agent_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.user_agent_suffix = Some(suffix.into());
        self
    }

    /// The client.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when there is no token (none given and `TRADERSPOST_TOKEN` is not set, or it is empty), the base URL is
    /// not an http or https URL, or the HTTP client cannot be built.
    pub fn build(self) -> Result<Client, Error> {
        let token = match self.token {
            Some(token) => token,
            None => std::env::var("TRADERSPOST_TOKEN").unwrap_or_default(),
        };

        if token.trim().is_empty() {
            return Err(Error::Config("no API token: pass one to the builder or set TRADERSPOST_TOKEN".to_owned()));
        }

        let base_url = match self.base_url {
            Some(base_url) => base_url,
            None => std::env::var("TRADERSPOST_BASE_URL").ok().filter(|url| !url.trim().is_empty()).unwrap_or_else(|| DEFAULT_BASE_URL.to_owned()),
        };
        let base_url = base_url.trim().trim_end_matches('/').to_owned();

        match url::Url::parse(&base_url) {
            Ok(parsed) if matches!(parsed.scheme(), "http" | "https") && parsed.has_host() => {}
            _ => return Err(Error::Config(format!("the base URL \"{base_url}\" is not an http or https URL"))),
        }

        let (http_client, timeout) = match self.http_client {
            Some(http_client) => (http_client, self.timeout),
            None => (
                reqwest::Client::builder().build().map_err(|error| Error::Config(format!("the HTTP client cannot be built: {error}")))?,
                Some(self.timeout.unwrap_or(DEFAULT_TIMEOUT)),
            ),
        };

        let transport = Transport {
            max_retries: self.max_retries.unwrap_or(DEFAULT_MAX_RETRIES),
            timeout,
        };
        let mut configuration = Configuration::new();
        configuration.client = reqwest_middleware::ClientBuilder::new(http_client).with(transport).build();
        configuration.base_path = base_url;
        configuration.user_agent = Some(match self.user_agent_suffix {
            Some(suffix) if !suffix.trim().is_empty() => format!("{USER_AGENT} {}", suffix.trim()),
            _ => USER_AGENT.to_owned(),
        });
        configuration.bearer_access_token = Some(token);

        Ok(Client { configuration })
    }
}

impl Client {
    /// A client for this token with the defaults: `Client::builder().token(token).build()`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the token is empty.
    pub fn new(token: impl Into<String>) -> Result<Client, Error> {
        Client::builder().token(token).build()
    }

    /// Sets up a client: the token (or `TRADERSPOST_TOKEN`), `base_url`, `timeout`, `max_retries`, `http_client`, `user_agent_suffix`.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }
}
