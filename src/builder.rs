//! `Client::builder()`: the token, the address, the gateway, the timeout, the retries and the HTTP client of a [`Client`].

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
/// when it is not given (and the base URL from `TRADERSPOST_BASE_URL`, the gateway from `TRADERSPOST_GATEWAY_URL`).
#[derive(Clone, Debug, Default)]
pub struct ClientBuilder {
    token: Option<String>,
    base_url: Option<String>,
    gateway_url: Option<String>,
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

    /// Makes the streams connect to this gateway instead of the address a session gives, for a relay, a proxy or a local gateway
    /// (a `ws`, `wss`, `http` or `https` address). Only the scheme, host and port are replaced: the path the session gives
    /// (`/stream/market`, `/stream/trading`) is kept, so give the address without a path (`wss://relay.internal:8443`). When it is
    /// not set, the environment variable `TRADERSPOST_GATEWAY_URL` is read, and without it the stream connects where the session
    /// says. It applies to the sessions the client opens by itself; a [`SessionSource`](crate::streaming::SessionSource) of your own
    /// answers the address it wants. The ticket is sent to this host: only name one you trust.
    pub fn gateway_url(mut self, gateway_url: impl Into<String>) -> Self {
        self.gateway_url = Some(gateway_url.into());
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
    /// not an http or https URL, the gateway URL is not a `ws`, `wss`, `http` or `https` URL, or the HTTP client cannot be built.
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

        let gateway_url = match self.gateway_url {
            Some(gateway_url) => Some(gateway_url),
            None => std::env::var("TRADERSPOST_GATEWAY_URL").ok().filter(|url| !url.trim().is_empty()),
        }
        .map(|gateway_url| gateway_origin(&gateway_url))
        .transpose()?;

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

        Ok(Client { configuration, gateway_url })
    }
}

/// The scheme, host and port of the gateway to use, as written: `wss://relay.internal:8443` (no path, query or credentials).
fn gateway_origin(gateway_url: &str) -> Result<String, Error> {
    let gateway_url = gateway_url.trim();
    let invalid = || Error::Config(format!("the gateway URL \"{gateway_url}\" is not a ws, wss, http or https address without a path"));
    let parsed = url::Url::parse(gateway_url).map_err(|_| invalid())?;

    if !matches!(parsed.scheme(), "ws" | "wss" | "http" | "https") || !parsed.has_host() || !matches!(parsed.path(), "" | "/") || parsed.query().is_some() || parsed.fragment().is_some() || !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(invalid());
    }

    Ok(parsed.origin().ascii_serialization())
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

    /// Sets up a client: the token (or `TRADERSPOST_TOKEN`), `base_url`, `gateway_url`, `timeout`, `max_retries`, `http_client`, `user_agent_suffix`.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gateway_url_is_an_origin_without_a_path() {
        for good in ["wss://relay.internal:8443", "ws://127.0.0.1:9000/", "https://relay.example.com", " http://localhost:8080 "] {
            assert!(Client::builder().token("t").gateway_url(good).build().is_ok(), "{good}");
        }

        for bad in ["relay.internal", "ftp://relay", "wss://relay/stream", "wss://u:p@relay", "wss://relay?x=1", "wss://"] {
            let error = Client::builder().token("t").gateway_url(bad).build().unwrap_err();

            assert!(matches!(error, Error::Config(_)), "{bad}");
        }
    }

    #[cfg(feature = "streaming")]
    #[test]
    fn the_gateway_replaces_the_scheme_host_and_port_of_a_session_address_and_keeps_its_path() {
        let moved = |gateway: Option<&str>, address: &str| {
            let mut builder = Client::builder().token("t");
            if let Some(gateway) = gateway {
                builder = builder.gateway_url(gateway);
            }

            builder.build().unwrap().gateway_address(address).unwrap()
        };
        let session = "wss://api.traderspost.io/stream/market";

        assert_eq!(moved(None, session), session);
        assert_eq!(moved(Some("wss://relay.internal:8443"), session), "wss://relay.internal:8443/stream/market");
        assert_eq!(moved(Some("ws://127.0.0.1:9000"), session), "ws://127.0.0.1:9000/stream/market");
        assert_eq!(moved(Some("http://localhost:8080"), "wss://api.traderspost.io:443/stream/trading"), "ws://localhost:8080/stream/trading");
        assert_eq!(moved(Some("https://relay.example.com"), "ws://a:1/stream/trading"), "wss://relay.example.com/stream/trading");
    }
}
