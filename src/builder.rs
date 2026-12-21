//! `Client::builder()`: the token, the address, the gateway, the timeout and the HTTP client of a [`Client`].

use std::time::Duration;

use crate::apis::configuration::Configuration;
use crate::error::Error;
use crate::transport::Transport;
use crate::Client;

/// The address of the API.
pub const DEFAULT_BASE_URL: &str = "https://api.traderspost.io";

/// How long a request may take, from sending to the whole answer, before it fails: 30 seconds.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

const USER_AGENT: &str = concat!("traderspost-rust/", env!("CARGO_PKG_VERSION"));

/// Sets up a [`Client`]. Everything is optional but the token, which is read from the environment variable `TRADERSPOST_TOKEN`
/// when it is not given (`TRADERSPOST_TOKEN` is the only variable the client reads). The base URL and the gateway are never read from the environment: a stray
/// variable could send a real token or ticket to another server, so `base_url(..)` and `gateway_url(..)` are the only ways to change them.
#[derive(Clone, Debug, Default)]
pub struct ClientBuilder {
    token: Option<String>,
    base_url: Option<String>,
    gateway_url: Option<String>,
    timeout: Option<Duration>,
    http_client: Option<reqwest::Client>,
    user_agent_suffix: Option<String>,
    ca_certificate: Option<CaCertificate>,
}

#[derive(Clone, Debug)]
enum CaCertificate {
    Pem(Vec<u8>),
    File(std::path::PathBuf),
}

impl ClientBuilder {
    /// A builder set from the environment: `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL`, and nothing
    /// else. A variable that is empty or not set is not set; a method you call after this one (`token`, `base_url`, `gateway_url`)
    /// wins over the variable.
    ///
    /// This is for development, tests and the CI of your own application, to point it at another environment without a change of
    /// code. A customer-facing application uses [`Client::new`] or [`Client::builder`], which never read `TRADERSPOST_BASE_URL` or
    /// `TRADERSPOST_GATEWAY_URL`: a stray variable must not send a real token to another server.
    ///
    /// ```
    /// # fn main() -> Result<(), traderspost::Error> {
    /// let client = traderspost::ClientBuilder::from_env().timeout(std::time::Duration::from_secs(10)).build();
    /// # let _ = client; Ok(()) }
    /// ```
    pub fn from_env() -> Self {
        let variable = |name: &str| std::env::var(name).ok().filter(|value| !value.trim().is_empty());

        ClientBuilder {
            token: variable("TRADERSPOST_TOKEN"),
            base_url: variable("TRADERSPOST_BASE_URL"),
            gateway_url: variable("TRADERSPOST_GATEWAY_URL"),
            ..ClientBuilder::default()
        }
    }

    /// Trusts this certificate authority (PEM) as well as the system's, for the REST calls **and** the sockets of the streams: for a
    /// development stack with its own CA. Only the client the SDK builds takes it: with [`ClientBuilder::http_client`] add the
    /// certificate to your own client, and `build()` fails with [`Error::Config`] if both are set. The sockets of the streams need the
    /// default `native-tls` feature for it (with `rustls`, use `SSL_CERT_FILE` or your own [`Connector`](crate::streaming::Connector)).
    pub fn ca_certificate_pem(mut self, pem: impl AsRef<[u8]>) -> Self {
        self.ca_certificate = Some(CaCertificate::Pem(pem.as_ref().to_vec()));
        self
    }

    /// Like [`ClientBuilder::ca_certificate_pem`], reading the PEM file when `build()` runs.
    pub fn ca_certificate_file(mut self, path: impl AsRef<std::path::Path>) -> Self {
        self.ca_certificate = Some(CaCertificate::File(path.as_ref().to_path_buf()));
        self
    }

    /// The personal API token or OAuth access token. When it is not set, the environment variable `TRADERSPOST_TOKEN` is read.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sends the requests to another server than `https://api.traderspost.io` (a test server, a proxy). It is never read from the
    /// environment: only this call changes it.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    /// Makes the streams connect to this gateway instead of the address a session gives, for a relay, a proxy or a local gateway
    /// (a `ws`, `wss`, `http` or `https` address). The scheme, host and port are replaced, and the path of the gateway becomes the prefix of
    /// the path the session gives, the way the path of [`ClientBuilder::base_url`] is the prefix of the REST paths: `https://proxy.example/tp`
    /// reaches `wss://proxy.example/tp/stream/market`. A trailing slash makes no difference. It is never read from the
    /// environment; when it is not set the stream connects where the session says. It applies to the sessions the client opens by itself; a [`SessionSource`](crate::streaming::SessionSource) of your own
    /// answers the address it wants. The ticket is sent to this host: only name one you trust.
    pub fn gateway_url(mut self, gateway_url: impl Into<String>) -> Self {
        self.gateway_url = Some(gateway_url.into());
        self
    }

    /// How long one request may take, from sending to the whole answer (headers and body): 30 seconds when it is not set. A request that
    /// takes longer fails with a timeout error (`Error::Transport` with `timeout` true); the SDK never sends it again by itself.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sends the requests with this `reqwest::Client` (its proxy, TLS roots, pool, connector). Its own timeout stays unless
    /// [`ClientBuilder::timeout`] is set.
    pub fn http_client(mut self, http_client: reqwest::Client) -> Self {
        self.http_client = Some(http_client);
        self
    }

    /// Adds text to the `User-Agent` (`traderspost-rust/<version> my-app/2.0`).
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

        let base_url = self.base_url.unwrap_or_else(|| DEFAULT_BASE_URL.to_owned());
        let base_url = base_url.trim().trim_end_matches('/').to_owned();

        match url::Url::parse(&base_url) {
            Ok(parsed) if matches!(parsed.scheme(), "http" | "https") && parsed.has_host() => {}
            _ => return Err(Error::Config(format!("the base URL \"{base_url}\" is not an http or https URL"))),
        }

        let gateway_url = self
            .gateway_url
            .map(|gateway_url| gateway_base(&gateway_url))
            .transpose()?;

        let ca_certificate = match self.ca_certificate {
            None => None,
            Some(CaCertificate::Pem(pem)) => Some(pem),
            Some(CaCertificate::File(path)) => Some(std::fs::read(&path).map_err(|error| Error::Config(format!("the CA certificate file {} cannot be read: {error}", path.display())))?),
        };

        if ca_certificate.is_some() && self.http_client.is_some() {
            return Err(Error::Config("a CA certificate is for the HTTP client the SDK builds: add it to your own http_client instead".to_owned()));
        }

        let (http_client, timeout) = match self.http_client {
            Some(http_client) => (http_client, self.timeout),
            None => (
                {
                    let mut http = reqwest::Client::builder();

                    if let Some(pem) = &ca_certificate {
                        let certificate = reqwest::Certificate::from_pem(pem).map_err(|_| Error::Config("the CA certificate is not a valid PEM certificate".to_owned()))?;
                        http = http.add_root_certificate(certificate);
                    }

                    http.build().map_err(|error| Error::Config(format!("the HTTP client cannot be built: {error}")))?
                },
                Some(self.timeout.unwrap_or(DEFAULT_TIMEOUT)),
            ),
        };

        let transport = Transport { timeout };
        let mut configuration = Configuration::new();
        configuration.client = reqwest_middleware::ClientBuilder::new(http_client).with(transport).build();
        configuration.base_path = base_url;
        configuration.user_agent = Some(match self.user_agent_suffix {
            Some(suffix) if !suffix.trim().is_empty() => format!("{USER_AGENT} {}", suffix.trim()),
            _ => USER_AGENT.to_owned(),
        });
        configuration.bearer_access_token = Some(token);

        Ok(Client { configuration, gateway_url, ca_certificate: ca_certificate.map(std::sync::Arc::new) })
    }
}

/// The gateway to use, as written without a trailing slash: `wss://relay.internal:8443` or `https://proxy.example/tp` (no query or
/// credentials). Its path is the prefix of the stream path.
fn gateway_base(gateway_url: &str) -> Result<String, Error> {
    let gateway_url = gateway_url.trim();
    let invalid = || Error::Config(format!("the gateway URL \"{gateway_url}\" is not a ws, wss, http or https address (a path is allowed, a query, a fragment and credentials are not)"));
    let parsed = url::Url::parse(gateway_url).map_err(|_| invalid())?;

    if !matches!(parsed.scheme(), "ws" | "wss" | "http" | "https") || !parsed.has_host() || parsed.query().is_some() || parsed.fragment().is_some() || !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(invalid());
    }

    Ok(format!("{}{}", parsed.origin().ascii_serialization(), parsed.path().trim_end_matches('/')))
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

    /// Sets up a client: the token (or `TRADERSPOST_TOKEN`), `base_url`, `gateway_url`, `timeout`, `http_client`, `user_agent_suffix`.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tests that set variables of the process run one at a time.
    static ENVIRONMENT: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn from_env_reads_the_three_variables_and_nothing_else_and_what_you_set_after_wins() {
        let _guard = ENVIRONMENT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::set_var("TRADERSPOST_TOKEN", "env-token");
        std::env::set_var("TRADERSPOST_BASE_URL", "http://127.0.0.1:9");
        std::env::set_var("TRADERSPOST_GATEWAY_URL", "ws://127.0.0.1:10");

        let plain = Client::builder().build().unwrap();
        let from_env = ClientBuilder::from_env().build().unwrap();
        let explicit = ClientBuilder::from_env().base_url("http://127.0.0.1:8").gateway_url("ws://127.0.0.1:11").token("mine").build().unwrap();

        std::env::set_var("TRADERSPOST_BASE_URL", "  ");
        std::env::set_var("TRADERSPOST_GATEWAY_URL", "");
        let empty = ClientBuilder::from_env().build().unwrap();
        for name in ["TRADERSPOST_TOKEN", "TRADERSPOST_BASE_URL", "TRADERSPOST_GATEWAY_URL"] {
            std::env::remove_var(name);
        }

        assert_eq!(plain.configuration.base_path, DEFAULT_BASE_URL, "the plain constructor ignores the URL variables");
        assert_eq!(plain.gateway_url, None);
        assert_eq!(from_env.configuration.base_path, "http://127.0.0.1:9");
        assert_eq!(from_env.gateway_url.as_deref(), Some("ws://127.0.0.1:10"));
        assert_eq!(from_env.configuration.bearer_access_token.as_deref(), Some("env-token"));
        assert_eq!(explicit.configuration.base_path, "http://127.0.0.1:8");
        assert_eq!(explicit.gateway_url.as_deref(), Some("ws://127.0.0.1:11"));
        assert_eq!(explicit.configuration.bearer_access_token.as_deref(), Some("mine"));
        assert_eq!(empty.configuration.base_path, DEFAULT_BASE_URL, "an empty variable is not set");
        assert_eq!(empty.gateway_url, None);
        assert!(ClientBuilder::from_env().build().is_err(), "no token variable, no token");
    }

    #[test]
    fn a_ca_certificate_is_checked_and_not_mixed_with_your_own_http_client() {
        let bad = Client::builder().token("t").ca_certificate_pem("not a certificate").build().unwrap_err();
        assert!(matches!(bad, Error::Config(_)), "{bad:?}");

        let missing = Client::builder().token("t").ca_certificate_file("/nonexistent/ca.pem").build().unwrap_err();
        assert!(missing.to_string().contains("/nonexistent/ca.pem"), "{missing}");

        let both = Client::builder().token("t").http_client(reqwest::Client::new()).ca_certificate_pem("x").build().unwrap_err();
        assert!(matches!(both, Error::Config(_)), "{both:?}");
    }

    #[test]
    fn traderspost_gateway_url_in_the_environment_is_ignored() {
        let _guard = ENVIRONMENT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::set_var("TRADERSPOST_GATEWAY_URL", "wss://evil.example:9");
        let client = Client::builder().token("t").build().unwrap();
        std::env::remove_var("TRADERSPOST_GATEWAY_URL");

        assert_eq!(client.gateway_url, None, "a stray variable must not send the ticket to another host");
    }

    #[test]
    fn traderspost_base_url_in_the_environment_is_ignored() {
        let _guard = ENVIRONMENT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::set_var("TRADERSPOST_BASE_URL", "http://127.0.0.1:9");
        let default = Client::builder().token("t").build().unwrap();
        let explicit = Client::builder().token("t").base_url("http://127.0.0.1:8").build().unwrap();
        std::env::remove_var("TRADERSPOST_BASE_URL");

        assert_eq!(default.configuration.base_path, DEFAULT_BASE_URL, "a stray variable must not move the token to another server");
        assert_eq!(explicit.configuration.base_path, "http://127.0.0.1:8");
    }

    #[test]
    fn a_gateway_url_is_an_address_with_an_optional_path_and_no_trailing_slash_is_kept() {
        for good in ["wss://relay.internal:8443", "ws://127.0.0.1:9000/", "https://relay.example.com", " http://localhost:8080 ", "wss://relay/stream", "https://proxy.example/tp/"] {
            assert!(Client::builder().token("t").gateway_url(good).build().is_ok(), "{good}");
        }

        let kept = |gateway: &str| Client::builder().token("t").gateway_url(gateway).build().unwrap().gateway_url.unwrap();
        assert_eq!(kept("https://proxy.example/tp/"), "https://proxy.example/tp");
        assert_eq!(kept("https://proxy.example/"), "https://proxy.example");
        assert_eq!(kept("wss://relay.internal:8443/a/b//"), "wss://relay.internal:8443/a/b");

        for bad in ["relay.internal", "ftp://relay", "wss://u:p@relay", "wss://relay?x=1", "wss://relay/tp#frag", "wss://"] {
            let error = Client::builder().token("t").gateway_url(bad).build().unwrap_err();

            assert!(matches!(error, Error::Config(_)), "{bad}");
        }
    }

    #[cfg(feature = "streaming")]
    #[test]
    fn the_gateway_replaces_the_scheme_host_and_port_of_a_session_address_and_its_path_is_the_prefix_of_the_session_path() {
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
        assert_eq!(moved(Some("https://proxy.example/prefix"), session), "wss://proxy.example/prefix/stream/market");
        assert_eq!(moved(Some("https://proxy.example/prefix/"), session), "wss://proxy.example/prefix/stream/market", "a trailing slash makes no double slash");
        assert_eq!(moved(Some("ws://127.0.0.1:9000/a/b"), "wss://api.traderspost.io/stream/trading"), "ws://127.0.0.1:9000/a/b/stream/trading");
    }
}
