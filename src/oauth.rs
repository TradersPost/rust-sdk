//! Sign-in for an app that acts for other people (OAuth 2.1 authorization code with PKCE). Nothing here needs a token or a
//! [`Client`](crate::Client): build the authorization request, send the person to its `url`, read the redirect with
//! [`parse_callback`], trade the code for tokens with [`OAuth::exchange`], renew them with [`OAuth::refresh`], and give the
//! access token to [`ClientBuilder::token`](crate::ClientBuilder::token).
//!
//! ```no_run
//! # async fn run() -> Result<(), traderspost::oauth::Error> {
//! use traderspost::oauth::{parse_callback, OAuth, OAuthConfig, Scope};
//!
//! let oauth = OAuth::new(OAuthConfig::new("my-client-id"))?;
//! let request = oauth.new_authorization_request("https://app.example/callback", &Scope::defaults(), None, None)?;
//! // Keep `request.state` and `request.code_verifier` (a server-side session), send the person to `request.url`.
//! let code = parse_callback("https://app.example/callback?code=...", &request.state, "https://api.traderspost.io")?;
//! let tokens = oauth.exchange(&code, "https://app.example/callback", &request.code_verifier, None).await?;
//! let client = traderspost::Client::new(tokens.access_token.clone())?;
//! # let _ = client; Ok(()) }
//! ```
//!
//! The helpers send no bearer token and follow no redirect: a token request carries a secret and is never repeated at another
//! address. The client they build for themselves follows none; a client you give with [`OAuthConfig::http_client`] must be built
//! with `redirect(reqwest::redirect::Policy::none())`, otherwise a redirect may be followed by it.
//! A failure to reach the server is an [`Error::Client`] (a connection or timeout error of the SDK), never an [`OAuthError`].
//! Every address the helpers use is `https`, except `http` for `localhost`, `127.0.0.1` and `[::1]`; an address with user information,
//! a space, a control character or a backslash is refused.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::builder::{trusting, CaCertificate, DEFAULT_BASE_URL, DEFAULT_TIMEOUT, USER_AGENT};

/// The sign-in page of the production API.
pub const DEFAULT_AUTHORIZATION_URL: &str = "https://app.traderspost.io/oauth/authorize";

/// The most an OAuth endpoint's answer is read to: they are small, and a larger one is not one of theirs.
const BODY_LIMIT: usize = 1 << 20;

/// What the OAuth helpers can fail with: the standard's error ([`OAuthError`]), or the SDK's own error (an argument that is not
/// usable, a configuration that is wrong, a connection that failed, a timeout).
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// An endpoint refused the request, the person refused the approval, or the redirect is not the answer to this request.
    OAuth(OAuthError),
    /// The SDK's error: [`ErrorKind::InvalidArgument`](crate::ErrorKind), `Config`, `Connection`, `Timeout`, ...
    Client(crate::Error),
}

/// The result of every OAuth helper.
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// The standard's error, when that is what it is.
    pub fn oauth_error(&self) -> Option<&OAuthError> {
        match self {
            Error::OAuth(error) => Some(error),
            Error::Client(_) => None,
        }
    }

    /// The code of the [`OAuthError`], if it is one.
    pub fn code(&self) -> Option<&str> {
        self.oauth_error().map(|error| error.code.as_str())
    }

    /// The kind of the SDK's error, if it is one.
    pub fn kind(&self) -> Option<crate::ErrorKind> {
        match self {
            Error::OAuth(_) => None,
            Error::Client(error) => Some(error.kind()),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::OAuth(error) => error.fmt(f),
            Error::Client(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    /// The cause of the error inside: that error itself is what this one displays, so naming it would print it twice.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::OAuth(error) => std::error::Error::source(error),
            Error::Client(error) => std::error::Error::source(error),
        }
    }
}

impl From<OAuthError> for Error {
    fn from(error: OAuthError) -> Self {
        Error::OAuth(error)
    }
}

impl From<crate::Error> for Error {
    fn from(error: crate::Error) -> Self {
        Error::Client(error)
    }
}

fn invalid(message: &str) -> Error {
    Error::Client(crate::Error::InvalidArgument(message.to_owned()))
}

fn configuration(message: String) -> Error {
    Error::Client(crate::Error::Config(message))
}

/// The longest wait of one request: a timeout above it is cut to it.
const MAX_TIMEOUT: Duration = Duration::from_secs(3600);

/// Refuses an address that is not `https`, except `http` on the machine you are on (`localhost`, `127.0.0.1`, `[::1]`), and one with
/// user information, a space, a control character or a backslash (the text of an error never carries an address's user information).
fn require_https(what: &str, address: &str) -> Result<()> {
    let clean = !address.bytes().any(|byte| byte <= 0x20 || byte == 0x7f || byte == b'\\');
    let allowed = clean
        && match url::Url::parse(address) {
            Ok(parsed) if !parsed.username().is_empty() || parsed.password().is_some() => false,
            Ok(parsed) if parsed.scheme() == "https" => parsed.has_host(),
            Ok(parsed) if parsed.scheme() == "http" => is_loopback(&parsed),
            _ => false,
        };

    if allowed {
        Ok(())
    } else {
        Err(configuration(format!("the {what} must be an https address without user information, spaces or backslashes (http only for localhost, 127.0.0.1 and [::1])")))
    }
}

fn is_loopback(parsed: &url::Url) -> bool {
    match parsed.host() {
        Some(url::Host::Domain(domain)) => domain == "localhost",
        Some(url::Host::Ipv4(address)) => address == Ipv4Addr::LOCALHOST,
        Some(url::Host::Ipv6(address)) => address == Ipv6Addr::LOCALHOST,
        None => false,
    }
}

/// A permission an OAuth app asks for and a token carries.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum Scope {
    /// `read:account`
    ReadAccount,
    /// `read:trading`
    ReadTrading,
    /// `write:config`
    WriteConfig,
    /// `write:trading:paper`
    WriteTradingPaper,
    /// `write:trading:live`: trading with real money, asked for on purpose.
    WriteTradingLive,
    /// `stream:market`
    StreamMarket,
    /// `stream:trading`
    StreamTrading,
    /// A scope this version does not know (a server may add one); its text, as sent.
    Other(String),
}

impl Scope {
    /// The scopes to ask for when the app has no reason to ask for more: everything except trading with real money.
    pub fn defaults() -> Vec<Scope> {
        vec![Scope::ReadAccount, Scope::ReadTrading, Scope::WriteConfig, Scope::WriteTradingPaper, Scope::StreamMarket, Scope::StreamTrading]
    }

    /// The scope as the API writes it (`write:trading:paper`).
    pub fn as_str(&self) -> &str {
        match self {
            Scope::ReadAccount => "read:account",
            Scope::ReadTrading => "read:trading",
            Scope::WriteConfig => "write:config",
            Scope::WriteTradingPaper => "write:trading:paper",
            Scope::WriteTradingLive => "write:trading:live",
            Scope::StreamMarket => "stream:market",
            Scope::StreamTrading => "stream:trading",
            Scope::Other(text) => text,
        }
    }
}

impl FromStr for Scope {
    type Err = std::convert::Infallible;

    fn from_str(text: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match text {
            "read:account" => Scope::ReadAccount,
            "read:trading" => Scope::ReadTrading,
            "write:config" => Scope::WriteConfig,
            "write:trading:paper" => Scope::WriteTradingPaper,
            "write:trading:live" => Scope::WriteTradingLive,
            "stream:market" => Scope::StreamMarket,
            "stream:trading" => Scope::StreamTrading,
            other => Scope::Other(other.to_owned()),
        })
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

impl Serialize for Scope {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Scope {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;

        Ok(text.parse().unwrap_or_else(|never: std::convert::Infallible| match never {}))
    }
}

fn join_scopes(scopes: &[Scope]) -> String {
    scopes.iter().map(Scope::as_str).collect::<Vec<_>>().join(" ")
}

fn split_scopes(list: &str) -> Vec<Scope> {
    list.split_whitespace().map(|field| field.parse().unwrap_or_else(|never: std::convert::Infallible| match never {})).collect()
}

/// What the OAuth helpers answer when an endpoint refuses the request (RFC 6749 section 5.2: `code` is `invalid_grant`,
/// `invalid_client`, `invalid_scope`, `invalid_target`, `temporarily_unavailable`, ...), when the person refused the approval
/// (`access_denied` on the redirect), or when the redirect is not the answer to this request ([`OAuthError::STATE_MISMATCH`],
/// [`OAuthError::ISSUER_MISMATCH`]). A failure to reach the server is not one: it is an [`Error::Client`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OAuthError {
    /// The `error` of the answer.
    pub code: String,
    /// The `error_description`, for a person to read.
    pub description: String,
    /// The HTTP status of the answer, 0 for an error found on a redirect.
    pub status: u16,
    /// How long the server asked to wait (the 429 of the token endpoint).
    pub retry_after: Option<Duration>,
    /// The `WWW-Authenticate` header of the answer, which names the scheme a client must authenticate with.
    pub challenge: Option<String>,
}

impl OAuthError {
    /// The code for a redirect whose state is not the one of the authorization request: it belongs to another sign-in, so its code is
    /// not used.
    pub const STATE_MISMATCH: &'static str = "state_mismatch";
    /// The code for a redirect from another authorization server than the one asked (RFC 9207), or with no issuer.
    pub const ISSUER_MISMATCH: &'static str = "issuer_mismatch";
    /// The code for a redirect that carries neither a code nor an error.
    pub const MISSING_CODE: &'static str = "missing_code";
    /// The code for an answer of an OAuth endpoint that is not the JSON the standard describes.
    pub const BAD_RESPONSE: &'static str = "bad_response";

    fn local(code: &str, description: impl Into<String>) -> OAuthError {
        OAuthError { code: code.to_owned(), description: description.into(), status: 0, retry_after: None, challenge: None }
    }
}

impl fmt::Display for OAuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "traderspost: oauth {}", self.code)?;

        if !self.description.is_empty() {
            write!(f, ": {}", self.description)?;
        }

        if self.status != 0 {
            write!(f, " (HTTP {})", self.status)?;
        }

        Ok(())
    }
}

impl std::error::Error for OAuthError {}

/// How a confidential app proves itself at the token endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum ClientAuthMethod {
    /// A public app: it sends only its client id and relies on PKCE.
    None,
    /// `client_secret_post`: client_id and client_secret in the body of the token request.
    ClientSecretPost,
    /// `client_secret_basic`: HTTP Basic, the form-encoded id and secret joined by a colon, in Base64.
    ClientSecretBasic,
}

impl ClientAuthMethod {
    /// The name of the method in the standards (`none`, `client_secret_post`, `client_secret_basic`).
    pub fn as_str(&self) -> &'static str {
        match self {
            ClientAuthMethod::None => "none",
            ClientAuthMethod::ClientSecretPost => "client_secret_post",
            ClientAuthMethod::ClientSecretBasic => "client_secret_basic",
        }
    }
}

impl fmt::Display for ClientAuthMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

impl FromStr for ClientAuthMethod {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        match text {
            "none" => Ok(ClientAuthMethod::None),
            "client_secret_post" => Ok(ClientAuthMethod::ClientSecretPost),
            "client_secret_basic" => Ok(ClientAuthMethod::ClientSecretBasic),
            other => Err(configuration(format!("unknown client authentication method {other}"))),
        }
    }
}

/// The app and the server the OAuth helpers talk for. The secret is not shown by `Debug`.
#[derive(Clone)]
pub struct OAuthConfig {
    base_url: String,
    client_id: String,
    client_secret: Option<String>,
    client_auth: Option<ClientAuthMethod>,
    http_client: Option<reqwest::Client>,
    timeout: Option<Duration>,
    authorization_endpoint: Option<String>,
    token_endpoint: Option<String>,
    registration_endpoint: Option<String>,
    ca_certificate: Option<CaCertificate>,
}

impl fmt::Debug for OAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthConfig")
            .field("base_url", &self.base_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret.as_ref().map(|_| "<hidden>"))
            .field("client_auth", &self.client_auth)
            .field("authorization_endpoint", &self.authorization_endpoint)
            .field("token_endpoint", &self.token_endpoint)
            .field("registration_endpoint", &self.registration_endpoint)
            .finish_non_exhaustive()
    }
}

impl OAuthConfig {
    /// The configuration of an app: a registered id, or the https address of its client metadata document. An app that is only
    /// about to register ([`OAuth::register`]) has no id yet: pass an empty one.
    pub fn new(client_id: impl Into<String>) -> Self {
        OAuthConfig {
            base_url: DEFAULT_BASE_URL.to_owned(),
            client_id: client_id.into(),
            client_secret: None,
            client_auth: None,
            http_client: None,
            timeout: None,
            authorization_endpoint: None,
            token_endpoint: None,
            registration_endpoint: None,
            ca_certificate: None,
        }
    }

    /// The API address (the production one by default). The token and registration endpoints are found under it unless named.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    /// The secret of a confidential app. Keep it out of source control.
    pub fn client_secret(mut self, client_secret: impl Into<String>) -> Self {
        self.client_secret = Some(client_secret.into());
        self
    }

    /// How the secret is sent. The default is [`ClientAuthMethod::ClientSecretPost`] when there is a secret, else
    /// [`ClientAuthMethod::None`].
    pub fn client_auth(mut self, method: ClientAuthMethod) -> Self {
        self.client_auth = Some(method);
        self
    }

    /// Sends the requests with this client (its proxy, TLS roots, pool). Build it with
    /// `redirect(reqwest::redirect::Policy::none())`: a token request is never to be repeated at another address, since it carries a
    /// secret. Its own timeout stays unless [`OAuthConfig::timeout`] is set. Without it the helpers build a client with the
    /// timeout of the API client that follows no redirect.
    pub fn http_client(mut self, http_client: reqwest::Client) -> Self {
        self.http_client = Some(http_client);
        self
    }

    /// Trusts this certificate authority (PEM) as well as the system's, as
    /// [`ClientBuilder::ca_certificate_pem`](crate::ClientBuilder::ca_certificate_pem) does. Only the client the helpers build takes
    /// it: with [`OAuthConfig::http_client`] add the certificate to your own client, and [`OAuth::new`] refuses both.
    pub fn ca_certificate_pem(mut self, pem: impl AsRef<[u8]>) -> Self {
        self.ca_certificate = Some(CaCertificate::Pem(pem.as_ref().to_vec()));
        self
    }

    /// Like [`OAuthConfig::ca_certificate_pem`], reading the PEM file when [`OAuth::new`] runs.
    pub fn ca_certificate_file(mut self, path: impl AsRef<std::path::Path>) -> Self {
        self.ca_certificate = Some(CaCertificate::File(path.as_ref().to_path_buf()));
        self
    }

    /// How long one request may take, from sending to the whole answer: [`DEFAULT_TIMEOUT`] when it is not set and the helpers build
    /// the client. It must be longer than zero ([`OAuth::new`] refuses zero) and is cut to one hour.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The sign-in page, when it is not the production one.
    pub fn authorization_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.authorization_endpoint = Some(endpoint.into());
        self
    }

    /// The token endpoint, when it is not `<base url>/oauth/token`.
    pub fn token_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.token_endpoint = Some(endpoint.into());
        self
    }

    /// The registration endpoint, when it is not `<base url>/oauth/register`.
    pub fn registration_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.registration_endpoint = Some(endpoint.into());
        self
    }

    /// The configuration with the endpoints the server announced (see [`OAuth::discover`]).
    pub fn with_metadata(mut self, metadata: &OAuthMetadata) -> Self {
        // A blank field of the document leaves the endpoint you named as it is.
        for (endpoint, announced) in [
            (&mut self.authorization_endpoint, &metadata.authorization_endpoint),
            (&mut self.token_endpoint, &metadata.token_endpoint),
            (&mut self.registration_endpoint, &metadata.registration_endpoint),
        ] {
            if !announced.trim().is_empty() {
                *endpoint = Some(announced.clone());
            }
        }

        self
    }
}

/// The sign-in of an app that acts for other people: it builds the authorization request, reads the redirect, trades the code for
/// tokens and renews them. It needs no token and no `Client`. It is cheap to clone and safe to share between tasks.
#[derive(Clone)]
pub struct OAuth {
    config: OAuthConfig,
    method: ClientAuthMethod,
    http: reqwest::Client,
}

impl fmt::Debug for OAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuth").field("config", &self.config).finish_non_exhaustive()
    }
}

impl OAuth {
    /// Makes the helpers for an app.
    ///
    /// # Errors
    ///
    /// [`crate::Error::Config`] (inside [`Error::Client`]) for a base URL, sign-in page or endpoint that is not `https` (`http` is
    /// accepted for `localhost`, `127.0.0.1` and `[::1]`) or has user information, a space, a control character or a backslash, for a
    /// timeout of zero (a longer one than an hour is cut to an hour), or a secret method without a secret.
    pub fn new(mut config: OAuthConfig) -> Result<OAuth> {
        config.base_url = config.base_url.trim_end_matches('/').to_owned();

        require_https("base URL of the OAuth helpers", &config.base_url)?;

        // Paths are added to it, and it is the issuer: a query or a fragment would swallow them.
        if config.base_url.contains(['?', '#']) {
            return Err(configuration("the base URL of the OAuth helpers must not have a query or a fragment".to_owned()));
        }

        for (what, endpoint) in [
            ("sign-in page", &config.authorization_endpoint),
            ("token endpoint", &config.token_endpoint),
            ("registration endpoint", &config.registration_endpoint),
        ] {
            if let Some(endpoint) = endpoint.as_deref() {
                require_https(what, endpoint)?;
            }
        }

        if config.timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(configuration("the timeout must be longer than zero".to_owned()));
        }

        config.timeout = config.timeout.map(|timeout| timeout.min(MAX_TIMEOUT));

        let has_secret = config.client_secret.as_deref().is_some_and(|secret| !secret.is_empty());
        let method = config.client_auth.unwrap_or(if has_secret { ClientAuthMethod::ClientSecretPost } else { ClientAuthMethod::None });

        if method != ClientAuthMethod::None && !has_secret {
            return Err(configuration(format!("the client authentication method {method} needs a client secret")));
        }

        if config.ca_certificate.is_some() && config.http_client.is_some() {
            return Err(configuration("a CA certificate is for the HTTP client the helpers build: add it to your own http_client instead".to_owned()));
        }

        let http = match config.http_client.clone() {
            Some(http) => http,
            None => {
                let mut http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).timeout(config.timeout.unwrap_or(DEFAULT_TIMEOUT));

                if let Some(ca_certificate) = config.ca_certificate.clone() {
                    http = trusting(http, &ca_certificate.pem()?)?;
                }

                http.build().map_err(|error| configuration(format!("the HTTP client cannot be built: {error}")))?
            }
        };

        Ok(OAuth { config, method, http })
    }

    /// Reads the authorization server's description from the API host (`/.well-known/oauth-authorization-server`). The document must
    /// name as its `issuer` exactly the base URL it was read from (RFC 8414; the base URL without its trailing slashes, which `OAuth::new`
    /// drops, so give the address the server names as its issuer), otherwise it is a [`OAuthError::BAD_RESPONSE`].
    pub async fn discover(&self) -> Result<OAuthMetadata> {
        let url = format!("{}/.well-known/oauth-authorization-server", self.config.base_url);
        let metadata: OAuthMetadata = self.send(&url, self.http.get(&url)).await?;

        if metadata.issuer.is_empty() || metadata.issuer != self.config.base_url {
            let description = if metadata.issuer.is_empty() { "the server's description has no issuer".to_owned() } else { format!("the server's description names another issuer than {} (it must be exactly that address)", self.config.base_url) };

            return Err(OAuthError { status: 200, ..OAuthError::local(OAuthError::BAD_RESPONSE, description) }.into());
        }

        Ok(metadata)
    }

    /// Reads the API's description as a resource (`/.well-known/oauth-protected-resource`).
    pub async fn protected_resource(&self) -> Result<ProtectedResourceMetadata> {
        self.protected_resource_at(&format!("{}/.well-known/oauth-protected-resource", self.config.base_url)).await
    }

    /// Reads it from the address a 401 named (see [`resource_metadata_url`]); it must be `https` like every address, otherwise it is an [`crate::Error::InvalidArgument`].
    pub async fn protected_resource_at(&self, metadata_url: &str) -> Result<ProtectedResourceMetadata> {
        require_https("protected resource metadata address", metadata_url).map_err(|_| invalid("the protected resource metadata address must be an https address without user information, spaces or backslashes (http only for localhost, 127.0.0.1 and [::1])"))?;

        self.send(metadata_url, self.http.get(metadata_url)).await
    }

    /// Makes an app (`POST /oauth/register`), with no login and no review. `name` is shown on the approval screen (up to 100
    /// characters; empty for none), `redirect_uris` are 1 to 20 addresses (https, http on a loopback host, or a private-use scheme
    /// such as `com.example.app:/oauth2redirect`), `client_auth` is [`ClientAuthMethod::None`] (a public app that uses PKCE) or
    /// [`ClientAuthMethod::ClientSecretPost`] (a confidential app that gets a secret, once, in the answer).
    pub async fn register(&self, name: &str, redirect_uris: &[&str], client_auth: ClientAuthMethod) -> Result<RegisteredClient> {
        if redirect_uris.is_empty() {
            return Err(invalid("an app needs at least one redirect URI"));
        }

        if client_auth == ClientAuthMethod::ClientSecretBasic {
            return Err(invalid("an app registers with the client authentication method none or client_secret_post"));
        }

        let mut payload = serde_json::json!({ "redirect_uris": redirect_uris, "token_endpoint_auth_method": client_auth.as_str() });

        if !name.is_empty() {
            payload["client_name"] = serde_json::Value::String(name.to_owned());
        }

        let endpoint = self.config.registration_endpoint.clone().unwrap_or_else(|| format!("{}/oauth/register", self.config.base_url));
        let registered: RegisteredClient = self.send(&endpoint, self.http.post(&endpoint).json(&payload)).await?;

        if registered.client_id.is_empty() {
            return Err(OAuthError::local(OAuthError::BAD_RESPONSE, "the registration answer has no client_id").into());
        }

        Ok(registered)
    }

    /// Builds the authorization request with S256 PKCE and a state. It sends nothing. `scopes` empty asks for the read scopes only
    /// (the `scope` parameter is left out); `state` of `None` makes a random one (the better choice); `resource` (RFC 8707) is the API
    /// address, which the server accepts with or without a trailing slash; leave it out unless a server asks. The authorization endpoint
    /// is the production page unless the configuration names another ([`OAuthConfig::with_metadata`]).
    ///
    /// # Errors
    ///
    /// [`crate::Error::InvalidArgument`] (inside [`Error::Client`]) without a client id or redirect URI, or for another server than
    /// the production one whose sign-in page is not known.
    pub fn new_authorization_request(&self, redirect_uri: &str, scopes: &[Scope], state: Option<&str>, resource: Option<&str>) -> Result<AuthorizationRequest> {
        if self.config.client_id.is_empty() {
            return Err(invalid("an authorization request needs the client id of the app"));
        }

        if redirect_uri.is_empty() {
            return Err(invalid("an authorization request needs a redirect URI"));
        }

        let endpoint = match self.config.authorization_endpoint.clone() {
            Some(endpoint) => endpoint,
            None if self.config.base_url == DEFAULT_BASE_URL => DEFAULT_AUTHORIZATION_URL.to_owned(),
            None => return Err(invalid("another server than the production one says where its sign-in page is: use discover() and OAuthConfig::with_metadata")),
        };

        let verifier = new_code_verifier()?;
        let state = match state.filter(|state| !state.is_empty()) {
            Some(state) => state.to_owned(),
            None => random_token(24)?,
        };

        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.config.client_id)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("state", &state)
            .append_pair("code_challenge", &code_challenge(&verifier))
            .append_pair("code_challenge_method", "S256");

        if !scopes.is_empty() {
            query.append_pair("scope", &join_scopes(scopes));
        }

        if let Some(resource) = resource.filter(|resource| !resource.is_empty()) {
            query.append_pair("resource", resource);
        }

        let separator = if endpoint.contains('?') { '&' } else { '?' };

        Ok(AuthorizationRequest { url: format!("{endpoint}{separator}{}", query.finish()), state, code_verifier: verifier })
    }

    /// Trades the code for tokens. `redirect_uri` is the one of the authorization request, exactly; `code_verifier` is the one of
    /// the [`AuthorizationRequest`]. A code works once: using it again is an `invalid_grant` that also revokes what it issued.
    ///
    /// After a call that got no answer (dropped, a timeout, a lost connection) or an unusable one, count the code as spent: never send
    /// it again; sign in again.
    pub async fn exchange(&self, code: &str, redirect_uri: &str, code_verifier: &str, resource: Option<&str>) -> Result<TokenSet> {
        if code.is_empty() || redirect_uri.is_empty() {
            return Err(invalid("an exchange needs the code and the redirect URI"));
        }

        if !is_code_verifier(code_verifier) {
            return Err(invalid("the code verifier must be 43 to 128 characters of A-Z a-z 0-9 - . _ ~"));
        }

        let mut form = vec![("grant_type", "authorization_code"), ("code", code), ("redirect_uri", redirect_uri), ("code_verifier", code_verifier)];

        if let Some(resource) = resource.filter(|resource| !resource.is_empty()) {
            form.push(("resource", resource));
        }

        self.token(form, None).await
    }

    /// Renews the access token. The refresh token rotates: store the one in the result. A server that answers none keeps the old
    /// one valid, so the result carries it. `scopes` asks for fewer scopes than the grant has (a scope the grant never had is an
    /// `invalid_scope`); empty keeps them all.
    ///
    /// After a call that got no answer (dropped, a timeout, a lost connection) or an unusable one, count the refresh token as spent:
    /// never send it again, which revokes the grant; sign in again. So do not let it end with one caller's request: run it in a task
    /// of its own (`tokio::spawn`).
    pub async fn refresh(&self, refresh_token: &str, scopes: &[Scope], resource: Option<&str>) -> Result<TokenSet> {
        if refresh_token.is_empty() {
            return Err(invalid("a refresh needs the refresh token"));
        }

        let joined = join_scopes(scopes);
        let mut form = vec![("grant_type", "refresh_token"), ("refresh_token", refresh_token)];

        if !scopes.is_empty() {
            form.push(("scope", &joined));
        }

        if let Some(resource) = resource.filter(|resource| !resource.is_empty()) {
            form.push(("resource", resource));
        }

        self.token(form, Some(refresh_token)).await
    }

    async fn token(&self, mut form: Vec<(&str, &str)>, previous_refresh: Option<&str>) -> Result<TokenSet> {
        let endpoint = self.config.token_endpoint.clone().unwrap_or_else(|| format!("{}/oauth/token", self.config.base_url));
        let secret = self.config.client_secret.as_deref().unwrap_or_default();
        let mut request = self.http.post(&endpoint);

        match self.method {
            ClientAuthMethod::ClientSecretBasic => {
                // The id is in the Basic header, and Basic and a secret in the body are never both.
                let credentials = format!("{}:{}", form_escape(&self.config.client_id), form_escape(secret));
                request = request.header(reqwest::header::AUTHORIZATION, format!("Basic {}", base64(credentials.as_bytes(), BASE64_STANDARD, true)));
            }
            ClientAuthMethod::ClientSecretPost => {
                form.push(("client_id", &self.config.client_id));
                form.push(("client_secret", secret));
            }
            ClientAuthMethod::None => form.push(("client_id", &self.config.client_id)),
        }

        let body = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(form).finish();
        let request = request.header(reqwest::header::CONTENT_TYPE, "application/x-www-form-urlencoded").body(body);

        let answer: serde_json::Value = self.send(&endpoint, request).await?;
        let refusal = |description: &str| Error::from(OAuthError { status: 200, ..OAuthError::local(OAuthError::BAD_RESPONSE, description) });
        let text = |name: &str| answer.get(name).and_then(serde_json::Value::as_str).filter(|text| !text.is_empty());

        // Only the access token is mandatory: the code is spent once the answer is here, so a quirk of another field loses nothing.
        let Some(access_token) = text("access_token") else {
            return Err(refusal("the token answer has no access_token"));
        };

        if text("token_type").is_some_and(|token_type| !token_type.eq_ignore_ascii_case("bearer")) {
            return Err(refusal("the token answer is not for a bearer token, the only kind this SDK handles"));
        }

        Ok(TokenSet {
            access_token: access_token.to_owned(),
            token_type: text("token_type").unwrap_or("Bearer").to_owned(),
            refresh_token: text("refresh_token").or(previous_refresh).map(str::to_owned),
            scopes: split_scopes(answer.get("scope").and_then(serde_json::Value::as_str).unwrap_or_default()),
            expires_at: lifetime(answer.get("expires_in")).map(|lifetime| SystemTime::now() + lifetime),
        })
    }

    /// Sends the request without a bearer token, follows no redirect, and reads an answer of 2xx as JSON and any other as an
    /// [`OAuthError`].
    async fn send<T: DeserializeOwned>(&self, target: &str, request: reqwest::RequestBuilder) -> Result<T> {
        let host = url::Url::parse(target)
            .ok()
            .and_then(|parsed| parsed.host_str().map(|host| parsed.port().map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"))))
            .unwrap_or_default();
        let mut request = request.header(reqwest::header::ACCEPT, "application/json").header(reqwest::header::USER_AGENT, USER_AGENT);

        if self.config.http_client.is_some() {
            if let Some(timeout) = self.config.timeout {
                request = request.timeout(timeout);
            }
        }

        let mut response = request.send().await.map_err(transport)?;
        let status = response.status().as_u16();
        let header = |name: reqwest::header::HeaderName| response.headers().get(name).and_then(|value| value.to_str().ok()).map(str::to_owned);
        let retry_after = header(reqwest::header::RETRY_AFTER).as_deref().and_then(crate::error::parse_retry_after);
        let challenge = header(reqwest::header::WWW_AUTHENTICATE);

        let mut body: Vec<u8> = Vec::new();

        loop {
            let chunk = match response.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                // The whole JSON is there: tokens that were rotated are not lost for the end of the connection after them.
                Err(_) if status < 300 && serde_json::from_slice::<serde_json::Value>(&body).is_ok_and(|answer| answer.is_object()) => break,
                Err(error) => return Err(transport(error)),
            };

            if body.len() + chunk.len() > BODY_LIMIT {
                return Err(OAuthError { status, ..OAuthError::local(OAuthError::BAD_RESPONSE, format!("the answer of {host} is larger than 1 MiB")) }.into());
            }

            body.extend_from_slice(&chunk);
        }

        if status >= 300 {
            let mut refusal = OAuthError { code: String::new(), description: String::new(), status, retry_after, challenge };

            match serde_json::from_slice::<serde_json::Value>(&body) {
                Ok(parsed) if parsed.get("error").and_then(serde_json::Value::as_str).is_some_and(|code| !code.is_empty()) => {
                    let text = |name: &str| parsed.get(name).and_then(serde_json::Value::as_str).unwrap_or_default().to_owned();
                    refusal.code = text("error");
                    refusal.description = text("error_description");
                }
                _ => {
                    refusal.code = OAuthError::BAD_RESPONSE.to_owned();
                    refusal.description = format!("{host} answered {status} with no OAuth error");
                }
            }

            return Err(refusal.into());
        }

        serde_json::from_slice(&body).map_err(|error| OAuthError { status, ..OAuthError::local(OAuthError::BAD_RESPONSE, format!("the answer of {host} is not the JSON expected (line {}, column {})", error.line(), error.column())) }.into())
    }
}

/// How long an access token lives, from `expires_in`: an integer, a float or a numeric string. Zero or a negative number is a token
/// that is already over (a lifetime of zero); anything else that is not a number, or NaN, is no expiry; a huge one is cut to ten years.
fn lifetime(expires_in: Option<&serde_json::Value>) -> Option<Duration> {
    let seconds = match expires_in? {
        serde_json::Value::Number(number) => number.as_f64()?,
        serde_json::Value::String(text) => text.trim().parse::<f64>().ok()?,
        _ => return None,
    };

    (!seconds.is_nan()).then(|| Duration::from_secs_f64(seconds.clamp(0.0, crate::error::MAX_WAIT_SECONDS)))
}

fn transport(error: reqwest::Error) -> Error {
    Error::Client(crate::Error::from_transport(error, crate::transport::Advice { retryable: false, outcome_unknown: false }, None))
}

/// Reads a field of an answer as the type it should be, and as absent when it is another one: a quirk of a secondary field never
/// fails the whole answer (a registration carries a secret that is shown once).
fn lenient<'de, D: Deserializer<'de>, T: DeserializeOwned + Default>(deserializer: D) -> std::result::Result<T, D::Error> {
    Ok(serde_json::from_value(serde_json::Value::deserialize(deserializer)?).unwrap_or_default())
}

/// What the authorization server says about itself (RFC 8414).
#[derive(Clone, Debug, Default, Deserialize)]
#[non_exhaustive]
pub struct OAuthMetadata {
    /// The issuer: the `iss` a redirect must carry, for [`parse_callback`].
    #[serde(default, deserialize_with = "lenient")]
    pub issuer: String,
    /// The sign-in page.
    #[serde(default, deserialize_with = "lenient")]
    pub authorization_endpoint: String,
    /// The token endpoint.
    #[serde(default, deserialize_with = "lenient")]
    pub token_endpoint: String,
    /// The registration endpoint.
    #[serde(default, deserialize_with = "lenient")]
    pub registration_endpoint: String,
    /// The scopes the server knows.
    #[serde(default, deserialize_with = "lenient")]
    pub scopes_supported: Vec<Scope>,
    /// `code`.
    #[serde(default, deserialize_with = "lenient")]
    pub response_types_supported: Vec<String>,
    /// `authorization_code`, `refresh_token`.
    #[serde(default, deserialize_with = "lenient")]
    pub grant_types_supported: Vec<String>,
    /// `S256`.
    #[serde(default, deserialize_with = "lenient")]
    pub code_challenge_methods_supported: Vec<String>,
    /// The methods of [`ClientAuthMethod`] the token endpoint takes.
    #[serde(default, deserialize_with = "lenient")]
    pub token_endpoint_auth_methods_supported: Vec<String>,
    /// True when a redirect carries the `iss` parameter (RFC 9207).
    #[serde(default, deserialize_with = "lenient")]
    pub authorization_response_iss_parameter_supported: bool,
    /// True when an https address can be a client id, with no registration ([`ClientMetadataDocument`]).
    #[serde(default, deserialize_with = "lenient")]
    pub client_id_metadata_document_supported: bool,
}

/// What the API says about itself as a resource (RFC 9728): which authorization servers issue its tokens.
#[derive(Clone, Debug, Default, Deserialize)]
#[non_exhaustive]
pub struct ProtectedResourceMetadata {
    /// The API address.
    #[serde(default, deserialize_with = "lenient")]
    pub resource: String,
    /// The issuers of its tokens.
    #[serde(default, deserialize_with = "lenient")]
    pub authorization_servers: Vec<String>,
    /// The scopes the API knows.
    #[serde(default, deserialize_with = "lenient")]
    pub scopes_supported: Vec<Scope>,
    /// `header`.
    #[serde(default, deserialize_with = "lenient")]
    pub bearer_methods_supported: Vec<String>,
}

/// The `resource_metadata` of the `WWW-Authenticate` header of a 401 or 403 (RFC 9728), where a client that knows only the API finds
/// its authorization server; `None` when the header does not carry one. [`ApiError::headers`](crate::ApiError) has the header of a
/// call that failed.
pub fn resource_metadata_url(www_authenticate: &str) -> Option<String> {
    let lower = www_authenticate.to_ascii_lowercase();
    let mut from = 0;

    while let Some(found) = lower[from..].find("resource_metadata=\"") {
        let start = from + found + "resource_metadata=\"".len();
        let end = www_authenticate[start..].find('"')?;

        if end > 0 {
            return Some(www_authenticate[start..start + end].to_owned());
        }

        from = start;
    }

    None
}

/// The app the server made. The secret is in the answer once; `Debug` does not show it.
#[derive(Clone, Deserialize)]
#[non_exhaustive]
pub struct RegisteredClient {
    /// The client id.
    #[serde(default, deserialize_with = "lenient")]
    pub client_id: String,
    /// The secret of a confidential app: keep it, it is not shown again.
    #[serde(default, deserialize_with = "lenient")]
    pub client_secret: Option<String>,
    /// When the id was made, in Unix seconds.
    #[serde(default, deserialize_with = "lenient")]
    pub client_id_issued_at: i64,
    /// When the secret stops working, in Unix seconds; 0 never.
    #[serde(default, deserialize_with = "lenient")]
    pub client_secret_expires_at: i64,
    /// The name shown on the approval screen.
    #[serde(default, deserialize_with = "lenient")]
    pub client_name: String,
    /// The redirect URIs.
    #[serde(default, deserialize_with = "lenient")]
    pub redirect_uris: Vec<String>,
    /// The grant types.
    #[serde(default, deserialize_with = "lenient")]
    pub grant_types: Vec<String>,
    /// The response types.
    #[serde(default, deserialize_with = "lenient")]
    pub response_types: Vec<String>,
    /// `none` or `client_secret_post`.
    #[serde(default, deserialize_with = "lenient")]
    pub token_endpoint_auth_method: String,
}

impl RegisteredClient {
    /// A registered app rebuilt from what you stored: its id and, for a confidential app, its secret.
    pub fn new(client_id: impl Into<String>, client_secret: Option<String>) -> Self {
        RegisteredClient {
            client_id: client_id.into(),
            client_secret,
            client_id_issued_at: 0,
            client_secret_expires_at: 0,
            client_name: String::new(),
            redirect_uris: Vec::new(),
            grant_types: Vec::new(),
            response_types: Vec::new(),
            token_endpoint_auth_method: String::new(),
        }
    }
}

impl fmt::Debug for RegisteredClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredClient").field("client_id", &self.client_id).field("client_name", &self.client_name).finish_non_exhaustive()
    }
}

/// The JSON an app hosts at its own https address to use that address as its client id, with no registration
/// (`client_id_metadata_document_supported`). The server fetches it when someone first approves the app. It is always a public app.
#[derive(Clone, Debug, Default)]
pub struct ClientMetadataDocument {
    /// The address the document is served from: https, with a path and no fragment.
    pub client_id: String,
    /// Shown on the approval screen.
    pub client_name: String,
    /// 1 to 20 redirect URIs.
    pub redirect_uris: Vec<String>,
    /// Optional: the app's home page.
    pub client_uri: Option<String>,
    /// Optional: the app's logo.
    pub logo_uri: Option<String>,
}

impl ClientMetadataDocument {
    /// Validates the document and writes it with the fixed fields a public app has (`token_endpoint_auth_method` none, the
    /// `authorization_code` and `refresh_token` grants, the `code` response type).
    pub fn to_json(&self) -> Result<String> {
        if !is_document_uri(&self.client_id) {
            return Err(invalid("the client id of a client metadata document is the https address it is served from: at most 100 characters, a path, no query, fragment, user information or dot segment"));
        }

        if self.client_name.trim().is_empty() || self.client_name.len() > 100 {
            return Err(invalid("a client metadata document needs a client_name of at most 100 characters"));
        }

        if self.redirect_uris.is_empty() || self.redirect_uris.len() > 20 {
            return Err(invalid("a client metadata document needs 1 to 20 redirect_uris"));
        }

        if !self.redirect_uris.iter().all(|uri| is_redirect_uri(uri)) {
            return Err(invalid("a redirect URI is https, http on a loopback host, or a private-use scheme such as com.example.app:/oauth2redirect, with no user information or fragment"));
        }

        let mut document = serde_json::json!({
            "client_id": self.client_id,
            "client_name": self.client_name,
            "redirect_uris": self.redirect_uris,
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "token_endpoint_auth_method": ClientAuthMethod::None.as_str(),
        });

        if let Some(uri) = self.client_uri.as_ref().filter(|uri| !uri.is_empty()) {
            document["client_uri"] = serde_json::Value::String(uri.clone());
        }

        if let Some(uri) = self.logo_uri.as_ref().filter(|uri| !uri.is_empty()) {
            document["logo_uri"] = serde_json::Value::String(uri.clone());
        }

        serde_json::to_string(&document).map_err(|error| Error::Client(crate::Error::InvalidArgument(error.to_string())))
    }
}

/// The rule of the server for the address of a client metadata document (`ClientMetadata::assertDocumentUri`).
fn is_document_uri(address: &str) -> bool {
    if address.len() > 100 || address.bytes().any(|byte| byte <= 0x20 || byte == 0x7f || byte == b'\\' || byte == b'?' || byte == b'#') {
        return false;
    }

    let Ok(parsed) = url::Url::parse(address) else { return false };
    let authority_and_path = address.split_once("://").map_or("", |(_, rest)| rest);
    let path = authority_and_path.find('/').map_or("", |at| &authority_and_path[at..]);

    parsed.scheme() == "https"
        && parsed.has_host()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && !authority_and_path.split('/').next().unwrap_or_default().contains('@')
        && !path.is_empty()
        && path.split('/').all(|segment| !matches!(segment.to_ascii_lowercase().as_str(), "." | ".." | "%2e" | "%2e%2e" | ".%2e" | "%2e."))
}

/// The rule of the server for a redirect URI (`RedirectUriPolicy`): https, http on a loopback host, or a private-use scheme (a
/// reverse domain name, with or without a host), never a scheme the browser handles itself, and no user information or fragment.
fn is_redirect_uri(address: &str) -> bool {
    const BROWSER_SCHEMES: [&str; 10] = ["javascript", "vbscript", "data", "blob", "file", "filesystem", "about", "ftp", "ws", "wss"];

    if address.len() > 2048 || address.bytes().any(|byte| byte <= 0x20 || byte == 0x7f || byte == b'\\') {
        return false;
    }

    let Ok(parsed) = url::Url::parse(address) else { return false };

    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.fragment().is_some() || address.contains('#') {
        return false;
    }

    let scheme = parsed.scheme();

    match parsed.host_str().filter(|host| !host.is_empty()) {
        Some(_) => match scheme {
            "http" => is_loopback(&parsed),
            other => !BROWSER_SCHEMES.contains(&other),
        },
        None => !matches!(scheme, "http" | "https") && !BROWSER_SCHEMES.contains(&scheme) && scheme.contains('.') && !parsed.path().is_empty(),
    }
}

/// The sign-in page to send the person to, and what to keep until they come back. Keep `code_verifier` and `state` where the redirect
/// can find them (a session on the server, never the browser's address).
#[derive(Clone)]
#[non_exhaustive]
pub struct AuthorizationRequest {
    /// The page to send the person to.
    pub url: String,
    /// To be compared with the `state` of the redirect ([`parse_callback`] does).
    pub state: String,
    /// The secret half of the PKCE pair; [`OAuth::exchange`] sends it. `Debug` does not show it.
    pub code_verifier: String,
}

impl AuthorizationRequest {
    /// An authorization request rebuilt from what you stored in the person's session.
    pub fn new(url: impl Into<String>, state: impl Into<String>, code_verifier: impl Into<String>) -> Self {
        AuthorizationRequest { url: url.into(), state: state.into(), code_verifier: code_verifier.into() }
    }
}

impl fmt::Debug for AuthorizationRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthorizationRequest").field("url", &self.url).finish_non_exhaustive()
    }
}

/// A random PKCE code verifier (RFC 7636): 43 characters of the unreserved set, from 32 random bytes of the operating system.
pub fn new_code_verifier() -> Result<String> {
    random_token(32)
}

/// The S256 challenge of a verifier: the Base64 URL encoding, without padding, of its SHA-256.
pub fn code_challenge(verifier: &str) -> String {
    base64(&Sha256::digest(verifier.as_bytes()), BASE64_URL, false)
}

fn random_token(bytes: usize) -> Result<String> {
    let mut raw = vec![0u8; bytes];
    getrandom::fill(&mut raw).map_err(|_| configuration("no secure random numbers are available".to_owned()))?;

    Ok(base64(&raw, BASE64_URL, false))
}

fn is_code_verifier(verifier: &str) -> bool {
    (43..=128).contains(&verifier.len()) && verifier.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~'))
}

const BASE64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const BASE64_STANDARD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64(bytes: &[u8], alphabet: &[u8; 64], padding: bool) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);

    for chunk in bytes.chunks(3) {
        let word = (u32::from(chunk[0]) << 16) | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8) | u32::from(*chunk.get(2).unwrap_or(&0));

        for position in 0..=chunk.len() {
            out.push(char::from(alphabet[((word >> (18 - 6 * position)) & 63) as usize]));
        }

        if padding {
            for _ in chunk.len()..3 {
                out.push('=');
            }
        }
    }

    out
}

/// The `application/x-www-form-urlencoded` encoding RFC 6749 asks for the Basic credentials: a space is `+`, only `A-Z a-z 0-9 - . _ ~`
/// stay as they are, every other byte is `%XX` in capitals.
fn form_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());

    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => out.push(char::from(byte)),
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }

    out
}

/// Compares two texts in a time that does not depend on where they differ.
fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut difference = a.len() ^ b.len();

    for index in 0..a.len().max(b.len()) {
        difference |= usize::from(a.get(index).copied().unwrap_or(0) ^ b.get(index).copied().unwrap_or(0));
    }

    std::hint::black_box(difference) == 0
}

/// Reads the address the person came back to and returns the authorization code. It refuses, with an [`OAuthError`] and before
/// anything else, a redirect whose state is not the one of the request ([`OAuthError::STATE_MISMATCH`]) or whose `iss` is not the issuer of the
/// authorization server ([`OAuthError::ISSUER_MISMATCH`], RFC 9207); then it returns the server's own refusal (`access_denied` when the person
/// said no) or, when there is none, the code. A `state`, `iss` or `code` given twice is refused like a missing one. `issuer` is the `issuer` of [`OAuth::discover`]. The code works once. Both `state` and
/// `issuer` are required.
pub fn parse_callback(callback_url: &str, state: &str, issuer: &str) -> Result<String> {
    if state.is_empty() || issuer.is_empty() {
        return Err(invalid("parse_callback needs the state of the request and the issuer of the server"));
    }

    let parsed = url::Url::parse(callback_url).map_err(|error| Error::Client(crate::Error::InvalidArgument(format!("the redirect is not an address: {error}"))))?;
    let get = |name: &str| parsed.query_pairs().find(|(key, _)| key == name).map(|(_, value)| value.into_owned()).unwrap_or_default();
    // A parameter that is given twice is ambiguous, so it is no answer: the first value is not trusted over the second.
    let repeated = |name: &str| parsed.query_pairs().filter(|(key, _)| key == name).take(2).count() > 1;

    if repeated("state") || !constant_time_eq(&get("state"), state) {
        return Err(OAuthError::local(OAuthError::STATE_MISMATCH, "the redirect does not belong to the sign-in that was started, so it was ignored").into());
    }

    if repeated("iss") || !constant_time_eq(&get("iss"), issuer) {
        return Err(OAuthError::local(OAuthError::ISSUER_MISMATCH, format!("the redirect came from another authorization server than {issuer}")).into());
    }

    let error = get("error");

    if !error.is_empty() {
        return Err(OAuthError::local(&error, get("error_description")).into());
    }

    let code = get("code");

    if code.is_empty() || repeated("code") {
        return Err(OAuthError::local(OAuthError::MISSING_CODE, "the redirect carries no code, or more than one").into());
    }

    Ok(code)
}

/// What the token endpoint gives: store it, and use `access_token` with [`ClientBuilder::token`](crate::ClientBuilder::token).
/// `Debug` and `Display` do not show the tokens.
#[derive(Clone)]
#[non_exhaustive]
pub struct TokenSet {
    /// The token to call the API with.
    pub access_token: String,
    /// `Bearer`.
    pub token_type: String,
    /// Renews the access token; it is replaced at each renewal, so store the new one. `None` when the grant has none.
    pub refresh_token: Option<String>,
    /// What the token may do, which can be less than was asked.
    pub scopes: Vec<Scope>,
    /// When the access token stops working, from the time of the answer (`None` when the server did not say).
    pub expires_at: Option<SystemTime>,
}

impl TokenSet {
    /// Tokens rebuilt from what you stored (the access token, its type, the refresh token, the scopes and when it ends).
    pub fn new(access_token: impl Into<String>, token_type: impl Into<String>, refresh_token: Option<String>, scopes: Vec<Scope>, expires_at: Option<SystemTime>) -> Self {
        TokenSet { access_token: access_token.into(), token_type: token_type.into(), refresh_token, scopes, expires_at }
    }

    /// Says whether the access token is past `expires_at`, or will be within `margin`: renew before a call, not after the 401.
    pub fn expired(&self, margin: Duration) -> bool {
        // A margin too large to add to the time is past any end.
        self.expires_at.is_some_and(|expires_at| SystemTime::now().checked_add(margin).is_none_or(|horizon| horizon >= expires_at))
    }
}

impl fmt::Debug for TokenSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenSet").field("scopes", &self.scopes).field("expires_at", &self.expires_at).finish_non_exhaustive()
    }
}

impl fmt::Display for TokenSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TokenSet{{scopes: [{}]", join_scopes(&self.scopes))?;

        if let Some(expires_at) = self.expires_at {
            write!(f, ", expires_at: {}", httpdate::fmt_http_date(expires_at))?;
        }

        f.write_str("}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VECTORS: &str = include_str!("testdata/oauth_vectors.json");

    fn vectors() -> serde_json::Value {
        serde_json::from_str(VECTORS).unwrap()
    }

    fn strings(value: &serde_json::Value) -> Vec<String> {
        value.as_array().unwrap().iter().map(|item| item.as_str().unwrap().to_owned()).collect()
    }

    fn oauth(config: OAuthConfig) -> OAuth {
        OAuth::new(config).unwrap()
    }

    /// How the answer of [`ends`] stops without being whole.
    #[derive(Clone, Copy, Debug)]
    enum Ending {
        NoLastChunk,
        ShortOfItsLength,
        Stall,
        CutGzip,
    }

    /// A server that answers one request with `body` and then ends the answer this way.
    fn ends(body: &'static str, ending: Ending) -> String {
        use std::io::{BufRead, BufReader, Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let mut connection = BufReader::new(listener.accept().unwrap().0);
            let (mut line, mut length) = (String::new(), 0);

            while connection.read_line(&mut line).unwrap() > 2 {
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }

                line.clear();
            }

            connection.read_exact(&mut vec![0; length]).unwrap();

            let size = u16::try_from(body.len()).unwrap();
            let mut answer = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n".to_vec();

            match ending {
                Ending::NoLastChunk => answer.extend(format!("Transfer-Encoding: chunked\r\n\r\n{size:x}\r\n{body}\r\n").bytes()),
                Ending::ShortOfItsLength | Ending::Stall => answer.extend(format!("Content-Length: {}\r\n\r\n{body}", body.len() + 1).bytes()),
                // One stored block of a gzip member, which says more follows.
                Ending::CutGzip => {
                    answer.extend(format!("Content-Encoding: gzip\r\nContent-Length: {}\r\n\r\n", body.len() + 15).bytes());
                    answer.extend(b"\x1f\x8b\x08\0\0\0\0\0\0\x03\0");
                    answer.extend(size.to_le_bytes());
                    answer.extend((!size).to_le_bytes());
                    answer.extend(body.bytes());
                }
            }

            let _ = connection.get_mut().write_all(&answer);

            // Holds the connection until the client gives it up.
            if matches!(ending, Ending::Stall) {
                let _ = connection.read(&mut [0; 1]);
            }
        });

        url
    }

    /// Whether each of the three calls that are answered with something shown once got it. They go at once: where the answer
    /// stalls, each of them waits out the timeout.
    async fn signs_in(body: &'static str, ending: Ending) -> [bool; 3] {
        let app = || oauth(OAuthConfig::new("app").base_url(ends(body, ending)).timeout(Duration::from_millis(300)));
        let (refreshing, exchanging, registering) = (app(), app(), app());
        let verifier = "v".repeat(43);
        let (refreshed, exchanged, registered) = tokio::join!(
            refreshing.refresh("old", &[], None),
            exchanging.exchange("code", "https://example.com/callback", &verifier, None),
            registering.register("", &["https://example.com/callback"], ClientAuthMethod::None),
        );

        [
            refreshed.is_ok_and(|tokens| tokens.refresh_token.as_deref() == Some("new")),
            exchanged.is_ok_and(|tokens| tokens.refresh_token.as_deref() == Some("new")),
            registered.is_ok_and(|registered| registered.client_id == "new"),
        ]
    }

    #[tokio::test]
    async fn an_answer_that_is_whole_json_is_kept_when_the_connection_then_fails_and_one_cut_inside_it_is_not() {
        let whole = r#"{"access_token":"a","token_type":"Bearer","expires_in":3600,"refresh_token":"new","client_id":"new"}"#;

        for ending in [Ending::NoLastChunk, Ending::ShortOfItsLength, Ending::Stall, Ending::CutGzip] {
            assert_eq!(signs_in(whole, ending).await, [true; 3], "{ending:?}");
            assert_eq!(signs_in(&whole[..whole.len() - 1], ending).await, [false; 3], "{ending:?}");
        }
    }

    #[test]
    fn the_code_challenge_is_the_one_of_the_rfc_7636_example() {
        let vectors = vectors();

        assert_eq!(code_challenge(vectors["pkce"]["verifier"].as_str().unwrap()), vectors["pkce"]["challenge"].as_str().unwrap());
    }

    #[test]
    fn a_code_verifier_is_random_and_allowed_by_the_standard() {
        let (first, second) = (new_code_verifier().unwrap(), new_code_verifier().unwrap());

        assert!(is_code_verifier(&first) && first.len() == 43);
        assert_ne!(first, second);
    }

    #[test]
    fn the_scopes_and_the_defaults_are_the_ones_of_the_api() {
        let vectors = vectors();
        let all = [Scope::ReadAccount, Scope::ReadTrading, Scope::WriteConfig, Scope::WriteTradingPaper, Scope::WriteTradingLive, Scope::StreamMarket, Scope::StreamTrading];

        assert_eq!(all.iter().map(|scope| scope.as_str().to_owned()).collect::<Vec<_>>(), strings(&vectors["scopes"]));
        assert_eq!(Scope::defaults().iter().map(Scope::to_string).collect::<Vec<_>>(), strings(&vectors["defaultScopes"]));

        for scope in strings(&vectors["scopes"]) {
            assert_eq!(scope.parse::<Scope>().unwrap().as_str(), scope);
        }

        assert_eq!("read:everything".parse::<Scope>().unwrap(), Scope::Other("read:everything".to_owned()));
    }

    #[test]
    fn base64_encodes_like_the_standard_with_and_without_padding() {
        assert_eq!(base64(b"", BASE64_STANDARD, true), "");
        assert_eq!(base64(b"f", BASE64_STANDARD, true), "Zg==");
        assert_eq!(base64(b"fo", BASE64_STANDARD, true), "Zm8=");
        assert_eq!(base64(b"foo", BASE64_STANDARD, true), "Zm9v");
        assert_eq!(base64(b"foob", BASE64_STANDARD, true), "Zm9vYg==");
        assert_eq!(base64(&[0xfb, 0xff], BASE64_STANDARD, true), "+/8=");
        assert_eq!(base64(&[0xfb, 0xff], BASE64_URL, false), "-_8");
    }

    #[test]
    fn an_authorization_request_carries_pkce_and_a_state() {
        let request = oauth(OAuthConfig::new("app-1"))
            .new_authorization_request("https://app.example/cb", &[Scope::ReadAccount, Scope::WriteTradingLive], None, Some("https://api.traderspost.io/"))
            .unwrap();

        assert!(request.url.starts_with(&format!("{DEFAULT_AUTHORIZATION_URL}?")), "url {}", request.url);

        let query: std::collections::HashMap<_, _> = url::Url::parse(&request.url).unwrap().query_pairs().into_owned().collect();
        let challenge = code_challenge(&request.code_verifier);
        let want = [
            ("response_type", "code"),
            ("client_id", "app-1"),
            ("redirect_uri", "https://app.example/cb"),
            ("scope", "read:account write:trading:live"),
            ("state", request.state.as_str()),
            ("code_challenge", challenge.as_str()),
            ("code_challenge_method", "S256"),
            ("resource", "https://api.traderspost.io/"),
        ];

        for (name, value) in want {
            assert_eq!(query.get(name).map(String::as_str), Some(value), "{name}");
        }

        assert!(request.state.len() >= 32, "24 random bytes make 32 characters, got {}", request.state);
        assert!(is_code_verifier(&request.code_verifier));
        assert!(!format!("{request:?}").contains(&request.code_verifier));
    }

    #[test]
    fn an_authorization_request_without_scopes_leaves_them_out_so_the_server_asks_for_the_read_ones() {
        let request = oauth(OAuthConfig::new("app-1")).new_authorization_request("https://app.example/cb", &[], Some("mine"), None).unwrap();
        let query: std::collections::HashMap<_, _> = url::Url::parse(&request.url).unwrap().query_pairs().into_owned().collect();

        assert!(!query.contains_key("scope"));
        assert_eq!(query["state"], "mine");
        assert!(!query.contains_key("resource"));
    }

    #[test]
    fn an_authorization_request_for_another_server_needs_its_sign_in_page() {
        let other = || OAuthConfig::new("app-1").base_url("http://127.0.0.1:9");
        let error = oauth(other()).new_authorization_request("https://app.example/cb", &[], None, None).unwrap_err();

        assert_eq!(error.kind(), Some(crate::ErrorKind::InvalidArgument));

        let metadata = OAuthMetadata { authorization_endpoint: "http://127.0.0.1:9/oauth/authorize".to_owned(), ..OAuthMetadata::default() };
        let request = oauth(other().with_metadata(&metadata)).new_authorization_request("https://app.example/cb", &[], None, None).unwrap();

        assert!(request.url.starts_with("http://127.0.0.1:9/oauth/authorize?"), "url {}", request.url);
    }

    #[test]
    fn an_authorization_request_needs_a_client_id_and_a_redirect() {
        assert_eq!(oauth(OAuthConfig::new("")).new_authorization_request("https://a/cb", &[], None, None).unwrap_err().kind(), Some(crate::ErrorKind::InvalidArgument));
        assert_eq!(oauth(OAuthConfig::new("a")).new_authorization_request("", &[], None, None).unwrap_err().kind(), Some(crate::ErrorKind::InvalidArgument));
    }

    #[test]
    fn the_redirect_is_read_as_the_vectors_say() {
        let vectors = vectors();
        let callbacks = &vectors["callbacks"];
        let (state, issuer) = (callbacks["state"].as_str().unwrap(), callbacks["issuer"].as_str().unwrap());

        for case in callbacks["cases"].as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let result = parse_callback(case["url"].as_str().unwrap(), state, issuer);

            if let Some(code) = case["code"].as_str() {
                assert_eq!(result.unwrap(), code, "{name}");
            } else if let Some(error) = case["error"].as_str() {
                let refusal = result.unwrap_err();
                let refusal = refusal.oauth_error().unwrap_or_else(|| panic!("{name}: {refusal}"));

                assert_eq!((refusal.code.as_str(), refusal.description.as_str(), refusal.status), (error, case["description"].as_str().unwrap_or_default(), 0), "{name}");
            } else {
                let want = match case["failure"].as_str().unwrap() {
                    "state" => OAuthError::STATE_MISMATCH,
                    "issuer" => OAuthError::ISSUER_MISMATCH,
                    "code" => OAuthError::MISSING_CODE,
                    other => panic!("unknown failure {other}"),
                };

                assert_eq!(result.unwrap_err().code(), Some(want), "{name}");
            }
        }
    }

    #[test]
    fn a_callback_needs_the_state_and_the_issuer_to_compare_with() {
        for (state, issuer) in [("", "https://api.example"), ("s", "")] {
            let error = parse_callback("https://a.example/cb?code=x&state=s", state, issuer).unwrap_err();

            assert_eq!(error.kind(), Some(crate::ErrorKind::InvalidArgument));
        }
    }

    #[test]
    fn a_state_is_compared_before_the_issuer_and_the_server_error() {
        let error = parse_callback("https://a.example/cb?error=access_denied&state=other&iss=https%3A%2F%2Fother", "s", "https://api.example").unwrap_err();

        assert_eq!(error.code(), Some(OAuthError::STATE_MISMATCH));
    }

    #[test]
    fn the_constant_time_comparison_compares_the_whole_text() {
        assert!(constant_time_eq("abc", "abc") && constant_time_eq("", ""));
        assert!(!constant_time_eq("abc", "abd") && !constant_time_eq("abc", "ab") && !constant_time_eq("ab", "abc") && !constant_time_eq("", "a"));
    }

    #[test]
    fn the_configuration_is_checked_when_the_helpers_are_made() {
        let bad = [
            OAuthConfig::new("a").base_url("api.example"),
            OAuthConfig::new("a").client_auth(ClientAuthMethod::ClientSecretBasic),
            OAuthConfig::new("a").client_auth(ClientAuthMethod::ClientSecretPost),
        ];

        for config in bad {
            assert_eq!(OAuth::new(config).unwrap_err().kind(), Some(crate::ErrorKind::Config));
        }

        assert_eq!(oauth(OAuthConfig::new("a").client_secret("s")).method, ClientAuthMethod::ClientSecretPost);
        assert_eq!(oauth(OAuthConfig::new("a")).method, ClientAuthMethod::None);
        assert_eq!("private_key_jwt".parse::<ClientAuthMethod>().unwrap_err().kind(), Some(crate::ErrorKind::Config));
        assert!(!format!("{:?}", OAuthConfig::new("a").client_secret("hunter2")).contains("hunter2"));
    }

    #[test]
    fn a_resource_metadata_url_is_read_from_a_challenge() {
        assert_eq!(resource_metadata_url(r#"Bearer realm="api", error="invalid_token", resource_metadata="https://api.example/custom""#).as_deref(), Some("https://api.example/custom"));
        assert_eq!(resource_metadata_url(r#"Bearer Resource_Metadata="https://x/y""#).as_deref(), Some("https://x/y"));
        assert_eq!(resource_metadata_url(r#"Bearer realm="api""#), None);
        assert_eq!(resource_metadata_url(r#"Bearer resource_metadata=""#), None);
    }

    #[test]
    fn a_client_metadata_document_is_validated_and_written_as_a_public_app() {
        let document = ClientMetadataDocument {
            client_id: "https://app.example/oauth/client.json".to_owned(),
            client_name: "My app".to_owned(),
            redirect_uris: vec!["https://app.example/cb".to_owned()],
            ..ClientMetadataDocument::default()
        };
        let written: serde_json::Value = serde_json::from_str(&document.to_json().unwrap()).unwrap();

        assert_eq!(written["client_id"], document.client_id);
        assert_eq!(written["token_endpoint_auth_method"], "none");
        assert_eq!(written["grant_types"], serde_json::json!(["authorization_code", "refresh_token"]));
        assert_eq!(written["response_types"], serde_json::json!(["code"]));
        assert_eq!(written["client_name"], "My app");

        let valid = || document.clone();
        let bad = [
            ClientMetadataDocument { client_id: "http://app.example/c.json".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://app.example".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://app.example/#frag".to_owned(), ..valid() },
            ClientMetadataDocument { client_name: String::new(), ..valid() },
            ClientMetadataDocument { redirect_uris: vec![], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["https://a/cb".to_owned(); 21], ..valid() },
            ClientMetadataDocument { client_id: "https://app.example/c.json?x=1".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://user@app.example/c.json".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://user:pw@app.example/c.json".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://app.example/a/./c.json".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://app.example/a/../c.json".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: "https://app.example/a/%2e%2E/c.json".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: format!("https://app.example/{}", "a".repeat(100)), ..valid() },
            ClientMetadataDocument { client_name: "n".repeat(101), ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["http://app.example/cb".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["http://app.localhost/cb".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["https://u:p@app.example/cb".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["https://app.example/cb#frag".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["javascript://app.example/cb".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["mailto:me@app.example".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["myapp:/cb".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["not a uri".to_owned()], ..valid() },
        ];

        let accepted = [
            ClientMetadataDocument { client_id: "https://app.example/".to_owned(), ..valid() },
            ClientMetadataDocument { client_id: format!("https://app.example:8443/{}", "a".repeat(70)), ..valid() },
            ClientMetadataDocument { client_name: "n".repeat(100), ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["http://localhost:8080/cb".to_owned(), "http://127.0.0.1/cb".to_owned(), "http://[::1]:1/cb".to_owned()], ..valid() },
            ClientMetadataDocument { redirect_uris: vec!["com.example.app:/oauth2redirect".to_owned(), "com.example.app://callback".to_owned()], ..valid() },
        ];

        for document in accepted {
            assert!(document.to_json().is_ok(), "{document:?}");
        }

        for document in bad {
            assert_eq!(document.to_json().unwrap_err().kind(), Some(crate::ErrorKind::InvalidArgument), "{document:?}");
        }
    }

    #[test]
    fn the_tokens_are_not_in_the_text_of_a_token_set() {
        let set = TokenSet {
            access_token: "secret-access".to_owned(),
            token_type: "Bearer".to_owned(),
            refresh_token: Some("secret-refresh".to_owned()),
            scopes: vec![Scope::ReadAccount],
            expires_at: Some(SystemTime::now() + Duration::from_secs(60)),
        };

        for text in [format!("{set}"), format!("{set:?}"), format!("{set:#?}")] {
            assert!(!text.contains("secret"), "{text}");
        }

        assert!(!set.expired(Duration::ZERO) && set.expired(Duration::from_secs(120)));
    }

    #[test]
    fn a_registered_client_does_not_show_its_secret() {
        let registered: RegisteredClient = serde_json::from_str(r#"{"client_id":"new-1","client_secret":"s3cr3t"}"#).unwrap();

        assert_eq!(registered.client_secret.as_deref(), Some("s3cr3t"));
        assert!(!format!("{registered:?}").contains("s3cr3t"));
    }

    #[test]
    fn the_basic_credentials_are_form_encoded_as_the_vector_says() {
        let basic = &vectors()["basic"];
        let (id, secret) = (basic["clientId"].as_str().unwrap(), basic["clientSecret"].as_str().unwrap());
        let encoded = format!("{}:{}", form_escape(id), form_escape(secret));

        assert_eq!(encoded, basic["encoded"].as_str().unwrap());
        assert_eq!(format!("Basic {}", base64(encoded.as_bytes(), BASE64_STANDARD, true)), basic["authorization"].as_str().unwrap());
        assert_eq!(form_escape("app 1"), "app+1");
        assert_eq!(form_escape("*~é"), "%2A~%C3%A9");
    }

    #[test]
    fn an_address_is_https_or_http_on_the_machine_you_are_on() {
        for good in ["https://api.example", "http://localhost:8089", "http://127.0.0.1:8089", "http://[::1]:8089"] {
            assert!(OAuth::new(OAuthConfig::new("a").base_url(good)).is_ok(), "{good}");
        }

        for bad in ["http://api.example", "http://127.0.0.2", "http://localhost.example", "http://notlocalhost", "http://app.localhost", "https://u:p@api.example", "https://api.example\\x", "https://api.example/a b", "https://api.example/\n", "http://evil.example\\@localhost", "ftp://api.example", "https://", "api.example"] {
            assert_eq!(OAuth::new(OAuthConfig::new("a").base_url(bad)).unwrap_err().kind(), Some(crate::ErrorKind::Config), "{bad}");
        }

        let endpoints = [
            OAuthConfig::new("a").authorization_endpoint("http://app.example/authorize"),
            OAuthConfig::new("a").token_endpoint("http://api.example/token"),
            OAuthConfig::new("a").registration_endpoint("http://api.example/register"),
            OAuthConfig::new("a").with_metadata(&OAuthMetadata { token_endpoint: "http://api.example/token".to_owned(), ..OAuthMetadata::default() }),
        ];

        for config in endpoints {
            assert_eq!(OAuth::new(config).unwrap_err().kind(), Some(crate::ErrorKind::Config));
        }

        assert!(OAuth::new(OAuthConfig::new("a").token_endpoint("http://127.0.0.1:8089/token").authorization_endpoint("https://app.example/authorize")).is_ok());
    }

    #[test]
    fn the_lifetime_of_a_token_is_read_leniently_and_cut_at_ten_years() {
        let ten_years = Some(Duration::from_secs(315_360_000));
        let lifetime = |text: &str| lifetime(Some(&serde_json::from_str(text).unwrap()));

        assert_eq!(lifetime("3600"), Some(Duration::from_secs(3600)));
        assert_eq!(lifetime("3600.5"), Some(Duration::from_millis(3_600_500)));
        assert_eq!(lifetime(r#""3600""#), Some(Duration::from_secs(3600)));

        for huge in ["1e30", "9223372036854775807", "18446744073709551615", r#""1e30""#, r#""inf""#] {
            assert_eq!(lifetime(huge), ten_years, "{huge}");
        }

        for none in ["null", "true", r#""soon""#, r#""NaN""#, "[]", "{}", r#""""#] {
            assert_eq!(lifetime(none), None, "{none}");
        }

        for over in ["0", "-1", "-1e30", r#""-5""#, r#""-inf""#] {
            assert_eq!(lifetime(over), Some(Duration::ZERO), "{over}");
        }

        assert_eq!(super::lifetime(None), None);
    }

    #[test]
    fn tokens_rebuilt_from_what_was_stored_know_when_they_end() {
        let ends = SystemTime::now() + Duration::from_secs(60);
        let set = TokenSet::new("a", "Bearer", Some("r".to_owned()), vec![Scope::ReadAccount], Some(ends));

        assert_eq!((set.access_token.as_str(), set.token_type.as_str(), set.refresh_token.as_deref(), set.scopes.clone(), set.expires_at), ("a", "Bearer", Some("r"), vec![Scope::ReadAccount], Some(ends)));
        assert!(!set.expired(Duration::ZERO) && !set.expired(Duration::from_secs(30)) && set.expired(Duration::from_secs(120)));
        assert!(TokenSet::new("a", "Bearer", None, vec![], Some(SystemTime::now() - Duration::from_secs(1))).expired(Duration::ZERO));
        assert!(!TokenSet::new("a", "Bearer", None, vec![], None).expired(Duration::from_secs(u32::MAX.into())));
        // A margin too large to add to the clock neither panics nor says the token is good.
        assert!(set.expired(Duration::MAX) && !TokenSet::new("a", "Bearer", None, vec![], None).expired(Duration::MAX));

        let request = AuthorizationRequest::new("https://x/a?b", "s", "v");
        assert_eq!((request.url.as_str(), request.state.as_str(), request.code_verifier.as_str()), ("https://x/a?b", "s", "v"));

        let registered = RegisteredClient::new("id", Some("secret".to_owned()));
        assert_eq!((registered.client_id.as_str(), registered.client_secret.as_deref()), ("id", Some("secret")));
    }

    #[test]
    fn no_text_of_any_type_shows_a_secret() {
        let config = OAuthConfig::new("app-1").client_secret("sec-client");
        let helpers = oauth(config.clone());
        let request = AuthorizationRequest::new("https://x/authorize?state=s", "s", "sec-verifier");
        let registered = RegisteredClient::new("app-2", Some("sec-registered".to_owned()));
        let set = TokenSet::new("sec-access", "Bearer", Some("sec-refresh".to_owned()), vec![], None);
        let error = OAuthError { code: "invalid_grant".to_owned(), description: "No.".to_owned(), status: 400, retry_after: None, challenge: None };

        for text in [
            format!("{config:?}"),
            format!("{config:#?}"),
            format!("{helpers:?}"),
            format!("{helpers:#?}"),
            format!("{request:?}"),
            format!("{request:#?}"),
            format!("{registered:?}"),
            format!("{registered:#?}"),
            format!("{set:?}"),
            format!("{set:#?}"),
            format!("{set}"),
            format!("{error:?}"),
            format!("{error}"),
        ] {
            assert!(!text.contains("sec-"), "{text}");
        }
    }

    #[test]
    fn a_callback_that_is_not_an_address_is_an_invalid_argument() {
        for callback in ["", "/cb?code=x&state=s", "cb?code=x&state=s", "not a url"] {
            let error = parse_callback(callback, "s", "https://api.example").unwrap_err();

            assert_eq!(error.kind(), Some(crate::ErrorKind::InvalidArgument), "{callback:?}");
            assert!(error.oauth_error().is_none(), "{callback:?}");
        }
    }

    #[test]
    fn a_client_id_with_a_fragment_mark_anywhere_is_not_an_address_to_serve_a_document_from() {
        for client_id in ["https://app.example/c.json#", "https://app.example/c.json#frag", "https://app.example/c#.json"] {
            let document = ClientMetadataDocument { client_id: client_id.to_owned(), client_name: "n".to_owned(), redirect_uris: vec!["https://a/cb".to_owned()], ..ClientMetadataDocument::default() };

            assert_eq!(document.to_json().unwrap_err().kind(), Some(crate::ErrorKind::InvalidArgument), "{client_id}");
        }
    }

    #[test]
    fn the_optional_text_of_a_client_metadata_document_is_left_out_when_empty() {
        let document = ClientMetadataDocument {
            client_id: "https://app.example/c.json".to_owned(),
            client_name: "n".to_owned(),
            redirect_uris: vec!["https://a/cb".to_owned()],
            client_uri: Some(String::new()),
            logo_uri: Some(String::new()),
        };
        let written: serde_json::Value = serde_json::from_str(&document.to_json().unwrap()).unwrap();

        assert!(written.get("client_uri").is_none() && written.get("logo_uri").is_none(), "{written}");

        let written: serde_json::Value = serde_json::from_str(&ClientMetadataDocument { client_uri: Some("https://app.example".to_owned()), ..document }.to_json().unwrap()).unwrap();
        assert_eq!(written["client_uri"], "https://app.example");
    }

    #[test]
    fn a_blank_field_of_the_discovery_document_keeps_the_endpoint_you_named() {
        let named = OAuthConfig::new("a").token_endpoint("https://t.example/token").authorization_endpoint("https://t.example/authorize");
        let blank = OAuthMetadata { token_endpoint: "  ".to_owned(), authorization_endpoint: String::new(), registration_endpoint: "https://t.example/register".to_owned(), ..OAuthMetadata::default() };
        let helpers = oauth(named.with_metadata(&blank));

        assert_eq!(helpers.config.token_endpoint.as_deref(), Some("https://t.example/token"));
        assert_eq!(helpers.config.authorization_endpoint.as_deref(), Some("https://t.example/authorize"));
        assert_eq!(helpers.config.registration_endpoint.as_deref(), Some("https://t.example/register"));
    }

    #[test]
    fn a_timeout_is_longer_than_zero_and_cut_to_an_hour() {
        assert_eq!(OAuth::new(OAuthConfig::new("a").timeout(Duration::ZERO)).unwrap_err().kind(), Some(crate::ErrorKind::Config));
        assert_eq!(oauth(OAuthConfig::new("a").timeout(Duration::MAX)).config.timeout, Some(MAX_TIMEOUT));
        assert_eq!(oauth(OAuthConfig::new("a").timeout(Duration::from_secs(5))).config.timeout, Some(Duration::from_secs(5)));
    }

    #[test]
    fn a_registration_decodes_leniently_and_only_the_client_id_matters() {
        let registered: RegisteredClient =
            serde_json::from_str(r#"{"client_id":"c","client_secret":"s","client_id_issued_at":1.5e9,"client_secret_expires_at":"x","redirect_uris":{},"client_name":[]}"#).unwrap();

        assert_eq!((registered.client_id.as_str(), registered.client_secret.as_deref()), ("c", Some("s")));
        assert_eq!(registered.client_secret_expires_at, 0);
        assert!(registered.redirect_uris.is_empty());
    }

    #[test]
    fn a_repeated_state_issuer_or_code_is_refused_but_a_repeated_error_is_the_first() {
        let base = "https://a.example/cb";
        let iss = "iss=https%3A%2F%2Fapi.example";

        assert_eq!(parse_callback(&format!("{base}?code=c&state=s&state=s&{iss}"), "s", "https://api.example").unwrap_err().code(), Some(OAuthError::STATE_MISMATCH));
        assert_eq!(parse_callback(&format!("{base}?code=c&state=s&{iss}&{iss}"), "s", "https://api.example").unwrap_err().code(), Some(OAuthError::ISSUER_MISMATCH));
        assert_eq!(parse_callback(&format!("{base}?code=c&code=c&state=s&{iss}"), "s", "https://api.example").unwrap_err().code(), Some(OAuthError::MISSING_CODE));
        assert_eq!(parse_callback(&format!("{base}?error=access_denied&error=other&state=s&{iss}"), "s", "https://api.example").unwrap_err().code(), Some("access_denied"));
    }

    #[test]
    fn the_error_names_the_code_and_the_status_and_nothing_else() {
        let error = OAuthError { code: "invalid_grant".to_owned(), description: "No.".to_owned(), status: 400, retry_after: None, challenge: None };

        assert_eq!(error.to_string(), "traderspost: oauth invalid_grant: No. (HTTP 400)");
    }

    #[test]
    fn a_base_url_with_a_query_or_a_fragment_is_refused() {
        for bad in ["https://host.test?x=1", "https://host.test/p?", "https://host.test#f"] {
            assert!(OAuth::new(OAuthConfig::new("c").base_url(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_report_of_the_error_chain_says_nothing_twice() {
        for bad in [OAuth::new(OAuthConfig::new("c").base_url("ftp://host")).err().unwrap(), Error::OAuth(OAuthError::local(OAuthError::BAD_RESPONSE, "no issuer".to_owned()))] {
            let shown = bad.to_string();
            let mut source = std::error::Error::source(&bad);

            while let Some(error) = source {
                assert_ne!(error.to_string(), shown);
                source = error.source();
            }
        }
    }
}
