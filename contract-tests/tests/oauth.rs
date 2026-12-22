//! The OAuth helpers (`traderspost::oauth`): against a stub server of the test's own (what is on the wire), and against the mock
//! TradersPost API (contract/server.js; set CONTRACT_BASE_URL to its address, otherwise those tests print a notice and pass).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use traderspost::oauth::{
    code_challenge, new_code_verifier, parse_callback, ClientAuthMethod, ClientMetadataDocument, OAuth, OAuthConfig, OAuthError, Scope,
};
use traderspost::ErrorKind;

const VECTORS: &str = include_str!("fixtures/oauth_vectors.json");
const GOOD_TOKEN: &str = r#"{"access_token":"a1","token_type":"Bearer","expires_in":3600,"refresh_token":"r2","scope":"read:account read:trading"}"#;

fn vectors() -> Value {
    serde_json::from_str(VECTORS).unwrap()
}

fn verifier() -> String {
    serde_json::from_str::<Value>(VECTORS).unwrap()["pkce"]["verifier"].as_str().unwrap().to_owned()
}

#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: String,
}

impl Seen {
    fn form(&self) -> HashMap<String, String> {
        url::form_urlencoded::parse(self.body.as_bytes()).into_owned().collect()
    }
}

/// The canned reply: status, extra headers, body.
type Reply = (u16, Vec<(String, String)>, String);

struct Stub {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    reply: Arc<Mutex<Reply>>,
}

impl Stub {
    async fn start(status: u16, body: &str) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let reply = Arc::new(Mutex::new((status, Vec::new(), body.to_owned())));
        let (seen_by_server, reply_by_server) = (seen.clone(), reply.clone());

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { return };
                let (seen, reply) = (seen_by_server.clone(), reply_by_server.clone());

                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut chunk = [0u8; 4096];

                    let (head, mut body) = loop {
                        let read = socket.read(&mut chunk).await.unwrap_or(0);

                        if read == 0 {
                            return;
                        }

                        raw.extend_from_slice(&chunk[..read]);

                        if let Some(end) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                            break (String::from_utf8_lossy(&raw[..end]).into_owned(), raw[end + 4..].to_vec());
                        }
                    };

                    let mut lines = head.lines();
                    let mut first = lines.next().unwrap_or_default().split(' ');
                    let (method, path) = (first.next().unwrap_or_default().to_owned(), first.next().unwrap_or_default().to_owned());
                    let headers: HashMap<String, String> = lines.filter_map(|line| line.split_once(':')).map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned())).collect();
                    let length: usize = headers.get("content-length").and_then(|value| value.parse().ok()).unwrap_or(0);

                    while body.len() < length {
                        let read = socket.read(&mut chunk).await.unwrap_or(0);

                        if read == 0 {
                            break;
                        }

                        body.extend_from_slice(&chunk[..read]);
                    }

                    seen.lock().unwrap().push(Seen { method, path, headers, body: String::from_utf8_lossy(&body).into_owned() });

                    let (status, extra, text) = reply.lock().unwrap().clone();
                    let mut answer = format!("HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n", text.len());

                    for (name, value) in extra {
                        answer.push_str(&format!("{name}: {value}\r\n"));
                    }

                    answer.push_str("\r\n");
                    answer.push_str(&text);
                    let _ = socket.write_all(answer.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });

        Stub { url, seen, reply }
    }

    fn answer(&self, status: u16, headers: &[(&str, &str)], body: &str) {
        *self.reply.lock().unwrap() = (status, headers.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect(), body.to_owned());
    }

    fn last(&self) -> Seen {
        self.seen.lock().unwrap().last().cloned().expect("the stub saw no request")
    }

    fn count(&self) -> usize {
        self.seen.lock().unwrap().len()
    }

    fn oauth(&self, config: OAuthConfig) -> OAuth {
        OAuth::new(config.base_url(self.url.clone())).unwrap()
    }
}

#[tokio::test]
async fn a_public_app_exchanges_the_code_with_its_client_id_and_the_verifier_and_no_secret() {
    let stub = Stub::start(200, GOOD_TOKEN).await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));
    let before = std::time::SystemTime::now();

    let set = oauth.exchange("c1", "https://app.example/cb", &verifier(), Some("https://api.traderspost.io/")).await.unwrap();

    let seen = stub.last();
    let form = seen.form();

    for (name, want) in [
        ("grant_type", "authorization_code"),
        ("code", "c1"),
        ("redirect_uri", "https://app.example/cb"),
        ("code_verifier", verifier().as_str()),
        ("client_id", "app-1"),
        ("resource", "https://api.traderspost.io/"),
    ] {
        assert_eq!(form.get(name).map(String::as_str), Some(want), "{name}");
    }

    assert!(!form.contains_key("client_secret") && !seen.headers.contains_key("authorization"), "a public app sent a secret: {seen:?}");
    assert_eq!((seen.method.as_str(), seen.path.as_str()), ("POST", "/oauth/token"));
    assert_eq!(seen.headers["content-type"], "application/x-www-form-urlencoded");
    assert_eq!(seen.headers["accept"], "application/json");
    assert!(seen.headers["user-agent"].starts_with("traderspost-rust/"), "{seen:?}");

    assert_eq!(set.access_token, "a1");
    assert_eq!(set.token_type, "Bearer");
    assert_eq!(set.refresh_token.as_deref(), Some("r2"));
    assert_eq!(set.scopes, vec![Scope::ReadAccount, Scope::ReadTrading]);
    assert!(set.expires_at.unwrap() > before + Duration::from_secs(59 * 60));
    assert!(!set.expired(Duration::ZERO) && set.expired(Duration::from_secs(2 * 3600)));
}

#[tokio::test]
async fn a_confidential_app_sends_its_secret_in_the_body_or_as_basic_never_both() {
    let stub = Stub::start(200, GOOD_TOKEN).await;
    let basic_vector = vectors()["basic"].clone();
    let (id, secret) = (basic_vector["clientId"].as_str().unwrap().to_owned(), basic_vector["clientSecret"].as_str().unwrap().to_owned());
    // A secret without a method is client_secret_post.
    let post = stub.oauth(OAuthConfig::new(id.clone()).client_secret(secret.clone()));

    post.exchange("c", "https://a/cb", &verifier(), None).await.unwrap();

    let seen = stub.last();
    assert_eq!((seen.form()["client_secret"].as_str(), seen.form()["client_id"].as_str()), (secret.as_str(), id.as_str()));
    assert!(!seen.headers.contains_key("authorization"));

    let basic = stub.oauth(OAuthConfig::new(id).client_secret(secret).client_auth(ClientAuthMethod::ClientSecretBasic));

    basic.exchange("c", "https://a/cb", &verifier(), None).await.unwrap();

    let seen = stub.last();
    assert_eq!(seen.headers["authorization"], basic_vector["authorization"].as_str().unwrap());
    assert!(!seen.form().contains_key("client_secret") && !seen.form().contains_key("client_id"), "{seen:?}");
}

#[tokio::test]
async fn a_refresh_keeps_the_old_refresh_token_when_the_answer_has_no_new_one_and_can_ask_for_fewer_scopes() {
    let stub = Stub::start(200, r#"{"access_token":"a9","token_type":"Bearer","expires_in":60,"scope":"read:account"}"#).await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));

    let set = oauth.refresh("r1", &[Scope::ReadAccount], None).await.unwrap();

    let form = stub.last().form();
    assert_eq!(
        [form["grant_type"].as_str(), form["refresh_token"].as_str(), form["scope"].as_str(), form["client_id"].as_str()],
        ["refresh_token", "r1", "read:account", "app-1"]
    );
    assert!(!form.contains_key("resource"));
    assert_eq!((set.access_token.as_str(), set.refresh_token.as_deref()), ("a9", Some("r1")));
}

#[tokio::test]
async fn an_error_of_the_token_endpoint_is_an_oauth_error_with_the_status_the_challenge_and_the_wait() {
    let stub = Stub::start(429, r#"{"error":"temporarily_unavailable","error_description":"Too many requests."}"#).await;
    stub.answer(429, &[("Retry-After", "7"), ("WWW-Authenticate", r#"Basic realm="oauth""#)], r#"{"error":"temporarily_unavailable","error_description":"Too many requests."}"#);
    let oauth = stub.oauth(OAuthConfig::new("app-1"));

    let error = oauth.refresh("r1", &[], None).await.unwrap_err();
    let refusal = error.oauth_error().unwrap_or_else(|| panic!("{error}"));

    assert_eq!(refusal.code, "temporarily_unavailable");
    assert_eq!(refusal.status, 429);
    assert_eq!(refusal.retry_after, Some(Duration::from_secs(7)));
    assert_eq!(refusal.challenge.as_deref(), Some(r#"Basic realm="oauth""#));
    assert_eq!(refusal.description, "Too many requests.");
    assert!(error.to_string().contains("temporarily_unavailable") && !error.to_string().contains("r1"), "{error}");
}

#[tokio::test]
async fn an_answer_that_is_not_oauth_is_a_bad_response_and_no_redirect_is_followed() {
    let target = Stub::start(200, GOOD_TOKEN).await;
    let redirecting = Stub::start(307, "").await;
    redirecting.answer(307, &[("Location", &format!("{}/oauth/token", target.url))], "");
    let oauth = redirecting.oauth(OAuthConfig::new("app-1").client_secret("s3cret"));

    let error = oauth.refresh("r1", &[], None).await.unwrap_err();
    let refusal = error.oauth_error().unwrap_or_else(|| panic!("{error}"));

    assert_eq!((refusal.code.as_str(), refusal.status), (OAuthError::BAD_RESPONSE, 307));
    assert_eq!(target.count(), 0, "the redirect was followed, with the secret");

}

#[tokio::test]
async fn an_answer_that_is_not_the_json_expected_is_a_bad_response() {
    let huge = format!(r#"{{"access_token":"{}"}}"#, "x".repeat(2 << 20));
    let padded = format!(r#"{GOOD_TOKEN}{}"#, " ".repeat(2 << 20));
    let cases = [
        ("a 500 with an html body", 500, "<html>oops</html>".to_owned(), 500),
        ("a 200 with no json", 200, "<html>no</html>".to_owned(), 200),
        ("a 200 with an array", 200, "[]".to_owned(), 200),
        ("a 200 with no access token", 200, r#"{"token_type":"Bearer"}"#.to_owned(), 200),
        ("a 200 with an empty access token", 200, r#"{"access_token":""}"#.to_owned(), 200),
        ("a 200 with a token of another type", 200, r#"{"access_token":"a","token_type":"mac"}"#.to_owned(), 200),
        ("a 200 over one mebibyte", 200, huge, 200),
        ("a good 200 padded over one mebibyte", 200, padded, 200),
        ("a 400 over one mebibyte", 400, format!(r#"{{"error":"invalid_grant","error_description":"{}"}}"#, "x".repeat(2 << 20)), 400),
    ];

    for (name, status, body, want_status) in cases {
        let stub = Stub::start(status, &body).await;
        let error = stub.oauth(OAuthConfig::new("app-1")).refresh("r1", &[], None).await.unwrap_err();
        let refusal = error.oauth_error().unwrap_or_else(|| panic!("{name}: {error}"));

        assert_eq!((refusal.code.as_str(), refusal.status), (OAuthError::BAD_RESPONSE, want_status), "{name}");
    }
}

#[tokio::test]
async fn a_quirk_of_a_secondary_field_never_loses_the_tokens_but_a_token_of_another_type_is_refused() {
    let stub = Stub::start(200, r#"{"access_token":"a1","token_type":null,"expires_in":"3600","scope":null,"refresh_token":"r2"}"#).await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));
    let before = std::time::SystemTime::now();

    let set = oauth.refresh("r1", &[], None).await.unwrap();

    assert_eq!((set.access_token.as_str(), set.token_type.as_str(), set.refresh_token.as_deref(), set.scopes.len()), ("a1", "Bearer", Some("r2"), 0));
    assert!(set.expires_at.unwrap() > before + Duration::from_secs(59 * 60));

    for (name, body) in [
        ("wrong types everywhere", r#"{"access_token":"a1","token_type":7,"expires_in":[1],"scope":["x"],"refresh_token":{"a":1}}"#),
        ("a float lifetime", r#"{"access_token":"a1","expires_in":3600.5,"token_type":"bearer"}"#),
        ("a bearer in capitals", r#"{"access_token":"a1","token_type":"BEARER"}"#),
        ("an empty token type", r#"{"access_token":"a1","token_type":""}"#),
    ] {
        stub.answer(200, &[], body);
        let set = oauth.refresh("r1", &[], None).await.unwrap_or_else(|error| panic!("{name}: {error}"));

        assert_eq!((set.access_token.as_str(), set.refresh_token.as_deref().unwrap_or("r1")), ("a1", "r1"), "{name}");
    }

    stub.answer(200, &[], r#"{"access_token":"a1","token_type":"DPoP"}"#);
    assert_eq!(oauth.refresh("r1", &[], None).await.unwrap_err().code(), Some(OAuthError::BAD_RESPONSE));
}

#[tokio::test]
async fn a_hostile_lifetime_is_cut_to_ten_years_or_means_no_expiry_or_no_time_left_and_never_panics() {
    let stub = Stub::start(200, "{}").await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));
    let now = std::time::SystemTime::now();

    for huge in ["1e30", "9223372036854775807", r#""1e30""#, "18446744073709551615"] {
        stub.answer(200, &[], &format!(r#"{{"access_token":"a","expires_in":{huge}}}"#));
        let ends = oauth.refresh("r", &[], None).await.unwrap().expires_at.unwrap_or_else(|| panic!("{huge}"));

        assert!(ends > now + Duration::from_secs(315_359_000) && ends < now + Duration::from_secs(315_361_000), "{huge}");
    }

    for none in [r#""NaN""#, "null", r#""soon""#, "[]"] {
        stub.answer(200, &[], &format!(r#"{{"access_token":"a","expires_in":{none}}}"#));

        assert_eq!(oauth.refresh("r", &[], None).await.unwrap().expires_at, None, "{none}");
    }

    for over in ["0", "-1", "-1e30", r#""-5""#] {
        stub.answer(200, &[], &format!(r#"{{"access_token":"a","expires_in":{over}}}"#));
        let set = oauth.refresh("r", &[], None).await.unwrap();

        assert!(set.expires_at.is_some() && set.expired(Duration::ZERO), "{over}: a lifetime of zero or less is a token that is over");
    }
}

#[tokio::test]
async fn the_wait_of_a_429_is_read_from_seconds_or_a_date_and_a_hostile_one_is_cut_or_ignored() {
    let stub = Stub::start(429, r#"{"error":"temporarily_unavailable"}"#).await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));
    let later = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(120));
    let ten_years = Some(Duration::from_secs(315_360_000));

    for (header, want) in [("7", Some(Duration::from_secs(7))), ("1e30", ten_years), ("9223372036854775807", ten_years), ("-5", None), ("NaN", None), ("soon", None)] {
        stub.answer(429, &[("Retry-After", header)], r#"{"error":"temporarily_unavailable"}"#);
        let error = oauth.refresh("r", &[], None).await.unwrap_err();

        assert_eq!(error.oauth_error().unwrap().retry_after, want, "{header}");
    }

    stub.answer(429, &[("Retry-After", &later)], r#"{"error":"temporarily_unavailable"}"#);
    let wait = oauth.refresh("r", &[], None).await.unwrap_err().oauth_error().unwrap().retry_after.unwrap();
    assert!(wait > Duration::from_secs(100) && wait <= Duration::from_secs(120), "{wait:?}");
}

#[tokio::test]
async fn a_connection_failure_or_a_timeout_is_the_clients_error_not_an_oauth_error() {
    let oauth = OAuth::new(OAuthConfig::new("app-1").base_url("http://127.0.0.1:1")).unwrap();
    let error = oauth.discover().await.unwrap_err();

    assert!(error.oauth_error().is_none() && error.kind() == Some(ErrorKind::Connection), "{error}");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = format!("http://{}", listener.local_addr().unwrap());
    let held = tokio::spawn(async move {
        let mut sockets = Vec::new();

        while let Ok((socket, _)) = listener.accept().await {
            sockets.push(socket);
        }
    });
    let oauth = OAuth::new(OAuthConfig::new("app-1").base_url(silent).timeout(Duration::from_millis(200))).unwrap();
    let error = oauth.discover().await.unwrap_err();

    assert!(error.oauth_error().is_none() && error.kind() == Some(ErrorKind::Timeout), "{error}");
    held.abort();
}

#[tokio::test]
async fn the_arguments_of_an_exchange_and_a_refresh_are_checked_before_anything_is_sent() {
    let stub = Stub::start(200, GOOD_TOKEN).await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));
    let results = [
        oauth.exchange("", "https://a/cb", &verifier(), None).await.map(drop),
        oauth.exchange("c", "https://a/cb", "short", None).await.map(drop),
        oauth.exchange("c", "https://a/cb", &format!("{}!", &verifier()), None).await.map(drop),
        oauth.refresh("", &[], None).await.map(drop),
    ];

    for result in results {
        assert_eq!(result.unwrap_err().kind(), Some(ErrorKind::InvalidArgument));
    }

    assert_eq!(stub.count(), 0);
}

#[tokio::test]
async fn discovery_and_registration_read_and_send_what_the_standards_say() {
    let stub = Stub::start(200, "{}").await;
    let document = |issuer: &str| {
        format!(
            r#"{{"issuer":"{issuer}","authorization_endpoint":"https://app.example/oauth/authorize","token_endpoint":"https://api.example/oauth/token","registration_endpoint":"https://api.example/oauth/register","scopes_supported":["read:account"],"authorization_response_iss_parameter_supported":true,"client_id_metadata_document_supported":true}}"#
        )
    };
    stub.answer(200, &[], &document(&stub.url));
    let oauth = stub.oauth(OAuthConfig::new(""));

    let meta = oauth.discover().await.unwrap();
    let seen = stub.last();

    assert_eq!(seen.path, "/.well-known/oauth-authorization-server");
    assert!(!seen.headers.contains_key("authorization"), "discovery sent a bearer token");
    assert_eq!(meta.issuer, stub.url);
    assert!(meta.authorization_response_iss_parameter_supported && meta.client_id_metadata_document_supported);
    assert_eq!(meta.scopes_supported, vec![Scope::ReadAccount]);

    stub.answer(
        201,
        &[],
        r#"{"client_id":"new-1","client_secret":"s3","client_secret_expires_at":0,"redirect_uris":["https://app.example/cb"],"token_endpoint_auth_method":"client_secret_post"}"#,
    );
    let registered = oauth.register("My app", &["https://app.example/cb"], ClientAuthMethod::ClientSecretPost).await.unwrap();
    let seen = stub.last();

    assert_eq!((registered.client_id.as_str(), registered.client_secret.as_deref()), ("new-1", Some("s3")));
    assert!(!format!("{registered:?}").contains("s3\""), "Debug shows the secret");
    assert_eq!((seen.method.as_str(), seen.path.as_str()), ("POST", "/oauth/register"));
    assert_eq!(seen.headers["content-type"], "application/json");
    let sent: Value = serde_json::from_str(&seen.body).unwrap();
    assert_eq!(sent["client_name"], "My app");
    assert_eq!(sent["token_endpoint_auth_method"], "client_secret_post");
    assert_eq!(sent["redirect_uris"][0], "https://app.example/cb");

    oauth.register("", &["https://app.example/cb"], ClientAuthMethod::None).await.unwrap();
    let sent: Value = serde_json::from_str(&stub.last().body).unwrap();
    assert_eq!(sent["token_endpoint_auth_method"], "none");
    assert!(sent.get("client_name").is_none(), "{sent}");

    assert_eq!(oauth.register("", &[], ClientAuthMethod::None).await.unwrap_err().kind(), Some(ErrorKind::InvalidArgument));
    assert_eq!(oauth.register("x", &["https://a/cb"], ClientAuthMethod::ClientSecretBasic).await.unwrap_err().kind(), Some(ErrorKind::InvalidArgument));
}

#[tokio::test]
async fn discovery_refuses_a_document_that_names_another_issuer_than_the_address_it_was_read_from() {
    let stub = Stub::start(200, "{}").await;
    let oauth = stub.oauth(OAuthConfig::new(""));

    for (name, body) in [
        ("another issuer", r#"{"issuer":"https://evil.example","token_endpoint":"https://evil.example/token"}"#.to_owned()),
        ("no issuer", r#"{"token_endpoint":"https://api.example/token"}"#.to_owned()),
        ("an empty issuer", r#"{"issuer":""}"#.to_owned()),
        ("an issuer that only starts the same", format!(r#"{{"issuer":"{}.evil.example"}}"#, stub.url)),
        ("two slashes", format!(r#"{{"issuer":"{}//"}}"#, stub.url)),
    ] {
        stub.answer(200, &[], &body);
        let error = oauth.discover().await.unwrap_err();

        assert_eq!(error.code(), Some(OAuthError::BAD_RESPONSE), "{name}: {error}");
    }

    // The issuer is the base URL exactly: not with a slash more.
    stub.answer(200, &[], &format!(r#"{{"issuer":"{}/"}}"#, stub.url));
    assert_eq!(oauth.discover().await.unwrap_err().code(), Some(OAuthError::BAD_RESPONSE));

    stub.answer(200, &[], &format!(r#"{{"issuer":"{}"}}"#, stub.url));
    assert_eq!(oauth.discover().await.unwrap().issuer, stub.url);

    // A base URL given with a slash is read from the address without it, and the issuer is that one.
    let slash = OAuth::new(OAuthConfig::new("").base_url(format!("{}/", stub.url))).unwrap();
    assert_eq!(slash.discover().await.unwrap().issuer, stub.url);
    assert_eq!(stub.last().path, "/.well-known/oauth-authorization-server");
}

#[tokio::test]
async fn the_loopback_forms_are_accepted_and_another_http_address_is_refused_before_any_request() {
    for base in ["http://127.0.0.1:1", "http://localhost:1", "http://[::1]:1"] {
        assert!(OAuth::new(OAuthConfig::new("a").base_url(base)).is_ok(), "{base}");
    }

    for base in ["http://api.example", "http://10.0.0.1", "http://app.localhost:1"] {
        let error = OAuth::new(OAuthConfig::new("a").base_url(base)).unwrap_err();

        assert_eq!(error.kind(), Some(ErrorKind::Config), "{base}");
    }

    let stub = Stub::start(200, "{}").await;
    let oauth = stub.oauth(OAuthConfig::new(""));

    assert_eq!(oauth.protected_resource_at("http://api.example/custom").await.unwrap_err().kind(), Some(ErrorKind::InvalidArgument));
    assert_eq!(stub.count(), 0);
}

#[tokio::test]
async fn the_protected_resource_is_read_from_the_default_address_or_the_one_a_challenge_names() {
    let stub = Stub::start(200, r#"{"resource":"https://api.example/","authorization_servers":["https://api.example"],"bearer_methods_supported":["header"]}"#).await;
    let oauth = stub.oauth(OAuthConfig::new(""));

    let meta = oauth.protected_resource().await.unwrap();
    assert_eq!((meta.authorization_servers[0].as_str(), stub.last().path.as_str()), ("https://api.example", "/.well-known/oauth-protected-resource"));

    let named = traderspost::oauth::resource_metadata_url(&format!(r#"Bearer realm="api", error="invalid_token", resource_metadata="{}/custom""#, stub.url)).unwrap();
    oauth.protected_resource_at(&named).await.unwrap();
    assert_eq!(stub.last().path, "/custom");
}

#[test]
fn a_client_metadata_document_and_a_callback_work_without_a_server() {
    let document = ClientMetadataDocument {
        client_id: "https://app.example/oauth/client.json".to_owned(),
        client_name: "My app".to_owned(),
        redirect_uris: vec!["com.example.app:/oauth2redirect".to_owned()],
        ..ClientMetadataDocument::default()
    };

    assert!(document.to_json().unwrap().contains("\"token_endpoint_auth_method\":\"none\""));
    assert_eq!(parse_callback("com.example.app:/oauth2redirect?code=abc+d&state=s&iss=https%3A%2F%2Fapi.example", "s", "https://api.example").unwrap(), "abc d");
}

#[tokio::test]
async fn an_error_never_shows_the_user_information_of_an_address_and_such_an_address_is_refused() {
    for base in ["https://user:pw@api.example", "https://user@api.example", "https://api.example\\@evil.example", "https://api.example/a b", "https://api.example/\u{7}", " https://api.example", "http://evil.example\\@localhost"] {
        let error = OAuth::new(OAuthConfig::new("a").base_url(base)).unwrap_err();

        assert_eq!(error.kind(), Some(ErrorKind::Config), "{base:?}");
        assert!(!error.to_string().contains("pw") && !error.to_string().contains("evil"), "{error}");
    }

    let stub = Stub::start(500, "no").await;
    let oauth = stub.oauth(OAuthConfig::new(""));

    for address in ["http://user:pw@localhost:1/x", "https://a.example\\@localhost/x", "https://a.example/x y"] {
        let error = oauth.protected_resource_at(address).await.unwrap_err();

        assert_eq!(error.kind(), Some(ErrorKind::InvalidArgument), "{address}");
        assert!(!error.to_string().contains("pw"), "{error}");
    }

    assert_eq!(stub.count(), 0);
}

#[tokio::test]
async fn a_timeout_of_zero_is_refused_and_one_above_an_hour_is_accepted_and_cut() {
    assert_eq!(OAuth::new(OAuthConfig::new("a").timeout(Duration::ZERO)).unwrap_err().kind(), Some(ErrorKind::Config));
    assert!(OAuth::new(OAuthConfig::new("a").timeout(Duration::MAX)).is_ok());
    assert!(OAuth::new(OAuthConfig::new("a").timeout(Duration::from_millis(1))).is_ok());
}

#[tokio::test]
async fn a_registration_answer_with_a_float_issue_time_keeps_the_one_time_secret() {
    let stub = Stub::start(
        201,
        r#"{"client_id":"new-1","client_secret":"s3cr3t","client_id_issued_at":1700000000.5,"client_secret_expires_at":"never","client_name":7,"redirect_uris":"x","grant_types":[1],"token_endpoint_auth_method":null}"#,
    )
    .await;
    let registered = stub.oauth(OAuthConfig::new("")).register("n", &["https://a/cb"], ClientAuthMethod::ClientSecretPost).await.unwrap();

    assert_eq!((registered.client_id.as_str(), registered.client_secret.as_deref()), ("new-1", Some("s3cr3t")));
    assert!(registered.redirect_uris.is_empty() && registered.client_name.is_empty());

    stub.answer(200, &[], &format!(r#"{{"issuer":"{}","authorization_endpoint":5,"scopes_supported":"all","authorization_response_iss_parameter_supported":"yes"}}"#, stub.url));
    let meta = stub.oauth(OAuthConfig::new("")).discover().await.unwrap();
    assert!(meta.authorization_endpoint.is_empty() && meta.scopes_supported.is_empty() && !meta.authorization_response_iss_parameter_supported);
}

#[tokio::test]
async fn tokens_stored_as_their_fields_are_rebuilt_and_refresh() {
    let stub = Stub::start(200, GOOD_TOKEN).await;
    let oauth = stub.oauth(OAuthConfig::new("app-1"));
    let first = oauth.exchange("c1", "https://a/cb", &verifier(), None).await.unwrap();

    // What the app stores: the four fields, as it likes.
    let (access, refresh, ends, scopes) = (first.access_token.clone(), first.refresh_token.clone(), first.expires_at, first.scopes.clone());
    let rebuilt = traderspost::oauth::TokenSet::new(access, "Bearer", refresh, scopes, ends);

    assert!(!rebuilt.expired(Duration::ZERO));
    oauth.refresh(rebuilt.refresh_token.as_deref().unwrap(), &[], None).await.unwrap();
    assert_eq!(stub.last().form()["refresh_token"], "r2");
}

// The mock TradersPost API.

fn base_url() -> Option<String> {
    match std::env::var("CONTRACT_BASE_URL") {
        Ok(url) if !url.is_empty() => Some(url.trim_end_matches('/').to_string()),
        _ => {
            eprintln!("SKIPPED: CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to run the contract tests");
            None
        }
    }
}

async fn mock(base_url: &str, path: &str) -> Value {
    reqwest::get(format!("{base_url}{path}")).await.unwrap().json().await.unwrap()
}

// The tests share one mock server and its request log, so each one that uses the log holds this lock for its whole run.
static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn helpers(base_url: &str, config: OAuthConfig) -> OAuth {
    OAuth::new(config.base_url(base_url)).unwrap()
}

#[tokio::test]
async fn signing_in_from_the_authorization_request_to_a_refreshed_token() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    mock(&base_url, "/__reset").await;

    let meta = helpers(&base_url, OAuthConfig::new("contract-public")).discover().await.unwrap();
    assert!(meta.authorization_response_iss_parameter_supported && meta.token_endpoint.ends_with("/oauth/token"), "{meta:?}");

    let oauth = helpers(&base_url, OAuthConfig::new("contract-public").with_metadata(&meta));
    let request = oauth.new_authorization_request("https://app.example/cb", &Scope::defaults(), None, None).unwrap();
    assert!(request.url.starts_with(&format!("{}?", meta.authorization_endpoint)), "url {}", request.url);

    let callback = format!(
        "https://app.example/cb?code=contract-code&state={}&iss={}",
        url::form_urlencoded::byte_serialize(request.state.as_bytes()).collect::<String>(),
        url::form_urlencoded::byte_serialize(meta.issuer.as_bytes()).collect::<String>()
    );
    let code = parse_callback(&callback, &request.state, &meta.issuer).unwrap();
    let set = oauth.exchange(&code, "https://app.example/cb", &request.code_verifier, None).await.unwrap();

    assert_eq!((set.access_token.as_str(), set.refresh_token.as_deref()), ("contract-access-1", Some("contract-refresh")));
    assert!(!set.expired(Duration::ZERO));

    let requests = mock(&base_url, "/__requests").await;
    let body = requests.as_array().unwrap().iter().find(|request| request["path"] == "/oauth/token").unwrap()["body"].as_str().unwrap().to_owned();
    let sent: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes()).into_owned().collect();
    let asked: HashMap<String, String> = url::Url::parse(&request.url).unwrap().query_pairs().into_owned().collect();
    assert_eq!(code_challenge(&sent["code_verifier"]), asked["code_challenge"], "the challenge of the authorization URL is not S256 of the verifier sent");

    let renewed = oauth.refresh(set.refresh_token.as_deref().unwrap(), &[Scope::ReadAccount], None).await.unwrap();
    assert_eq!((renewed.access_token.as_str(), renewed.refresh_token.as_deref()), ("contract-access-2", Some("contract-refresh-2")));
    assert_eq!(renewed.scopes.len(), 1);
}

#[tokio::test]
async fn a_confidential_app_proves_itself_as_post_or_basic_and_a_wrong_secret_is_refused() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };

    for method in [ClientAuthMethod::ClientSecretPost, ClientAuthMethod::ClientSecretBasic] {
        let oauth = helpers(&base_url, OAuthConfig::new("contract-confidential").client_secret("contract-secret").client_auth(method));
        oauth.refresh("contract-refresh", &[], None).await.unwrap_or_else(|error| panic!("{method}: {error}"));

        let wrong = helpers(&base_url, OAuthConfig::new("contract-confidential").client_secret("wrong").client_auth(method));
        let error = wrong.refresh("contract-refresh", &[], None).await.unwrap_err();
        let refusal = error.oauth_error().unwrap_or_else(|| panic!("{method}: {error}"));

        assert_eq!((refusal.code.as_str(), refusal.status), ("invalid_client", 401), "{method}");
        assert_eq!(method == ClientAuthMethod::ClientSecretBasic, refusal.challenge.as_deref().is_some_and(|challenge| challenge.starts_with("Basic")), "{method}: {:?}", refusal.challenge);
    }
}

#[tokio::test]
async fn the_errors_of_the_token_endpoint_are_oauth_errors() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let oauth = helpers(&base_url, OAuthConfig::new("contract-public"));
    let verifier = new_code_verifier().unwrap();

    let results = [
        ("a used code", oauth.exchange("contract-used-code", "https://a/cb", &verifier, None).await.map(drop), "invalid_grant"),
        ("a revoked refresh token", oauth.refresh("contract-revoked", &[], None).await.map(drop), "invalid_grant"),
        ("a scope the grant never had", oauth.refresh("contract-refresh", &[Scope::Other("read:everything".to_owned())], None).await.map(drop), "invalid_scope"),
        ("another resource", oauth.refresh("contract-refresh", &[], Some("https://other.example/")).await.map(drop), "invalid_target"),
    ];

    for (name, result, code) in results {
        let error = result.unwrap_err();
        let refusal = error.oauth_error().unwrap_or_else(|| panic!("{name}: {error}"));

        assert_eq!((refusal.code.as_str(), refusal.status), (code, 400), "{name}");
    }

    let limited = helpers(&base_url, OAuthConfig::new("contract-limited"));
    let error = limited.refresh("contract-refresh", &[], None).await.unwrap_err();
    let refusal = error.oauth_error().unwrap_or_else(|| panic!("{error}"));

    assert_eq!((refusal.code.as_str(), refusal.status, refusal.retry_after), ("temporarily_unavailable", 429, Some(Duration::from_secs(1))));
}

#[tokio::test]
async fn the_refresh_token_rotates_and_an_old_one_revokes_the_chain() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let oauth = helpers(&base_url, OAuthConfig::new("contract-public"));

    let first = oauth.refresh("contract-rot-rust.0", &[], None).await.unwrap();
    assert_eq!(first.refresh_token.as_deref(), Some("contract-rot-rust.1"));

    let second = oauth.refresh(first.refresh_token.as_deref().unwrap(), &[], None).await.unwrap();
    assert_eq!(second.refresh_token.as_deref(), Some("contract-rot-rust.2"));

    for (name, token) in [("an old token", "contract-rot-rust.0"), ("the newest token of a revoked chain", "contract-rot-rust.2")] {
        let error = oauth.refresh(token, &[], None).await.unwrap_err();
        let refusal = error.oauth_error().unwrap_or_else(|| panic!("{name}: {error}"));

        assert_eq!((refusal.code.as_str(), refusal.status), ("invalid_grant", 400), "{name}");
    }
}

#[tokio::test]
async fn registering_an_app_and_reading_the_protected_resource() {
    let _guard = LOCK.lock().await;
    let Some(base_url) = base_url() else { return };
    let oauth = helpers(&base_url, OAuthConfig::new(""));

    let public = oauth.register("My app", &["https://app.example/cb"], ClientAuthMethod::None).await.unwrap();
    assert_eq!((public.client_id.as_str(), public.client_secret.as_deref()), ("contract-public", None));

    let confidential = oauth.register("", &["https://app.example/cb"], ClientAuthMethod::ClientSecretPost).await.unwrap();
    assert_eq!(confidential.client_secret.as_deref(), Some("contract-secret"));

    let error = oauth.register("", &[""; 21], ClientAuthMethod::None).await.unwrap_err();
    assert_eq!(error.code(), Some("invalid_redirect_uri"), "{error}");

    let resource = oauth.protected_resource().await.unwrap();
    assert_eq!(resource.authorization_servers.len(), 1);
}

// The shared tables of oauth_vectors.json: the nine SDKs drive the same cases, so none can drift. The cases are never copied here.

fn cases(table: &str) -> Vec<Value> {
    vectors()[table]["cases"].as_array().unwrap_or_else(|| panic!("no table {table}")).clone()
}

fn cap() -> Duration {
    Duration::from_secs(vectors()["capSeconds"].as_u64().unwrap())
}

/// What an error says about an address must not carry its user information.
fn assert_no_secret_in(error: &traderspost::oauth::Error, url: &str, name: &str) {
    let text = error.to_string();
    let userinfo = url.split_once("://").and_then(|(_, rest)| rest.split('/').next()).and_then(|authority| authority.rsplit_once('@')).map(|(userinfo, _)| format!("{userinfo}@"));

    assert!(!text.contains("pw"), "{name}: {text}");
    assert!(userinfo.is_none_or(|userinfo| !text.contains(&userinfo)), "{name}: {text}");
}

#[tokio::test]
async fn the_addresses_table_is_accepted_or_refused_as_a_base_url_an_endpoint_and_a_resource_address() {
    let stub = Stub::start(200, "{}").await;
    let table = cases("addresses");

    assert!(!table.is_empty());

    for case in &table {
        let (name, url, ok) = (case["name"].as_str().unwrap(), case["url"].as_str().unwrap(), case["ok"].as_bool().unwrap());
        let configs: [(&str, OAuthConfig); 4] = [
            ("base url", OAuthConfig::new("a").base_url(url)),
            ("token endpoint", OAuthConfig::new("a").token_endpoint(url)),
            ("authorization endpoint", OAuthConfig::new("a").authorization_endpoint(url)),
            ("registration endpoint", OAuthConfig::new("a").registration_endpoint(url)),
        ];

        for (place, config) in configs {
            match OAuth::new(config) {
                Ok(_) => assert!(ok, "{name}: {place} {url:?} was accepted"),
                Err(error) => {
                    assert!(!ok, "{name}: {place} {url:?} was refused: {error}");
                    assert_eq!(error.kind(), Some(ErrorKind::Config), "{name}: {place}");
                    assert_no_secret_in(&error, url, name);
                }
            }
        }

        if !ok {
            let error = stub.oauth(OAuthConfig::new("")).protected_resource_at(url).await.unwrap_err();

            assert_eq!(error.kind(), Some(ErrorKind::InvalidArgument), "{name}: resource {url:?}");
            assert_no_secret_in(&error, url, name);
        } else if let Some(host) = url::Url::parse(url).ok().filter(|parsed| parsed.scheme() == "https").and_then(|parsed| parsed.host_str().map(str::to_owned)) {
            // An accepted https address is fetched: the name is pinned to a closed local port, so it is the connection that fails, not the check.
            let http = reqwest::Client::builder().resolve(&host, "127.0.0.1:1".parse().unwrap()).redirect(reqwest::redirect::Policy::none()).build().unwrap();
            let error = OAuth::new(OAuthConfig::new("").http_client(http)).unwrap().protected_resource_at(url).await.unwrap_err();

            assert_ne!(error.kind(), Some(ErrorKind::InvalidArgument), "{name}: resource {url:?} was refused as an argument");
        }
    }

    assert_eq!(stub.count(), 0, "a refused address made a request");
}

#[tokio::test]
async fn the_loopback_addresses_of_the_table_are_accepted_as_a_resource_address() {
    for case in cases("addresses").iter().filter(|case| case["ok"].as_bool().unwrap() && case["url"].as_str().unwrap().starts_with("http://")) {
        let url = case["url"].as_str().unwrap();
        let error = OAuth::new(OAuthConfig::new("")).unwrap().protected_resource_at(url).await.unwrap_err();

        assert_ne!(error.kind(), Some(ErrorKind::InvalidArgument), "{}: {url:?} was refused as an argument", case["name"]);
    }
}

#[tokio::test]
async fn the_lifetimes_table_gives_the_expiry_of_a_token_answer() {
    let table = cases("lifetimes");
    let (stub, cap) = (Stub::start(200, "{}").await, cap());

    assert_eq!(cap, Duration::from_secs(315_360_000));

    for case in &table {
        let name = case["name"].as_str().unwrap();
        let mut body = serde_json::json!({"access_token": "at"});

        if !case["absent"].as_bool().unwrap_or(false) {
            body["expires_in"] = case["expiresIn"].clone();
        }

        stub.answer(200, &[], &body.to_string());
        let before = std::time::SystemTime::now();
        let set = stub.oauth(OAuthConfig::new("app-1")).exchange("c", "https://a/cb", &verifier(), None).await.unwrap_or_else(|error| panic!("{name}: {error}"));
        let seconds_from_now = |at: std::time::SystemTime| at.duration_since(before).map_or(0.0, |wait| wait.as_secs_f64());

        match &case["expect"] {
            Value::Number(number) => {
                let want = number.as_f64().unwrap();
                let ends = set.expires_at.unwrap_or_else(|| panic!("{name}: no expiry"));

                assert!((seconds_from_now(ends) - want).abs() <= 2.0, "{name}: {}", seconds_from_now(ends));
                assert!(!set.expired(Duration::ZERO), "{name}");
                assert!(set.expired(Duration::from_secs(number.as_u64().unwrap() + 10)), "{name}");
            }
            Value::String(kind) if kind == "now" => {
                assert!(set.expires_at.is_some() && set.expired(Duration::ZERO), "{name}");
            }
            Value::String(kind) if kind == "none" => {
                assert_eq!(set.expires_at, None, "{name}");
                assert!(!set.expired(Duration::MAX), "{name}");
            }
            Value::String(kind) if kind == "capped" => {
                let ends = set.expires_at.unwrap_or_else(|| panic!("{name}: no expiry"));

                assert!((seconds_from_now(ends) - cap.as_secs_f64()).abs() <= 2.0, "{name}: {}", seconds_from_now(ends));
            }
            other => panic!("{name}: unknown expectation {other}"),
        }
    }
}

#[tokio::test]
async fn the_retry_after_table_gives_the_wait_of_a_429_of_the_oauth_endpoints() {
    let stub = Stub::start(429, r#"{"error":"temporarily_unavailable"}"#).await;
    let cap = cap();

    for case in cases("retryAfter") {
        let (name, header) = (case["name"].as_str().unwrap(), case["header"].as_str().unwrap());
        let want = match &case["expect"] {
            Value::Number(number) => Some(Duration::from_secs(number.as_u64().unwrap())),
            Value::String(kind) if kind == "none" => None,
            Value::String(kind) if kind == "capped" => Some(cap),
            other => panic!("{name}: unknown expectation {other}"),
        };

        stub.answer(429, &[("Retry-After", header)], r#"{"error":"temporarily_unavailable"}"#);

        let oauth = stub.oauth(OAuthConfig::new("app-1"));
        let from_token = oauth.refresh("r", &[], None).await.unwrap_err();
        let from_registration = oauth.register("n", &["https://a/cb"], ClientAuthMethod::None).await.unwrap_err();

        assert_eq!(from_token.oauth_error().unwrap().retry_after, want, "{name}: token endpoint");
        assert_eq!(from_registration.oauth_error().unwrap().retry_after, want, "{name}: registration endpoint");
    }
}

#[tokio::test]
async fn the_tokens_table_gives_the_tokens_of_a_200_or_a_bad_response() {
    let stub = Stub::start(200, "{}").await;
    let table = cases("tokens");

    assert!(!table.is_empty());

    for case in &table {
        let name = case["name"].as_str().unwrap();

        stub.answer(200, &[], &case["body"].to_string());
        let result = stub.oauth(OAuthConfig::new("app-1")).exchange("c", "https://a/cb", &verifier(), None).await;

        if let Some(failure) = case["failure"].as_str() {
            assert_eq!(result.unwrap_err().code(), Some(failure), "{name}");
            continue;
        }

        let set = result.unwrap_or_else(|error| panic!("{name}: {error}"));
        let want = &case["expect"];
        let scopes: Vec<String> = want["scopes"].as_array().unwrap().iter().map(|scope| scope.as_str().unwrap().to_owned()).collect();

        assert_eq!(set.access_token, want["accessToken"].as_str().unwrap(), "{name}");
        assert_eq!(set.token_type, want["tokenType"].as_str().unwrap(), "{name}");
        assert_eq!(set.refresh_token.as_deref(), want["refreshToken"].as_str(), "{name}");
        assert_eq!(set.scopes.iter().map(Scope::to_string).collect::<Vec<_>>(), scopes, "{name}");
        assert_eq!(set.expires_at.is_some(), want["expires"] == "set", "{name}");
    }
}

#[tokio::test]
async fn the_registrations_table_gives_the_client_of_a_201_or_a_bad_response() {
    let stub = Stub::start(201, "{}").await;
    let table = cases("registrations");

    assert!(!table.is_empty());

    for case in &table {
        let name = case["name"].as_str().unwrap();

        stub.answer(201, &[], &case["body"].to_string());
        let result = stub.oauth(OAuthConfig::new("")).register("n", &["https://a/cb"], ClientAuthMethod::ClientSecretPost).await;

        if let Some(failure) = case["failure"].as_str() {
            assert_eq!(result.unwrap_err().code(), Some(failure), "{name}");
            continue;
        }

        let registered = result.unwrap_or_else(|error| panic!("{name}: {error}"));

        assert_eq!(registered.client_id, case["expect"]["clientId"].as_str().unwrap(), "{name}");
        assert_eq!(registered.client_secret.as_deref(), case["expect"]["clientSecret"].as_str(), "{name}");
    }
}

#[test]
fn the_client_metadata_table_is_written_or_refused() {
    let table = cases("clientMetadata");

    assert!(!table.is_empty());

    for case in &table {
        let name = case["name"].as_str().unwrap();
        let document = ClientMetadataDocument {
            client_id: case["clientId"].as_str().unwrap().to_owned(),
            client_name: case["clientName"].as_str().unwrap().to_owned(),
            redirect_uris: case["redirectUris"].as_array().unwrap().iter().map(|uri| uri.as_str().unwrap().to_owned()).collect(),
            ..ClientMetadataDocument::default()
        };

        match document.to_json() {
            Ok(json) => {
                assert!(case["ok"].as_bool().unwrap(), "{name}: was written");
                assert_eq!(serde_json::from_str::<Value>(&json).unwrap()["client_id"], case["clientId"], "{name}");
            }
            Err(error) => {
                assert!(!case["ok"].as_bool().unwrap(), "{name}: was refused: {error}");
                assert!(matches!(error, traderspost::oauth::Error::Client(traderspost::Error::InvalidArgument(_))), "{name}: {error}");
            }
        }
    }
}

/// The names of the Rust column of the `api` manifest, as the test below references them one by one so that a rename breaks the build.
fn api_names() -> std::collections::BTreeMap<String, String> {
    let vectors = vectors();
    let api = &vectors["api"];
    let mut names = std::collections::BTreeMap::new();

    for group in ["operations", "types", "errorFields", "tokenSetFields", "authorizationRequestFields", "registeredClientFields", "errorCodeNames", "scopes"] {
        for (key, value) in api[group].as_object().unwrap() {
            // A member of the scope group is keyed by its string value, the others by their manifest name; a null is not in this language.
            if let Some(name) = value.as_str().or_else(|| value["rust"].as_str()) {
                names.insert(format!("{group}.{key}"), name.to_owned());
            }
        }
    }

    names
}

#[test]
fn the_api_manifest_names_exist_in_the_rust_sdk() {
    let manifest = api_names();
    // The same names as the manifest has for Rust. A manifest edit breaks this equality; a rename breaks the build below.
    let literal: std::collections::BTreeMap<String, String> = [
        ("operations.construct", "OAuth::new"),
        ("operations.withMetadata", "with_metadata"),
        ("operations.discover", "discover"),
        ("operations.protectedResource", "protected_resource"),
        ("operations.protectedResourceAt", "protected_resource_at"),
        ("operations.resourceMetadataUrl", "resource_metadata_url"),
        ("operations.newCodeVerifier", "new_code_verifier"),
        ("operations.codeChallenge", "code_challenge"),
        ("operations.newAuthorizationRequest", "new_authorization_request"),
        ("operations.parseCallback", "parse_callback"),
        ("operations.exchange", "exchange"),
        ("operations.refresh", "refresh"),
        ("operations.register", "register"),
        ("operations.clientMetadataDocumentJson", "to_json"),
        ("operations.defaultScopes", "defaults"),
        ("operations.tokenSet.expired", "expired"),
        ("types.oauth", "OAuth"),
        ("types.config", "OAuthConfig"),
        ("types.error", "OAuthError"),
        ("types.oauthMetadata", "OAuthMetadata"),
        ("types.protectedResourceMetadata", "ProtectedResourceMetadata"),
        ("types.registeredClient", "RegisteredClient"),
        ("types.clientMetadataDocument", "ClientMetadataDocument"),
        ("types.authorizationRequest", "AuthorizationRequest"),
        ("types.tokenSet", "TokenSet"),
        ("types.scope", "Scope"),
        ("types.clientAuthMethod", "ClientAuthMethod"),
        ("errorFields.code", "code"),
        ("errorFields.description", "description"),
        ("errorFields.status", "status"),
        ("errorFields.retryAfter", "retry_after"),
        ("errorFields.challenge", "challenge"),
        ("tokenSetFields.accessToken", "access_token"),
        ("tokenSetFields.tokenType", "token_type"),
        ("tokenSetFields.refreshToken", "refresh_token"),
        ("tokenSetFields.scopes", "scopes"),
        ("tokenSetFields.expiresAt", "expires_at"),
        ("authorizationRequestFields.url", "url"),
        ("authorizationRequestFields.state", "state"),
        ("authorizationRequestFields.codeVerifier", "code_verifier"),
        ("registeredClientFields.clientId", "client_id"),
        ("registeredClientFields.clientSecret", "client_secret"),
        ("registeredClientFields.clientIdIssuedAt", "client_id_issued_at"),
        ("registeredClientFields.clientSecretExpiresAt", "client_secret_expires_at"),
        ("registeredClientFields.clientName", "client_name"),
        ("registeredClientFields.redirectUris", "redirect_uris"),
        ("registeredClientFields.grantTypes", "grant_types"),
        ("registeredClientFields.responseTypes", "response_types"),
        ("registeredClientFields.tokenEndpointAuthMethod", "token_endpoint_auth_method"),
        ("errorCodeNames.state_mismatch", "STATE_MISMATCH"),
        ("errorCodeNames.issuer_mismatch", "ISSUER_MISMATCH"),
        ("errorCodeNames.missing_code", "MISSING_CODE"),
        ("errorCodeNames.bad_response", "BAD_RESPONSE"),
        ("scopes.read:account", "ReadAccount"),
        ("scopes.read:trading", "ReadTrading"),
        ("scopes.write:config", "WriteConfig"),
        ("scopes.write:trading:paper", "WriteTradingPaper"),
        ("scopes.write:trading:live", "WriteTradingLive"),
        ("scopes.stream:market", "StreamMarket"),
        ("scopes.stream:trading", "StreamTrading"),
        ("scopes.defaults", "defaults"),
    ]
    .into_iter()
    .map(|(key, name)| (key.to_owned(), name.to_owned()))
    .collect();

    assert_eq!(manifest, literal, "the manifest's Rust names changed: update this test and the SDK");
}

#[tokio::test]
async fn the_api_manifest_names_are_referenced_directly() {
    use traderspost::oauth::{OAuthMetadata, ProtectedResourceMetadata, RegisteredClient, TokenSet};

    let vectors = vectors();
    let api = &vectors["api"];

    // Types and operations: a rename of any of these breaks the build.
    let config: OAuthConfig = OAuthConfig::new("app-1").base_url("https://api.example.test");
    let oauth: OAuth = OAuth::new(config.clone()).unwrap();
    let _with_metadata: OAuthConfig = config.with_metadata(&OAuthMetadata::default());
    let _discover = OAuth::discover;
    let _protected_resource = OAuth::protected_resource;
    let _protected_resource_at = OAuth::protected_resource_at;
    let _register = OAuth::register;
    let _exchange = OAuth::exchange;
    let _refresh = OAuth::refresh;
    let _protected: Option<ProtectedResourceMetadata> = None;
    let _method = ClientAuthMethod::None;
    let verifier: String = new_code_verifier().unwrap();
    let _challenge: String = code_challenge(&verifier);
    let _resource_url: Option<String> = traderspost::oauth::resource_metadata_url("Bearer");
    let request: traderspost::oauth::AuthorizationRequest = oauth.new_authorization_request("https://a.example/cb", &Scope::defaults(), None, None).unwrap_or_else(|_| traderspost::oauth::AuthorizationRequest::new("", "", ""));
    let _callback = parse_callback;
    let document = ClientMetadataDocument::default();
    let _json: traderspost::oauth::Result<String> = document.to_json();
    let _defaults: Vec<Scope> = Scope::defaults();

    // The fields, by reading each one.
    let set = TokenSet::new("a", "Bearer", None, vec![], None);
    let _token_fields: (&String, &String, &Option<String>, &Vec<Scope>, &Option<std::time::SystemTime>) = (&set.access_token, &set.token_type, &set.refresh_token, &set.scopes, &set.expires_at);
    let _expired: bool = set.expired(Duration::ZERO);
    let _request_fields: (&String, &String, &String) = (&request.url, &request.state, &request.code_verifier);
    let registered = RegisteredClient::new("c", None);
    let _registered_fields = (
        &registered.client_id,
        &registered.client_secret,
        registered.client_id_issued_at,
        registered.client_secret_expires_at,
        &registered.client_name,
        &registered.redirect_uris,
        &registered.grant_types,
        &registered.response_types,
        &registered.token_endpoint_auth_method,
    );
    let error = OAuthError { code: String::new(), description: String::new(), status: 0, retry_after: None, challenge: None };
    let _error_fields = (&error.code, &error.description, error.status, error.retry_after, &error.challenge);

    // The four codes are the error's code values as the manifest spells them.
    let codes: Vec<&str> = vec![OAuthError::STATE_MISMATCH, OAuthError::ISSUER_MISMATCH, OAuthError::MISSING_CODE, OAuthError::BAD_RESPONSE];
    let listed: Vec<String> = api["errorCodes"].as_array().unwrap().iter().map(|code| code.as_str().unwrap().to_owned()).collect();

    assert_eq!(codes, listed);

    // The scope members, with the string values of the manifest, in its order; the defaults helper returns the default list.
    let members = [Scope::ReadAccount, Scope::ReadTrading, Scope::WriteConfig, Scope::WriteTradingPaper, Scope::WriteTradingLive, Scope::StreamMarket, Scope::StreamTrading];
    let wanted: Vec<&str> = vectors["scopes"].as_array().unwrap().iter().map(|scope| scope.as_str().unwrap()).collect();

    assert_eq!(members.iter().map(Scope::as_str).collect::<Vec<_>>(), wanted);
    assert_eq!(Scope::defaults().iter().map(Scope::as_str).collect::<Vec<_>>(), vectors["defaultScopes"].as_array().unwrap().iter().map(|scope| scope.as_str().unwrap()).collect::<Vec<_>>());

    for (value, member) in api["scopes"].as_object().unwrap().iter().filter(|(value, _)| value.contains(':')) {
        let variant = members.iter().find(|scope| scope.as_str() == value).unwrap_or_else(|| panic!("no member for {value}"));

        assert_eq!(format!("{variant:?}"), member["rust"].as_str().unwrap(), "{value}");
    }
}
