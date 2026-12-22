//! A private certificate authority: a local TLS server signed by a throwaway CA made here, reached by the REST client and by the
//! socket of a stream. Without the CA the TLS handshake fails; with `ca_certificate_pem` both work.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, SanType};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use traderspost::streaming::{Endpoint, Event, Message, SessionSource, Subscription, Ticket};
use traderspost::{Client, Error};

struct Authority {
    pem: String,
    acceptor: TlsAcceptor,
}

/// A throwaway CA, and a server certificate for 127.0.0.1 signed by it.
#[allow(deprecated)]
fn authority() -> Authority {
    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.distinguished_name.push(DnType::CommonName, "Throwaway test CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();

    let server_key = KeyPair::generate().unwrap();
    let mut server_params = CertificateParams::new(Vec::new()).unwrap();
    server_params.subject_alt_names = vec![SanType::IpAddress("127.0.0.1".parse().unwrap())];
    let server = server_params.signed_by(&server_key, &ca, &ca_key).unwrap();

    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![server.der().clone()], rustls::pki_types::PrivateKeyDer::try_from(server_key.serialize_der()).unwrap())
        .unwrap();

    Authority { pem: ca.pem(), acceptor: TlsAcceptor::from(Arc::new(config)) }
}

/// An HTTPS server that answers every request with an account.
async fn https_server(authority: &Authority) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = authority.acceptor.clone();

    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else { return };
            let acceptor = acceptor.clone();

            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(socket).await else { return };
                let mut buffer = vec![0u8; 8192];
                let _ = tls.read(&mut buffer).await;
                let body = r#"{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"Private CA","status":"paid","timezone":"UTC","is_active":true}"#;
                let answer = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = tls.write_all(answer.as_bytes()).await;
                let _ = tls.shutdown().await;
            });
        }
    });

    format!("https://{address}")
}

/// A secure WebSocket server that says hello to whoever connects.
async fn wss_server(authority: &Authority) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = authority.acceptor.clone();

    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else { return };
            let acceptor = acceptor.clone();

            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(socket).await else { return };
                let echo = |_: &tokio_tungstenite::tungstenite::handshake::server::Request, mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                    response.headers_mut().insert("sec-websocket-protocol", "traderspost.v1".parse().unwrap());
                    Ok(response)
                };
                let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(tls, echo).await else { return };
                let hello = serde_json::json!({
                    "type": "hello", "ts": "2026-01-02T15:04:06Z", "protocol": "traderspost.stream.v1", "session_id": "ses_1", "expires_at": "2026-01-02T15:19:06Z",
                    "heartbeat_interval_ms": 25000, "limits": { "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 }, "accounts": [], "sources": []
                });
                let _ = socket.send(tokio_tungstenite::tungstenite::Message::text(hello.to_string())).await;
                while socket.next().await.is_some() {}
            });
        }
    });

    format!("wss://{address}/stream/market")
}

struct Sessions(String);

#[async_trait]
impl SessionSource for Sessions {
    async fn open(&self, _endpoint: Endpoint) -> Result<Ticket, Error> {
        Ok(Ticket { url: self.0.clone(), ticket: "t1".to_owned(), subprotocol: "traderspost.v1".to_owned() })
    }
}

#[tokio::test]
async fn the_rest_client_trusts_a_private_ca_only_when_told_to() {
    let authority = authority();
    let base_url = https_server(&authority).await;

    let without = Client::builder().token("any").base_url(&base_url).timeout(Duration::from_secs(5)).build().unwrap();
    let error = without.account().get().await.unwrap_err();
    assert!(error.is_connection(), "an unknown CA is refused: {error:?}");

    let with = Client::builder().token("any").base_url(&base_url).timeout(Duration::from_secs(5)).ca_certificate_pem(&authority.pem).build().unwrap();
    assert_eq!(with.account().get().await.unwrap().name, "Private CA");

    let path = std::env::temp_dir().join(format!("traderspost-test-ca-{}.pem", std::process::id()));
    std::fs::write(&path, &authority.pem).unwrap();
    let from_file = Client::builder().token("any").base_url(&base_url).ca_certificate_file(&path).build().unwrap();
    let name = from_file.account().get().await.unwrap().name;
    let _ = std::fs::remove_file(&path);
    assert_eq!(name, "Private CA");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stream_socket_trusts_a_private_ca_only_when_told_to() {
    let authority = authority();
    let url = wss_server(&authority).await;

    // Without the CA the handshake fails and the stream reports a reconnect (the TLS handshake failed).
    let without = Client::builder().token("any").base_url("http://127.0.0.1:9").build().unwrap();
    let mut stream = without.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).session_source(Sessions(url.clone())).connect().unwrap();
    let event = tokio::time::timeout(Duration::from_secs(10), stream.next()).await.unwrap().unwrap().unwrap();
    assert!(matches!(&event, Event::Reconnecting { reason, .. } if reason.contains("TLS")), "{event:?}");
    stream.close().await;

    // With it the socket connects and hello arrives.
    let with = Client::builder().token("any").base_url("http://127.0.0.1:9").ca_certificate_pem(&authority.pem).build().unwrap();
    let mut stream = with.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL"])).session_source(Sessions(url)).connect().unwrap();
    let event = tokio::time::timeout(Duration::from_secs(10), stream.next()).await.unwrap().unwrap().unwrap();
    assert!(matches!(event, Event::Message(Message::Hello(_))), "{event:?}");
    stream.close().await;
}

#[tokio::test]
async fn the_oauth_helpers_trust_a_private_ca_with_the_option_of_the_client() {
    let authority = authority();
    let base_url = https_server(&authority).await;
    let config = || traderspost::oauth::OAuthConfig::new("app").base_url(&base_url);

    let without = traderspost::oauth::OAuth::new(config()).unwrap().protected_resource().await.unwrap_err();
    assert_eq!(without.kind(), Some(traderspost::ErrorKind::Connection), "{without:?}");

    // The server answers an account, which is no description of a resource: reaching the parser is what says TLS worked.
    let with = traderspost::oauth::OAuth::new(config().ca_certificate_pem(&authority.pem)).unwrap().protected_resource().await;
    assert!(!matches!(&with, Err(error) if error.kind() == Some(traderspost::ErrorKind::Connection)), "{with:?}");

    let path = std::env::temp_dir().join(format!("traderspost-oauth-ca-{}.pem", std::process::id()));
    std::fs::write(&path, &authority.pem).unwrap();
    let from_file = traderspost::oauth::OAuth::new(config().ca_certificate_file(&path)).unwrap().protected_resource().await;
    let _ = std::fs::remove_file(&path);
    assert!(!matches!(&from_file, Err(error) if error.kind() == Some(traderspost::ErrorKind::Connection)), "{from_file:?}");

    let both = traderspost::oauth::OAuth::new(config().ca_certificate_pem(&authority.pem).http_client(reqwest::Client::new()));
    assert_eq!(both.unwrap_err().kind(), Some(traderspost::ErrorKind::Config));
}
