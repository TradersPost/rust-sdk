//! The token example of the README (the block with `client_for`), run against a server that revokes the way TradersPost does.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Condvar;
use std::time::SystemTime;

use tokio::sync::mpsc;
use traderspost::oauth::OAuthConfig;

include!(concat!(env!("OUT_DIR"), "/readme_client_for.rs"));

/// A server that rotates refresh tokens as TradersPost does: a token that reaches it a second time revokes the grant, access tokens
/// included. A token request is answered when `release` has run; API calls are answered at once.
#[derive(Default)]
struct Server {
    refreshes: AtomicUsize,
    revoked: AtomicBool,
    released: (std::sync::Mutex<bool>, Condvar),
}

impl Server {
    fn release(&self) {
        *self.released.0.lock().unwrap() = true;
        self.released.1.notify_all();
    }

    fn start() -> (Arc<Server>, String, mpsc::UnboundedReceiver<()>) {
        let server = Arc::new(Server::default());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (arrived, arrivals) = mpsc::unbounded_channel();
        let shared = server.clone();

        std::thread::spawn(move || {
            for connection in listener.incoming() {
                let (server, arrived, connection) = (shared.clone(), arrived.clone(), connection.unwrap());
                std::thread::spawn(move || server.answer(connection, arrived));
            }
        });

        (server, url, arrivals)
    }

    fn answer(&self, mut connection: TcpStream, arrived: mpsc::UnboundedSender<()>) {
        let mut request = Vec::new();
        let mut chunk = [0; 8192];
        let head = loop {
            let read = connection.read(&mut chunk).unwrap_or(0);
            request.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&request).into_owned();

            if read == 0 || text.contains("\r\n\r\n") && (!text.starts_with("POST") || text.contains("refresh_token=")) {
                break text;
            }
        };

        let (status, body) = if head.starts_with("POST /oauth/token") {
            let again = self.refreshes.fetch_add(1, Ordering::SeqCst) > 0;
            let _ = arrived.send(());
            let mut released = self.released.0.lock().unwrap();

            while !*released {
                released = self.released.1.wait(released).unwrap();
            }

            if again {
                self.revoked.store(true, Ordering::SeqCst);
                ("400 Bad Request", r#"{"error":"invalid_grant"}"#)
            } else {
                ("200 OK", r#"{"access_token":"new-access","token_type":"Bearer","expires_in":3600,"refresh_token":"new-refresh"}"#)
            }
        } else {
            assert!(head.to_lowercase().contains("authorization: bearer new-access"), "the call was not sent the new access token: {head}");
            ("200 OK", "{}")
        };

        let _ = write!(connection, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    }
}

fn expired_tokens() -> TokenSet {
    TokenSet::new("old-access", "Bearer", Some("old-refresh".to_owned()), Vec::new(), Some(SystemTime::now()))
}

fn oauth(url: &str) -> OAuth {
    OAuth::new(OAuthConfig::new("app").base_url(url)).unwrap()
}

/// What the token provider refused the call with; `None` when the call was sent.
async fn get(client: &traderspost::Client) -> Option<String> {
    let error = client.account().get().await.err()?;

    if !matches!(error, traderspost::Error::TokenProvider { .. }) {
        return None;
    }

    let mut cause: &dyn std::error::Error = &error;

    while let Some(source) = cause.source() {
        cause = source;
    }

    Some(cause.to_string())
}

/// A store of memory; several clients on one stand for several processes.
struct Memory {
    tokens: std::sync::Mutex<TokenSet>,
    locked: Arc<(std::sync::Mutex<bool>, Condvar)>,
    /// The lock holds nobody back.
    lost: AtomicBool,
    /// The store refuses the new tokens.
    full: AtomicBool,
}

struct Unlock(Arc<(std::sync::Mutex<bool>, Condvar)>);

impl Drop for Unlock {
    fn drop(&mut self) {
        *self.0 .0.lock().unwrap() = false;
        self.0 .1.notify_all();
    }
}

impl TokenStore for Memory {
    fn lock(&self) -> Result<Box<dyn Send>, Failure> {
        if self.lost.load(Ordering::SeqCst) {
            return Ok(Box::new(()));
        }

        let mut locked = self.locked.0.lock().unwrap();

        while *locked {
            locked = self.locked.1.wait(locked).unwrap();
        }

        *locked = true;

        Ok(Box::new(Unlock(self.locked.clone())))
    }

    fn load(&self) -> Result<TokenSet, Failure> {
        Ok(self.tokens.lock().unwrap().clone())
    }

    fn save(&self, tokens: &TokenSet) -> Result<(), Failure> {
        if self.full.load(Ordering::SeqCst) && tokens.access_token == "new-access" {
            return Err("disk full".into());
        }

        *self.tokens.lock().unwrap() = tokens.clone();

        Ok(())
    }
}

fn store() -> Arc<Memory> {
    Arc::new(Memory { tokens: std::sync::Mutex::new(expired_tokens()), locked: Arc::default(), lost: AtomicBool::new(false), full: AtomicBool::new(false) })
}

/// A client on the store, as another process has.
fn process(store: &Arc<Memory>, api: &str, token_server: &str) -> (traderspost::Client, Renewals) {
    client_for(oauth(token_server), store.clone(), traderspost::Client::builder().base_url(api)).unwrap()
}

fn spawn_get(client: &traderspost::Client) -> tokio::task::JoinHandle<Option<String>> {
    let client = client.clone();

    tokio::spawn(async move { get(&client).await })
}

fn refresh_token(store: &Memory) -> Option<String> {
    store.load().unwrap().refresh_token
}

#[tokio::test]
async fn a_call_that_is_dropped_keeps_the_rotated_token_and_wait_waits_for_it() {
    let (server, url, mut arrivals) = Server::start();
    let store = store();
    let (client, renewals) = process(&store, &url, &url);
    let first = spawn_get(&client);
    arrivals.recv().await.unwrap();
    assert_eq!(refresh_token(&store), None, "out of the store while it is sent");
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    server.release();
    renewals.wait().await.unwrap();

    assert_eq!(refresh_token(&store).as_deref(), Some("new-refresh"));
    assert_eq!(get(&client).await, None);
    assert_eq!(server.refreshes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn calls_and_processes_share_one_refresh() {
    let (server, url, mut arrivals) = Server::start();
    let store = store();
    let (a, _) = process(&store, &url, &url);
    let first = spawn_get(&a);
    arrivals.recv().await.unwrap();
    let second = spawn_get(&a);
    let third = spawn_get(&process(&store, &url, &url).0);
    server.release();

    for call in [first, second, third] {
        assert_eq!(call.await.unwrap(), None);
    }

    assert_eq!(server.refreshes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_process_whose_save_failed_keeps_working_and_another_is_asked_to_sign_in() {
    let (server, url, _arrivals) = Server::start();
    server.release();
    let store = store();
    let (a, _) = process(&store, &url, &url);
    store.full.store(true, Ordering::SeqCst);
    assert_eq!(get(&a).await, None);
    store.full.store(false, Ordering::SeqCst);

    let refused = get(&process(&store, &url, &url).0).await.expect("no token");

    assert!(refused.contains("sign in again"), "{refused}");
    assert_eq!(get(&a).await, None);
    assert!(!server.revoked.load(Ordering::SeqCst));
}

#[tokio::test]
async fn a_lock_lost_during_a_renewal_does_not_send_the_token_twice() {
    let (server, url, mut arrivals) = Server::start();
    let store = store();
    store.lost.store(true, Ordering::SeqCst);
    let (a, _) = process(&store, &url, &url);
    let first = spawn_get(&a);
    arrivals.recv().await.unwrap();

    let refused = get(&process(&store, &url, &url).0).await.expect("no token");

    assert!(refused.contains("sign in again"), "{refused}");
    server.release();
    assert_eq!(first.await.unwrap(), None);
    assert!(!server.revoked.load(Ordering::SeqCst));
}

#[tokio::test]
async fn offline_at_a_renewal_puts_the_token_back_for_another_process_and_not_for_this_one() {
    let (server, url, _arrivals) = Server::start();
    server.release();
    let store = store();
    // Nothing listens there: the renewal fails.
    let (a, renewals) = process(&store, &url, "http://127.0.0.1:1");

    assert!(get(&a).await.is_some());
    assert!(renewals.wait().await.is_err());
    assert_eq!(refresh_token(&store).as_deref(), Some("old-refresh"), "put back");
    let again = get(&a).await.expect("no token");
    assert!(again.contains("sign in again"), "{again}");
    assert_eq!(get(&process(&store, &url, &url).0).await, None);
    assert_eq!(server.refreshes.load(Ordering::SeqCst), 1);
}
