//! One call is one request, and a fixed token is sent without the line break around it. No mock is needed: each test has its own server.

use std::sync::{Arc, Mutex};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use traderspost::models::{CreateOrderInput, OrderSide, OrderType};
use traderspost::oauth::ClientMetadataDocument;
use traderspost::Client;

/// Answers the first request of a connection, then reads the next one and closes without a word; keeps the head of every request.
async fn drops_the_second_request() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = seen.clone();

    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else { return };
            let kept = kept.clone();
            tokio::spawn(async move {
                let mut socket = BufReader::new(socket);

                loop {
                    let mut head = String::new();
                    while !head.ends_with("\r\n\r\n") {
                        if socket.read_line(&mut head).await.unwrap_or(0) == 0 {
                            return;
                        }
                    }
                    let head = head.to_lowercase();
                    let length = head.lines().find_map(|line| line.strip_prefix("content-length:")).map_or(0, |value| value.trim().parse().unwrap());
                    socket.read_exact(&mut vec![0; length]).await.unwrap();
                    let count = {
                        let mut kept = kept.lock().unwrap();
                        kept.push(head);
                        kept.len()
                    };

                    if count == 2 {
                        return;
                    }

                    socket.write_all(b"HTTP/1.1 500 Internal Server Error\r\ncontent-type: application/problem+json\r\ncontent-length: 2\r\n\r\n{}").await.unwrap();
                }
            });
        }
    });

    (url, seen)
}

fn order() -> CreateOrderInput {
    CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market)
}

#[tokio::test]
async fn a_write_on_a_reused_connection_that_dies_is_not_sent_again() {
    for write in ["create", "cancel"] {
        let (url, seen) = drops_the_second_request().await;
        let client = Client::builder().token("t").base_url(url).build().unwrap();
        let call = || async {
            if write == "create" {
                client.orders().create("acc-1", order()).send().await.map(drop)
            } else {
                client.orders().cancel("acc-1", "order-1").send().await.map(drop)
            }
        };

        call().await.unwrap_err();
        let dropped = call().await.unwrap_err();

        assert_eq!(seen.lock().unwrap().len(), 2, "{write}");
        assert!(dropped.outcome_unknown() && !dropped.retryable(), "{write}: {dropped:?}");
    }
}

#[tokio::test]
async fn a_fixed_token_is_sent_without_the_line_break_around_it() {
    let (url, seen) = drops_the_second_request().await;
    let client = Client::builder().token("secret-token\n").base_url(url).build().unwrap();

    client.account().get().await.unwrap_err();

    assert!(seen.lock().unwrap()[0].contains("authorization: bearer secret-token\r\n"));
}

#[test]
fn a_redirect_uri_with_a_backslash_is_refused() {
    let document = ClientMetadataDocument {
        client_id: "https://app.example/client.json".to_owned(),
        client_name: "App".to_owned(),
        redirect_uris: vec!["https://app.example\\@other.example/cb".to_owned()],
        ..ClientMetadataDocument::default()
    };

    assert!(document.to_json().is_err());
}
