use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use traderspost::oauth::{parse_callback, OAuth, OAuthConfig, Scope, DEFAULT_AUTHORIZATION_URL};
use traderspost::Client;

const REDIRECT_URI: &str = "https://app.example/callback";

// The sign-in of an app, step by step, against a stand-in server on this machine: the credentials are made up and nothing leaves this
// program. In your app, leave out `base_url` and `authorization_endpoint`, keep the state and the code verifier in the person's session
// between steps 2 and 4, and send the person to `request.url`.
// Run: cargo run --bin oauth
#[tokio::main]
async fn main() -> Result<(), traderspost::oauth::Error> {
    let server = fake_server().await;

    if let Err(error) = sign_in(&server).await {
        match error.oauth_error() {
            // The person said no (access_denied), a wrong state, a refused code.
            Some(refusal) => println!("{}: {}", refusal.code, refusal.description),
            // No answer, a timeout.
            None => println!("{error}"),
        }

        return Err(error);
    }

    Ok(())
}

async fn sign_in(server: &str) -> Result<(), traderspost::oauth::Error> {
    // 1. Make the helpers with your app. They need no token and no client.
    let oauth = OAuth::new(OAuthConfig::new("my-app").client_secret("fake-client-secret").base_url(server).authorization_endpoint(DEFAULT_AUTHORIZATION_URL))?;

    // 2. Build the authorization request: keep state and code_verifier on your server, send the person to url.
    let request = oauth.new_authorization_request(REDIRECT_URI, &Scope::defaults(), None, None)?;
    println!("send the person to {}", request.url);

    // 3. The person approves, and the server sends them back to REDIRECT_URI. Here is that address, made up.
    let callback_url = format!("{REDIRECT_URI}?code=fake-code&state={}&iss={}", encode(&request.state), encode(server));

    // 4. Read the redirect: the code comes only when the state is yours and the answer is from the server you asked.
    let code = parse_callback(&callback_url, &request.state, server)?;

    // 5. Trade the code for tokens. A code works once.
    let mut tokens = oauth.exchange(&code, REDIRECT_URI, &request.code_verifier, None).await?;

    // 6. Use the access token: it is the token of a client, for the account of the person who approved.
    let _client = Client::new(tokens.access_token.clone())?;
    println!("signed in with the scopes {}", tokens.scopes.iter().map(Scope::as_str).collect::<Vec<_>>().join(" "));

    // 7. Renew before the access token ends, and store the new refresh token: it changes at each renewal. The margin of two hours is
    // longer than the hour this made-up token lives, so that this example takes the renewal path.
    if tokens.expired(Duration::from_secs(7200)) {
        if let Some(refresh_token) = tokens.refresh_token.clone() {
            tokens = oauth.refresh(&refresh_token, &[], None).await?;
            println!("renewed, with the scopes {}", tokens.scopes.iter().map(Scope::as_str).collect::<Vec<_>>().join(" "));
        }
    }

    Ok(())
}

fn encode(value: &str) -> String {
    value.bytes().map(|byte| if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) { char::from(byte).to_string() } else { format!("%{byte:02X}") }).collect()
}

// A stand-in for the token endpoint: it answers every request with a token that lives an hour and returns its address.
async fn fake_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a local port");
    let address = format!("http://{}", listener.local_addr().expect("its address"));

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];

                // Read the headers, then the body they announce.
                loop {
                    let read = socket.read(&mut chunk).await.unwrap_or(0);

                    if read == 0 {
                        return;
                    }

                    request.extend_from_slice(&chunk[..read]);

                    if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
                        let length = head.lines().find_map(|line| line.strip_prefix("content-length:")).and_then(|value| value.trim().parse::<usize>().ok()).unwrap_or(0);

                        if request.len() >= end + 4 + length {
                            break;
                        }
                    }
                }

                let body = r#"{"access_token":"fake-access-token","token_type":"Bearer","expires_in":3600,"refresh_token":"fake-refresh-token","scope":"read:account read:trading"}"#;
                let answer = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());

                let _ = socket.write_all(answer.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    address
}
