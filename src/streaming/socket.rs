//! The socket the stream runs on, behind two traits so a test needs no network: a [`Connector`] opens a [`Socket`]. The default
//! connector is [`WebSocketConnector`] (tokio-tungstenite).

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::{self, client::ClientRequestBuilder, protocol::WebSocketConfig, protocol::frame::coding::CloseCode, Message};

/// What a connector needs to open a socket.
#[derive(Clone)]
pub struct ConnectRequest {
    /// The address of the endpoint, as the session gave it.
    pub url: String,
    /// The WebSocket subprotocol to offer (`traderspost.v1`).
    pub subprotocol: String,
    /// The single-use ticket: send it as `Authorization: Bearer <ticket>`. It is never in a log line or an error message.
    pub ticket: String,
}

impl fmt::Debug for ConnectRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectRequest").field("url", &self.url).field("subprotocol", &self.subprotocol).field("ticket", &"[redacted]").finish()
    }
}

/// Why a socket could not be opened.
#[derive(Clone, Debug)]
pub struct ConnectError {
    /// What failed, with no credential in it.
    pub message: String,
    /// The HTTP status the server answered the upgrade with, when it did.
    pub status: Option<u16>,
    /// How long the server asked to wait (`Retry-After`), when it did.
    pub retry_after: Option<Duration>,
}

impl ConnectError {
    /// A failure with no answer from the server.
    pub fn new(message: impl Into<String>) -> Self {
        ConnectError { message: message.into(), status: None, retry_after: None }
    }
}

/// What a socket failed with, with no credential in it.
#[derive(Clone, Debug)]
pub struct SocketError(pub String);

impl fmt::Display for SocketError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SocketError {}

/// What a socket received.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Frame {
    /// A text frame: one JSON message.
    Text(String),
    /// A ping, a pong or a binary frame: the connection is alive, and the library has answered a ping by itself.
    Activity,
    /// The server closed the socket, or it ended (`None`).
    Close(Option<u16>),
}

/// Opens sockets. Implement it to run the stream over something else than a WebSocket, in a test for instance.
#[async_trait]
pub trait Connector: Send + Sync + 'static {
    /// Opens a socket to `request.url` with the subprotocol and the ticket.
    async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError>;
}

/// One open socket.
#[async_trait]
pub trait Socket: Send {
    /// Sends one text frame.
    async fn send(&mut self, text: String) -> Result<(), SocketError>;

    /// Waits for the next frame. It must be cancel safe: the stream drops it to answer a command or a timer.
    async fn recv(&mut self) -> Result<Frame, SocketError>;

    /// Closes the socket with a normal close (1000) and does not wait for the other side for more than a moment. It is called once.
    async fn close(&mut self);
}

/// The default [`Connector`]: a WebSocket by tokio-tungstenite, with the TLS the crate's features select.
#[derive(Clone, Debug, Default)]
pub struct WebSocketConnector;

#[async_trait]
impl Connector for WebSocketConnector {
    async fn connect(&self, request: &ConnectRequest) -> Result<Box<dyn Socket>, ConnectError> {
        let uri: tungstenite::http::Uri = request.url.parse().map_err(|_| ConnectError::new("the streaming url is not a valid address"))?;
        let builder = ClientRequestBuilder::new(uri).with_header("Authorization", format!("Bearer {}", request.ticket)).with_sub_protocol(request.subprotocol.clone());
        let config = WebSocketConfig::default().max_message_size(Some(1 << 20)).max_frame_size(Some(1 << 20));

        let (socket, response) = match tokio_tungstenite::connect_async_with_config(builder, Some(config), false).await {
            Ok(connected) => connected,
            Err(tungstenite::Error::Http(response)) => {
                let retry_after = response.headers().get("retry-after").and_then(|value| value.to_str().ok()).and_then(|value| value.trim().parse::<u64>().ok()).map(Duration::from_secs);
                let status = response.status().as_u16();

                return Err(ConnectError { message: format!("the server refused the connection with HTTP {status}"), status: Some(status), retry_after });
            }
            Err(error) => return Err(ConnectError::new(describe(&error))),
        };

        let echoed = response.headers().get("sec-websocket-protocol").and_then(|value| value.to_str().ok());

        if echoed != Some(request.subprotocol.as_str()) {
            return Err(ConnectError::new(format!("the server did not accept the subprotocol {}", request.subprotocol)));
        }

        Ok(Box::new(TungsteniteSocket { socket }))
    }
}

/// An error of the library without the request in it (the headers carry the ticket).
fn describe(error: &tungstenite::Error) -> String {
    match error {
        tungstenite::Error::Io(error) => format!("connection failed: {error}"),
        tungstenite::Error::Tls(_) => "the TLS handshake failed".to_owned(),
        tungstenite::Error::Url(_) => "the streaming url is not valid".to_owned(),
        other => format!("{other}"),
    }
}

struct TungsteniteSocket {
    socket: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
}

#[async_trait]
impl Socket for TungsteniteSocket {
    async fn send(&mut self, text: String) -> Result<(), SocketError> {
        self.socket.send(Message::text(text)).await.map_err(|error| SocketError(describe(&error)))
    }

    async fn recv(&mut self) -> Result<Frame, SocketError> {
        match self.socket.next().await {
            None => Ok(Frame::Close(None)),
            Some(Err(tungstenite::Error::ConnectionClosed | tungstenite::Error::AlreadyClosed)) => Ok(Frame::Close(None)),
            Some(Err(error)) => Err(SocketError(describe(&error))),
            Some(Ok(Message::Text(text))) => Ok(Frame::Text(text.as_str().to_owned())),
            Some(Ok(Message::Close(frame))) => Ok(Frame::Close(frame.map(|frame| u16::from(frame.code)))),
            Some(Ok(_)) => Ok(Frame::Activity),
        }
    }

    async fn close(&mut self) {
        let frame = tungstenite::protocol::CloseFrame { code: CloseCode::Normal, reason: "".into() };
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            let _ = self.socket.close(Some(frame)).await;
            while let Some(Ok(_)) = self.socket.next().await {}
        })
        .await;
    }
}
