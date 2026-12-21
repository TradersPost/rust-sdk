use traderspost::streaming::{Endpoint, Event, Message, Subscription};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The token is read from TRADERSPOST_TOKEN and needs the stream:market scope.
    let client = Client::builder().build()?;

    let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250)).connect()?;

    while let Some(event) = quotes.next().await {
        match event {
            Ok(Event::Message(Message::Quote(quote))) => println!("{} {}", quote.data.symbol, quote.data.last.as_deref().unwrap_or("-")),
            Ok(Event::Reconnecting { reason, .. }) => eprintln!("reconnecting: {reason}"),
            Ok(_) => {}
            // The stream ends by itself only for an error that asking again cannot fix (a revoked token, a missing scope).
            Err(error) => {
                eprintln!("the stream ended: {error}");
                break;
            }
        }
    }

    quotes.close().await;

    Ok(())
}
