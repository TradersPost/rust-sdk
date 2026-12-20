use traderspost::streaming::{Endpoint, Event, Message, Subscription};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder().build()?;

    // One stream for each endpoint: quotes on the market endpoint, orders and positions on the trading endpoint.
    let mut quotes = client.stream(Endpoint::Market).subscribe(Subscription::quotes(["AAPL", "MSFT"]).min_interval_ms(250)).connect()?;
    let mut trading = client.stream(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect()?;

    loop {
        tokio::select! {
            Some(event) = quotes.next() => match event? {
                Event::Message(Message::Quote(quote)) => println!("{} {}", quote.data.symbol, quote.data.last.as_deref().unwrap_or("-")),
                Event::Reconnecting { reason, .. } => eprintln!("quotes: reconnecting: {reason}"),
                _ => {}
            },
            Some(event) = trading.next() => match event? {
                Event::Message(Message::Order(order)) => println!("order {} {}", order.data.symbol, order.data.status),
                Event::Message(Message::Position(position)) => println!("position {} {}", position.data.symbol, position.data.quantity),
                Event::Reconnecting { reason, .. } => eprintln!("trading: reconnecting: {reason}"),
                _ => {}
            },
            else => break,
        }
    }

    quotes.close().await;
    trading.close().await;

    Ok(())
}
