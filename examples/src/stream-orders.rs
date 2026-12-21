use traderspost::streaming::{Endpoint, Event, Message, SnapshotData, Subscription};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The token is read from TRADERSPOST_TOKEN and needs the stream:trading scope.
    let client = Client::builder().build()?;

    let mut trading = client.stream(Endpoint::Trading).subscribe(Subscription::orders_and_positions()).connect()?;

    while let Some(event) = trading.next().await {
        match event {
            // After every (re)connect the state arrives as a snapshot: replace what you hold with it, do not merge it.
            Ok(Event::Message(Message::Snapshot(snapshot))) => match &snapshot.data {
                SnapshotData::Orders(orders) => println!("{} orders, part {} of {}", orders.len(), snapshot.part, snapshot.parts),
                SnapshotData::Positions(positions) => println!("{} positions, part {} of {}", positions.len(), snapshot.part, snapshot.parts),
                _ => {}
            },
            Ok(Event::Message(Message::Order(order))) => println!("order {} {}", order.data.symbol, order.data.status),
            Ok(Event::Message(Message::Position(position))) => println!("position {} {}", position.data.symbol, position.data.quantity),
            Ok(Event::Reconnecting { reason, .. }) => eprintln!("reconnecting: {reason}"),
            Ok(_) => {}
            // The stream ends by itself only for an error that asking again cannot fix (a revoked token, a missing scope).
            Err(error) => {
                eprintln!("the stream ended: {error}");
                break;
            }
        }
    }

    trading.close().await;

    Ok(())
}
