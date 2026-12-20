//! Frames recorded from the real gateway (ids replaced), through the typed reader and through a stream: none may fall back to
//! `Message::Unrecognized`, and each has the fields the protocol gives it. A frame that is not read as its type is a fixture or a
//! reader that is wrong, so the typed fields are asserted, not only the variant.

use serde_json::Value;
use traderspost::streaming::testing::FakeGateway;
use traderspost::streaming::{Endpoint, Event, Message, SnapshotData, Subscription};
use traderspost::Client;

fn frames() -> Vec<Value> {
    serde_json::from_str(include_str!("fixtures/real_frames.json")).unwrap()
}

#[tokio::test(start_paused = true)]
async fn every_real_frame_is_read_as_its_type_through_a_stream() {
    let gateway = FakeGateway::new();
    let client = Client::builder().token("test-token").base_url("http://127.0.0.1:9").build().unwrap();
    let mut stream = gateway.apply(client.stream(Endpoint::Trading)).subscribe(Subscription::orders_and_positions()).connect().unwrap();
    let mut peer = gateway.peer().await;

    let frames = frames();
    for frame in &frames {
        peer.send(frame);
    }

    let mut read = Vec::new();
    while read.len() < frames.len() {
        if let Event::Message(message) = stream.next().await.unwrap().unwrap() {
            read.push(message);
        }
    }
    let _ = &mut peer;

    let mut seen = std::collections::BTreeSet::new();
    for (frame, message) in frames.iter().zip(&read) {
        let kind = frame["type"].as_str().unwrap();
        assert!(!matches!(message, Message::Unrecognized(_)), "a real {kind} frame was not read: {frame}");
        assert_eq!(message.kind(), kind);

        match message {
            Message::Order(order) => {
                assert_eq!(frame["event"].as_str().unwrap(), serde_json::to_value(&order.event).unwrap().as_str().unwrap());
                assert_eq!(order.data.id.as_deref(), frame["data"]["id"].as_str());
                assert_eq!(order.data.symbol, "BTC-USD");
                assert_eq!(order.data.status.to_string(), frame["data"]["status"].as_str().unwrap());
                assert_eq!(order.seq, frame["seq"].as_u64().unwrap());
                assert_eq!(order.fill.is_some(), frame.get("fill").is_some());
                if let Some(fill) = &order.fill {
                    assert_eq!(fill.price, frame["fill"]["price"].as_str().unwrap());
                }
                seen.insert(format!("order.{}", frame["event"].as_str().unwrap()));
            }
            Message::Position(position) => {
                assert_eq!(position.data.symbol, "BTC-USD");
                assert_eq!(position.data.closed, frame["data"]["closed"].as_bool().unwrap());
                assert_eq!(position.data.quantity, frame["data"]["quantity"].as_str().unwrap());
                assert_eq!(position.data.average_entry_price, None, "the recorded changes have a null average entry price");
                seen.insert(format!("position.closed={}", position.data.closed));
            }
            Message::Snapshot(snapshot) => {
                let items = frame["data"].as_array().unwrap().len();
                match (&snapshot.data, frame["stream"].as_str().unwrap()) {
                    (SnapshotData::Orders(orders), "orders") => assert_eq!(orders.len(), items),
                    (SnapshotData::Positions(positions), "positions") => {
                        assert_eq!(positions.len(), items);
                        assert_eq!(positions[0].symbol, "BTC-USD");
                    }
                    (other, stream) => panic!("a {stream} snapshot was read as {other:?}"),
                }
                seen.insert(format!("snapshot.{}", snapshot.stream()));
            }
            Message::Quote(quote) => {
                assert_eq!(quote.data.symbol, "BTC-USD");
                assert_eq!(quote.source.broker_slug.as_deref(), Some("crypto-com"));
                seen.insert("quote".to_owned());
            }
            Message::Hello(hello) => {
                assert_eq!(hello.limits.max_subscriptions, 25);
                assert!(!hello.accounts.is_empty());
                seen.insert("hello".to_owned());
            }
            Message::Subscribed(subscribed) => {
                assert_eq!(subscribed.subscription_id, "sub_1");
                seen.insert("subscribed".to_owned());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    for needed in [
        "hello", "subscribed", "quote", "snapshot.orders", "snapshot.positions", "order.created", "order.updated", "order.replaced", "order.canceled",
        "order.filled", "position.closed=false", "position.closed=true",
    ] {
        assert!(seen.contains(needed), "the recording has no {needed}");
    }

    stream.close().await;
}
