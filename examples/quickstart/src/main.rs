use traderspost::Client;

#[tokio::main]
async fn main() {
    let client = Client::new(std::env::var("TRADERSPOST_TOKEN").unwrap_or_default());

    let strategies = client.strategies().list(Some(true), None, None, None, None, None, None, None, None, None, None, None).await;
    println!("{strategies:?}");
}
