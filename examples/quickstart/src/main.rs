use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // The token is read from TRADERSPOST_TOKEN, and the server from TRADERSPOST_BASE_URL (https://api.traderspost.io when it is not set).
    let client = Client::builder().build()?;

    let page = client.strategies().list().owned(true).send().await?;
    for strategy in page.data {
        println!("{}", strategy.name);
    }

    Ok(())
}
