use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // The token is read from TRADERSPOST_TOKEN; the server is https://api.traderspost.io unless you call base_url(..).
    let client = Client::builder().build()?;

    let page = client.strategies().list().owned(true).send().await?;
    for strategy in page.data {
        println!("{}", strategy.name);
    }

    Ok(())
}
