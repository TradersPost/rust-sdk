use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // A development stack: its own API, its own stream gateway and a certificate authority of its own, which the client trusts for
    // the REST calls and for the streams. Nothing is read from the environment but the token (TRADERSPOST_TOKEN): to read the two
    // addresses from TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, start from `ClientBuilder::from_env()` instead.
    let client = Client::builder()
        .base_url("https://localhost:8443")
        .gateway_url("wss://localhost:8443")
        .ca_certificate_file("dev-ca.pem")
        .build()?;

    let account = client.account().get().await?;
    println!("{}", account.name);

    Ok(())
}
