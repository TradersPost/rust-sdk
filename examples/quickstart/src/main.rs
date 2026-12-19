use traderspost_generated::apis::{configuration::Configuration, strategies_api};

#[tokio::main]
async fn main() {
    let mut configuration = Configuration::new();
    configuration.bearer_access_token = std::env::var("TRADERSPOST_TOKEN").ok();

    let strategies = strategies_api::strategies_list(&configuration, Some(true), None, None, None, None, None, None, None, None, None, None, None).await;
    println!("{strategies:?}");
}
