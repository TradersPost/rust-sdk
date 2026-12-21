use traderspost::models::{CreateOrderInput, OrderSide, OrderType};
use traderspost::Client;

#[tokio::main]
async fn main() -> Result<(), traderspost::Error> {
    // The token is read from TRADERSPOST_TOKEN.
    let client = Client::builder().build()?;

    // An order is placed on a connection account: take the first one of the token.
    let accounts = client.connection_accounts().list().send().await?;
    let Some(account) = accounts.data.first() else {
        println!("the token has no connection account");
        return Ok(());
    };

    let mut input = CreateOrderInput::new("AAPL".to_owned(), OrderSide::Buy, OrderType::Market);
    input.quantity = Some("1".to_owned());

    // A preview sends the request as a dry run: every check of the real order, nothing is sent to the broker, and it takes no
    // idempotency key (it changes nothing). Call `create` with the same input to place the order.
    match client.orders().preview_create(&account.id.to_string(), input).send().await {
        Ok(plan) => {
            println!("{} on a {} account", plan.order.as_ref().map_or("no order", |order| order.symbol.as_str()), plan.mode);
            if let Some(estimated) = &plan.estimated {
                println!("about {} at {}", estimated.quantity.as_deref().unwrap_or("-"), estimated.price.as_deref().unwrap_or("-"));
            }
            for warning in &plan.warnings {
                println!("warning: {warning}");
            }
            for reason in &plan.blocked_by {
                println!("blocked: {reason}");
            }
        }
        Err(error) if error.is_validation() => {
            for field in error.field_errors() {
                println!("{}: {}", field.field, field.message);
            }
        }
        Err(error) => return Err(error),
    }

    Ok(())
}
