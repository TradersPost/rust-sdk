//! A webhook's address and a streaming ticket are secrets: whoever holds one can use it. `Debug` masks them; the fields and the JSON of
//! the model keep them. The generation takes `Debug` off the derive of these two models (`x-secret-model`, see `NullClearableSpec`).

use std::fmt;

use crate::models::{StreamingEndpoint, WebhookUrl};

const MASKED: &str = "**********";

impl fmt::Debug for WebhookUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookUrl").field("webhook_id", &self.webhook_id).field("url", &MASKED).finish()
    }
}

impl fmt::Debug for StreamingEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamingEndpoint").field("url", &self.url).field("ticket", &MASKED).field("expires_at", &self.expires_at).finish()
    }
}

#[cfg(test)]
mod tests {
    use crate::models::{StreamingEndpoint, WebhookUrl};

    #[test]
    fn the_secrets_of_a_model_are_masked_where_it_is_printed() {
        let webhook = WebhookUrl::new("w-1".to_owned(), "https://webhooks.test/s3cret".to_owned());
        let endpoint: StreamingEndpoint =
            serde_json::from_value(serde_json::json!({ "url": "wss://gateway.test/stream/market", "ticket": "s3cret", "expires_at": "2026-01-02T15:04:06Z" })).unwrap();

        for printed in [format!("{webhook:?}"), format!("{webhook:#?}"), format!("{endpoint:?}"), format!("{:?}", Some(Box::new(endpoint.clone())))] {
            assert!(!printed.contains("s3cret") && printed.contains("**********"), "{printed}");
        }
        assert!(serde_json::to_string(&webhook).unwrap().contains("s3cret"));
    }
}
