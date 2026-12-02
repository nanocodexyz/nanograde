use std::sync::Arc;
use std::time::Duration;

use nanocode_backend_claude_client::{ClaudeClient, MessagesRequest};
use nanocode_turnlog::EffectClass;

use crate::act::Acts;
use crate::agent::MODEL_ACT;

pub fn claude(base_url: &str, api_key: &str) -> Result<Acts, String> {
    let client = Arc::new(
        ClaudeClient::messages_api(
            base_url,
            api_key,
            Duration::from_secs(30),
            Duration::from_secs(300),
        )
        .map_err(|error| error.to_string())?,
    );
    Ok(Acts::new().with(
        MODEL_ACT,
        EffectClass::Idempotent,
        move |input: MessagesRequest| {
            let client = Arc::clone(&client);
            async move {
                let reply = client
                    .create(&input)
                    .await
                    .map_err(|error| error.to_string())?;
                serde_json::to_value(reply).map_err(|error| error.to_string())
            }
        },
    ))
}
