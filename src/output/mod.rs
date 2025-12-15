mod database;
mod api;
mod message_queue;

use async_trait::async_trait;
use serde_json::Value;

pub use database::DatabaseOutput;
pub use api::ApiOutput;
pub use message_queue::{MessageQueueOutput, MessageQueueConfig};

#[async_trait]
pub trait OutputDestination {
    async fn send(&self, data: Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}