// Output destination modules
pub mod database;
pub mod api;
pub mod message_queue;

pub use database::DatabaseOutput;
pub use api::ApiOutput;
pub use message_queue::MessageQueueOutput;

use async_trait::async_trait;
use serde_json::Value;

#[async_trait]
pub trait OutputDestination {
    async fn send(&self, data: Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    fn name(&self) -> &str;
}
