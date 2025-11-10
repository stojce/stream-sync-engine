use crate::output::OutputDestination;
use async_trait::async_trait;
use serde_json::Value;

pub struct DatabaseOutput {
    connection_string: String,
    table_name: String,
}

impl DatabaseOutput {
    pub fn new(connection_string: String, table_name: String) -> Self {
        Self {
            connection_string,
            table_name,
        }
    }
}

#[async_trait]
impl OutputDestination for DatabaseOutput {
    async fn send(&self, data: Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Placeholder implementation - would connect to actual DB in real implementation
        println!("Sending data to database table '{}': {:?}", self.table_name, data);
        Ok(())
    }
    
    fn name(&self) -> &str {
        "database"
    }
}
