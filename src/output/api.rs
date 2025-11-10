use crate::output::OutputDestination;
use async_trait::async_trait;
use reqwest;
use serde_json::Value;

pub struct ApiOutput {
    endpoint: String,
    headers: Vec<(String, String)>,
}

impl ApiOutput {
    pub fn new(endpoint: String, headers: Vec<(String, String)>) -> Self {
        Self { endpoint, headers }
    }
}

#[async_trait]
impl OutputDestination for ApiOutput {
    async fn send(&self, data: Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let client = reqwest::Client::new();
        let mut request_builder = client.post(&self.endpoint);
        
        for (key, value) in &self.headers {
            request_builder = request_builder.header(key, value);
        }
        
        let response = request_builder.json(&data).send().await?;
        
        if !response.status().is_success() {
            return Err(format!("API request failed with status: {}", response.status()).into());
        }
        
        println!("Successfully sent data to API: {:?}", data);
        Ok(())
    }
    
    fn name(&self) -> &str {
        "api"
    }
}
