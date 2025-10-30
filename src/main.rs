use std::collections::HashMap;
use tokio::time::{sleep, Duration};

mod engine;
mod redis_client;
mod transformers;
mod destinations;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    
    println!("Starting Stream Sync Engine...");
    
    // Initialize Redis client
    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());
    let client = redis_client::RedisClient::new(&redis_url).await?;
    
    // Start consuming Redis streams
    let mut engine = engine::SyncEngine::new(client);
    engine.run().await?;
    
    Ok(())
}