// Real-time data synchronization engine
use crate::redis_client::RedisClient;
use crate::output::OutputDestination;
use crate::config::EngineConfig;
use std::collections::HashMap;
use log::{info, error, warn};

#[derive(Debug)]
pub enum EngineError {
    RedisError(String),
    OutputError(String),
    ProcessingError(String),
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::RedisError(msg) => write!(f, "Redis Error: {}", msg),
            EngineError::OutputError(msg) => write!(f, "Output Error: {}", msg),
            EngineError::ProcessingError(msg) => write!(f, "Processing Error: {}", msg),
        }
    }
}

impl std::error::Error for EngineError {}

pub struct StreamSyncEngine {
    redis_client: RedisClient,
    outputs: Vec<OutputDestination>,
    config: EngineConfig,
}

impl StreamSyncEngine {
    pub fn new(config: EngineConfig) -> Result<Self, EngineError> {
        let redis_client = RedisClient::new(&config.redis_url)
            .map_err(|e| EngineError::RedisError(e.to_string()))?;
        
        Ok(StreamSyncEngine {
            redis_client,
            outputs: vec![],
            config,
        })
    }

    pub fn add_output(&mut self, output: OutputDestination) {
        self.outputs.push(output);
    }

    pub async fn start_sync(&mut self) -> Result<(), EngineError> {
        info!("Starting stream sync engine");
        
        loop {
            match self.redis_client.read_stream(&self.config.stream_name, "$", 10).await {
                Ok(events) => {
                    if !events.is_empty() {
                        info!("Received {} events from Redis stream", events.len());
                        for event in events {
                            if let Err(e) = self.process_event(event).await {
                                error!("Failed to process event: {}", e);
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("Error reading from Redis stream: {}", e);
                    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn process_event(&self, event: HashMap<String, String>) -> Result<(), EngineError> {
        // Apply transformations
        let processed_event = self.transform_event(event)?;
        
        // Send to all outputs
        for output in &self.outputs {
            match output.send(processed_event.clone()).await {
                Ok(_) => {},
                Err(e) => {
                    warn!("Failed to send event to output: {}", e);
                    // Continue with other outputs
                }
            }
        }
        
        Ok(())
    }

    fn transform_event(&self, mut event: HashMap<String, String>) -> Result<HashMap<String, String>, EngineError> {
        // Apply filters and mappings from config
        for (key, value) in &self.config.transformations {
            event.insert(key.clone(), value.clone());
        }
        
        // Remove filtered keys
        for key in &self.config.filters {
            event.remove(key);
        }
        
        Ok(event)
    }
}