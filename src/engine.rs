use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use crate::redis_client::RedisClient;
use crate::config::StreamConfig;
use crate::output::{OutputHandler, OutputError};

pub struct StreamEngine {
    redis_client: RedisClient,
    output_handlers: HashMap<String, Box<dyn OutputHandler>>,
}

impl StreamEngine {
    pub fn new(redis_client: RedisClient) -> Self {
        Self {
            redis_client,
            output_handlers: HashMap::new(),
        }
    }

    pub async fn add_output_handler(&mut self, name: String, handler: Box<dyn OutputHandler>) {
        self.output_handlers.insert(name, handler);
    }

    pub async fn start_processing(&mut self, stream_configs: Vec<StreamConfig>) -> Result<(), EngineError> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        
        for config in stream_configs {
            let client = self.redis_client.clone();
            let output_tx = tx.clone();
            let stream_name = config.name.clone();
            
            tokio::spawn(async move {
                if let Err(e) = client.consume_stream(&stream_name, output_tx).await {
                    error!("Failed to consume stream {}: {}", stream_name, e);
                }
            });
        }
        
        drop(tx); // Close the sender so receiver knows when all streams are done
        
        while let Some(event) = rx.recv().await {
            if let Err(e) = self.process_event(event).await {
                match e {
                    EngineError::OutputError(output_err) => {
                        error!("Output handler error: {}", output_err);
                    }
                    EngineError::ProcessingError(msg) => {
                        warn!("Event processing error: {}", msg);
                    }
                }
            }
        }
        
        Ok(())
    }

    async fn process_event(&self, event: crate::redis_client::StreamEvent) -> Result<(), EngineError> {
        for (name, handler) in &self.output_handlers {
            if let Err(e) = handler.handle_event(&event).await {
                return Err(EngineError::OutputError(OutputError::new(format!("Handler '{}': {}", name, e))));
            }
        }
        info!("Processed event from stream '{}' with ID {}", event.stream, event.id);
        Ok(())
    }
}

#[derive(Debug)]
pub enum EngineError {
    OutputError(OutputError),
    ProcessingError(String),
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::OutputError(e) => write!(f, "Output error: {}", e),
            EngineError::ProcessingError(msg) => write!(f, "Processing error: {}", msg),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<crate::redis_client::RedisClientError> for EngineError {
    fn from(error: crate::redis_client::RedisClientError) -> Self {
        EngineError::ProcessingError(error.to_string())
    }
}