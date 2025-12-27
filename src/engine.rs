#![allow(dead_code)]

use crate::redis_client::{RedisClient, RedisError};
use crate::config::Config;
use crate::output::OutputHandler;
use std::collections::HashMap;
use tokio::time::{sleep, Duration};

pub struct StreamSyncEngine {
    redis_client: RedisClient,
    config: Config,
    output_handlers: Vec<Box<dyn OutputHandler + Send + Sync>>,
}

impl StreamSyncEngine {
    pub fn new(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        let mut redis_client = RedisClient::new(&config.redis_url)?;
        
        Ok(StreamSyncEngine {
            redis_client,
            config,
            output_handlers: Vec::new(),
        })
    }

    pub async fn add_output_handler(&mut self, handler: Box<dyn OutputHandler + Send + Sync>) {
        self.output_handlers.push(handler);
    }

    pub async fn run(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Starting StreamSync Engine...");
        
        loop {
            match self.process_streams().await {
                Ok(_) => {},
                Err(e) => {
                    eprintln!("Error processing streams: {:?}", e);
                    // Sleep before continuing to prevent busy loops on errors
                    sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    async fn process_streams(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        for stream_config in &self.config.streams {
            let events = match self.redis_client.read_stream(
                &stream_config.name,
                &stream_config.group,
                "stream-sync-engine",
                stream_config.batch_size.unwrap_or(10),
                stream_config.block_timeout.unwrap_or(5000),
            ).await {
                Ok(events) => events,
                Err(RedisError::ConnectionFailed(_)) => {
                    // If connection fails, attempt to reconnect and continue
                    eprintln!("Attempting to reconnect to Redis...");
                    if let Err(e) = self.redis_client.connect().await {
                        eprintln!("Reconnection failed: {:?}", e);
                        return Err(Box::new(e));
                    }
                    continue;
                }
                Err(e) => {
                    eprintln!("Failed to read from stream '{}': {:?}", stream_config.name, e);
                    continue;
                }
            };

            for (id, fields) in events {
                let mut processed_event = HashMap::new();
                
                // Apply transformations if specified
                if let Some(transformations) = &stream_config.transformations {
                    for (original_key, new_key) in transformations {
                        if let Some(value) = fields.iter().find_map(|(k, v)| {
                            if k == original_key {
                                Some(v.clone())
                            } else {
                                None
                            }
                        }) {
                            processed_event.insert(new_key.clone(), value);
                        } else {
                            // If the original key doesn't exist, insert it as is
                            processed_event.insert(original_key.clone(), "<missing>".to_string());
                        }
                    }
                } else {
                    // No transformations, use original fields
                    for (key, value) in fields {
                        processed_event.insert(key, value);
                    }
                }

                // Send event to all output handlers
                for handler in &self.output_handlers {
                    if let Err(e) = handler.handle(processed_event.clone()).await {
                        eprintln!("Error sending event to output handler: {:?}", e);
                    }
                }

                // Acknowledge the message
                if let Err(e) = self.redis_client.xack(&stream_config.name, &stream_config.group, &id) {
                    eprintln!("Failed to acknowledge message {}: {:?}", id, e);
                }
            }
        }
        
        Ok(())
    }
}