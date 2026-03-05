use redis::{AsyncCommands, Client, RedisResult};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, error};
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct StreamEvent {
    pub stream: String,
    pub id: String,
    pub fields: std::collections::HashMap<String, String>,
}

#[derive(Debug)]
pub struct RedisClientError {
    details: String,
}

impl RedisClientError {
    pub fn new(msg: &str) -> RedisClientError {
        RedisClientError{details: msg.to_string()}
    }
}

impl std::fmt::Display for RedisClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.details)
    }
}

impl std::error::Error for RedisClientError {}

#[derive(Clone)]
pub struct RedisClient {
    client: Client,
}

impl RedisClient {
    pub fn new(url: &str) -> Result<Self, RedisClientError> {
        let client = Client::open(url).map_err(|e| RedisClientError::new(&format!("Failed to connect to Redis: {}", e)))?;
        Ok(RedisClient { client })
    }

    pub async fn consume_stream(
        &self,
        stream_name: &str,
        sender: UnboundedSender<StreamEvent>,
    ) -> Result<(), RedisClientError> {
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| RedisClientError::new(&format!("Connection failed: {}", e)))?;
        
        loop {
            let result: RedisResult<Vec<(String, Vec<(String, Vec<(String, String)>)>)>> = 
                conn.xread_options(&[stream_name], &["0-0"], &redis::streams::StreamReadOptions::default().block(5000)).await;
            
            match result {
                Ok(streams) => {
                    for (stream, entries) in streams {
                        for (id, fields) in entries {
                            let event = StreamEvent {
                                stream: stream.clone(),
                                id,
                                fields: fields.into_iter().collect(),
                            };
                            
                            if let Err(e) = sender.send(event.clone()) {
                                error!("Failed to send event to processor: {}", e);
                                break;
                            }
                            debug!("Consumed event from stream {} with ID {}", stream, event.id);
                        }
                    }
                }
                Err(e) => {
                    error!("Error reading from Redis stream {}: {}", stream_name, e);
                    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                }
            }
        }
    }
}