// Redis client implementation for stream operations
use redis::{AsyncCommands, Client, ConnectionLike};
use std::collections::HashMap;
use log::error;

#[derive(Debug)]
pub enum RedisClientError {
    ConnectionError(String),
    CommandError(String),
    ParseError(String),
}

impl std::fmt::Display for RedisClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RedisClientError::ConnectionError(msg) => write!(f, "Connection Error: {}", msg),
            RedisClientError::CommandError(msg) => write!(f, "Command Error: {}", msg),
            RedisClientError::ParseError(msg) => write!(f, "Parse Error: {}", msg),
        }
    }
}

impl std::error::Error for RedisClientError {}

pub struct RedisClient {
    client: Client,
}

impl RedisClient {
    pub fn new(url: &str) -> Result<Self, RedisClientError> {
        let client = Client::open(url)
            .map_err(|e| RedisClientError::ConnectionError(e.to_string()))?;
        
        Ok(RedisClient { client })
    }

    pub async fn read_stream(
        &mut self,
        stream: &str,
        id: &str,
        count: usize,
    ) -> Result<Vec<HashMap<String, String>>, RedisClientError> {
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| RedisClientError::ConnectionError(e.to_string()))?;
        
        let result: Vec<(String, Vec<(String, String)>)> = conn
            .xread_options(
                &[stream],
                &[id],
                &redis::streams::StreamReadOptions::default().count(count),
            )
            .await
            .map_err(|e| RedisClientError::CommandError(e.to_string()))?;

        let mut events = Vec::new();
        for (_, entries) in result {
            for entry in entries {
                let mut event_map = HashMap::new();
                for (field, value) in entry.1 {
                    event_map.insert(field, value);
                }
                events.push(event_map);
            }
        }

        Ok(events)
    }

    pub async fn add_to_stream(
        &mut self,
        stream: &str,
        fields: &[(&str, &str)],
    ) -> Result<String, RedisClientError> {
        let mut conn = self.client.get_async_connection().await
            .map_err(|e| RedisClientError::ConnectionError(e.to_string()))?;
        
        let id: String = conn
            .xadd(stream, "*", fields)
            .await
            .map_err(|e| RedisClientError::CommandError(e.to_string()))?;
        
        Ok(id)
    }
}