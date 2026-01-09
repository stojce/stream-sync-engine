// Redis client module for connecting to Redis streams
use redis::{Client, Commands, Connection, RedisResult};
use std::time::Duration;

#[derive(Debug)]
pub enum RedisError {
    ConnectionFailed(String),
    StreamReadFailed(String),
    ParseError(String),
}

impl std::fmt::Display for RedisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RedisError::ConnectionFailed(msg) => write!(f, "Redis connection failed: {}", msg),
            RedisError::StreamReadFailed(msg) => write!(f, "Redis stream read failed: {}", msg),
            RedisError::ParseError(msg) => write!(f, "Redis data parse error: {}", msg),
        }
    }
}

impl std::error::Error for RedisError {}

pub struct RedisClient {
    connection: Connection,
}

impl RedisClient {
    pub fn new(redis_url: &str) -> Result<Self, RedisError> {
        let client = Client::open(redis_url)
            .map_err(|e| RedisError::ConnectionFailed(e.to_string()))?;
        
        let connection = client.get_connection()
            .map_err(|e| RedisError::ConnectionFailed(e.to_string()))?;
        
        Ok(RedisClient { connection })
    }
    
    pub fn read_stream(&mut self, stream_name: &str, block_ms: u64) -> Result<Vec<StreamEntry>, RedisError> {
        let result: RedisResult<Vec<(String, Vec<[String; 2]>)>> = self.connection.xread_options(
            &[stream_name],
            &["$"],
            &redis::XReadOption::default().block(block_ms).count(10),
        );
        
        match result {
            Ok(data) => {
                let mut entries = Vec::new();
                for (id, fields) in data.iter().flat_map(|(_, entries)| entries) {
                    let mut entry_fields = std::collections::HashMap::new();
                    for [key, value] in fields {
                        entry_fields.insert(key.clone(), value.clone());
                    }
                    entries.push(StreamEntry {
                        id: id.clone(),
                        fields: entry_fields,
                    });
                }
                Ok(entries)
            },
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }
    
    pub fn read_stream_with_id(&mut self, stream_name: &str, last_id: &str, count: usize) -> Result<Vec<StreamEntry>, RedisError> {
        let result: RedisResult<Vec<(String, Vec<[String; 2]>)>> = self.connection.xread_options(
            &[stream_name],
            &[last_id],
            &redis::XReadOption::default().count(count),
        );
        
        match result {
            Ok(data) => {
                let mut entries = Vec::new();
                for (id, fields) in data.iter().flat_map(|(_, entries)| entries) {
                    let mut entry_fields = std::collections::HashMap::new();
                    for [key, value] in fields {
                        entry_fields.insert(key.clone(), value.clone());
                    }
                    entries.push(StreamEntry {
                        id: id.clone(),
                        fields: entry_fields,
                    });
                }
                Ok(entries)
            },
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub id: String,
    pub fields: std::collections::HashMap<String, String>,
}