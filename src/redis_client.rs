// Redis client module for connecting to Redis streams
use redis::{Client, Commands, Connection, RedisResult};
use std::time::Duration;

#[derive(Debug)]
pub enum RedisError {
    ConnectionFailed(String),
    StreamReadFailed(String),
    ParseError(String),
}

impl From<redis::RedisError> for RedisError {
    fn from(err: redis::RedisError) -> Self {
        RedisError::ConnectionFailed(err.to_string())
    }
}

pub struct RedisClient {
    connection: Connection,
}

impl RedisClient {
    pub fn new(redis_url: &str) -> Result<Self, RedisError> {
        let client = Client::open(redis_url)?;
        let connection = client.get_connection().map_err(|e| RedisError::ConnectionFailed(e.to_string()))?;
        Ok(RedisClient { connection })
    }

    pub fn read_stream(&mut self, stream_key: &str, block_ms: usize) -> Result<Vec<(String, Vec<(String, String)>)>, RedisError> {
        let result: RedisResult<Vec<(String, Vec<(String, String)>)>> = self.connection.xread(
            &[stream_key], 
            &["$"], 
            block_ms
        );
        
        match result {
            Ok(stream_data) => Ok(stream_data),
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }

    pub fn read_stream_with_id(&mut self, stream_key: &str, id: &str, block_ms: usize) -> Result<Vec<(String, Vec<(String, String)>)>, RedisError> {
        let result: RedisResult<Vec<(String, Vec<(String, String)>)>> = self.connection.xread(
            &[stream_key], 
            &[id], 
            block_ms
        );
        
        match result {
            Ok(stream_data) => Ok(stream_data),
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }
}