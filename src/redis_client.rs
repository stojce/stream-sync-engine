// Redis client module for connecting to Redis streams
use redis::{Client, Commands, Connection, RedisResult};
use std::time::Duration;

#[derive(Debug)]
pub enum RedisError {
    ConnectionFailed(String),
    StreamReadFailed(String),
    StreamWriteFailed(String),
}

impl std::fmt::Display for RedisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RedisError::ConnectionFailed(msg) => write!(f, "Redis connection failed: {}", msg),
            RedisError::StreamReadFailed(msg) => write!(f, "Redis stream read failed: {}", msg),
            RedisError::StreamWriteFailed(msg) => write!(f, "Redis stream write failed: {}", msg),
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
    
    pub fn read_stream(&mut self, stream_name: &str, block_ms: u64) -> Result<Vec<redis::Value>, RedisError> {
        let mut cmd = redis::cmd("XREAD");
        cmd.arg("BLOCK").arg(block_ms).arg("STREAMS");
        cmd.arg(stream_name).arg("$");
        
        let result: RedisResult<redis::Value> = cmd.query(&mut self.connection);
        
        match result {
            Ok(value) => {
                // Process the response based on Redis protocol
                if let redis::Value::Bulk(values) = value {
                    Ok(values)
                } else {
                    Err(RedisError::StreamReadFailed("Unexpected response format".to_string()))
                }
            }
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }
    
    pub fn write_to_stream(&mut self, stream_name: &str, fields: &[(&str, &str)]) -> Result<(), RedisError> {
        let mut cmd = redis::cmd("XADD");
        cmd.arg(stream_name).arg("*");
        
        for (field, value) in fields {
            cmd.arg(field).arg(value);
        }
        
        let result: RedisResult<()> = cmd.query(&mut self.connection);
        
        match result {
            Ok(_) => Ok(()),
            Err(e) => Err(RedisError::StreamWriteFailed(e.to_string())),
        }
    }
    
    pub fn xread_group(
        &mut self, 
        group_name: &str, 
        consumer_name: &str, 
        streams: &[&str], 
        ids: &[&str]
    ) -> Result<Vec<redis::Value>, RedisError> {
        let mut cmd = redis::cmd("XREADGROUP");
        cmd.arg("GROUP").arg(group_name).arg(consumer_name);
        cmd.arg("STREAMS");
        
        for stream in streams {
            cmd.arg(stream);
        }
        
        for id in ids {
            cmd.arg(id);
        }
        
        let result: RedisResult<redis::Value> = cmd.query(&mut self.connection);
        
        match result {
            Ok(value) => {
                if let redis::Value::Bulk(values) = value {
                    Ok(values)
                } else {
                    Err(RedisError::StreamReadFailed("Unexpected response format from XREADGROUP".to_string()))
                }
            }
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }
    
    pub fn xack(&mut self, stream_name: &str, group_name: &str, id: &str) -> Result<bool, RedisError> {
        let mut cmd = redis::cmd("XACK");
        cmd.arg(stream_name).arg(group_name).arg(id);
        
        let result: RedisResult<i32> = cmd.query(&mut self.connection);
        
        match result {
            Ok(acknowledged_count) => Ok(acknowledged_count > 0),
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }
}