#![allow(dead_code)]

use redis::{Client, Connection, Commands, RedisResult};
use std::time::Duration;
use tokio::time::sleep;

pub struct RedisClient {
    client: Client,
    connection: Option<Connection>,
}

#[derive(Debug)]
pub enum RedisError {
    ConnectionFailed(String),
    StreamReadFailed(String),
    ParseError(String),
}

impl RedisClient {
    pub fn new(url: &str) -> Result<Self, RedisError> {
        let client = Client::open(url).map_err(|e| RedisError::ConnectionFailed(e.to_string()))?;
        Ok(RedisClient {
            client,
            connection: None,
        })
    }

    pub async fn connect(&mut self) -> Result<(), RedisError> {
        let conn = self.client.get_connection().map_err(|e| RedisError::ConnectionFailed(e.to_string()))?;
        self.connection = Some(conn);
        Ok(())
    }

    pub async fn read_stream(
        &mut self,
        stream_name: &str,
        group: &str,
        consumer: &str,
        count: usize,
        block_ms: usize,
    ) -> Result<Vec<(String, Vec<(String, String)>)>, RedisError> {
        if self.connection.is_none() {
            self.connect().await.map_err(|e| RedisError::ConnectionFailed(e.to_string()))?;
        }

        // Attempt to read from stream with retry logic
        let mut attempts = 0;
        let max_attempts = 5;
        
        loop {
            match self.try_read_stream(stream_name, group, consumer, count, block_ms) {
                Ok(result) => return Ok(result),
                Err(e) if attempts < max_attempts => {
                    attempts += 1;
                    eprintln!("Redis stream read failed (attempt {}/{}): {:?}", attempts, max_attempts, e);
                    sleep(Duration::from_millis(500 * attempts as u64)).await; // Exponential backoff
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn try_read_stream(
        &mut self,
        stream_name: &str,
        group: &str,
        consumer: &str,
        count: usize,
        block_ms: usize,
    ) -> Result<Vec<(String, Vec<(String, String)>)>, RedisError> {
        let conn = self.connection.as_mut().unwrap();
        
        let result: RedisResult<Vec<(String, Vec<(String, redis::Value)>)>> = conn.xread_options(
            &[stream_name],
            &[">"],
            &redis::streams::StreamReadOptions::default()
                .group(group, consumer)
                .count(count)
                .block(block_ms),
        );

        match result {
            Ok(data) => {
                let mut parsed_data = Vec::new();
                
                for (id, fields) in data {
                    let mut field_pairs = Vec::new();
                    
                    for (key, value) in fields {
                        let str_value = match value {
                            redis::Value::Data(bytes) => String::from_utf8_lossy(&bytes).to_string(),
                            redis::Value::Int(i) => i.to_string(),
                            _ => return Err(RedisError::ParseError("Unsupported value type".to_string())),
                        };
                        field_pairs.push((key, str_value));
                    }
                    
                    parsed_data.push((id, field_pairs));
                }
                
                Ok(parsed_data)
            },
            Err(e) => Err(RedisError::StreamReadFailed(e.to_string())),
        }
    }

    pub fn xack(&mut self, stream_name: &str, group: &str, id: &str) -> Result<(), RedisError> {
        let conn = self.connection.as_mut().unwrap();
        conn.xack(stream_name, group, &[id]).map_err(|e| RedisError::StreamReadFailed(e.to_string()))?;
        Ok(())
    }
}
