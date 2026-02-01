// Redis client implementation for the stream sync engine
use redis::{Client, Commands, Connection, RedisResult};
use std::collections::HashMap;
use std::time::Duration;

pub struct RedisClient {
    connection: Connection,
}

impl RedisClient {
    pub fn new(url: &str) -> Result<Self, redis::RedisError> {
        let client = Client::open(url)?;
        let connection = client.get_connection().map_err(|e| {
            eprintln!("Failed to connect to Redis: {}", e);
            e
        })?;
        
        Ok(RedisClient { connection })
    }

    pub fn read_stream(&mut self, stream_name: &str, block_ms: usize) -> RedisResult<Vec<StreamEvent>> {
        // XREAD with blocking timeout to consume from stream
        let mut cmd = redis::cmd("XREAD");
        cmd.arg("BLOCK").arg(block_ms).arg("STREAMS")
           .arg(stream_name)
           .arg("$");
        
        let results: Vec<(String, Vec<(String, HashMap<String, String>)>)> = cmd.query(&mut self.connection)?;
        
        let mut events = Vec::new();
        for (_, entries) in results {
            for (id, fields) in entries {
                events.push(StreamEvent {
                    id,
                    fields,
                });
            }
        }
        
        Ok(events)
    }

    pub fn read_stream_with_last_id(&mut self, stream_name: &str, last_id: &str, block_ms: usize) -> RedisResult<Vec<StreamEvent>> {
        let mut cmd = redis::cmd("XREAD");
        cmd.arg("COUNT").arg(100).arg("BLOCK").arg(block_ms).arg("STREAMS")
           .arg(stream_name)
           .arg(last_id);
        
        let results: Vec<(String, Vec<(String, HashMap<String, String>)>)> = cmd.query(&mut self.connection)?;
        
        let mut events = Vec::new();
        for (_, entries) in results {
            for (id, fields) in entries {
                events.push(StreamEvent {
                    id,
                    fields,
                });
            }
        }
        
        Ok(events)
    }
}

#[derive(Debug, Clone)]
pub struct StreamEvent {
    pub id: String,
    pub fields: HashMap<String, String>,
}
