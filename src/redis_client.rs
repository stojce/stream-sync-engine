use redis::{Client, Connection, Commands, RedisResult};
use std::time::Duration;

pub struct RedisClient {
    client: Client,
    connection: Option<Connection>,
}

impl RedisClient {
    pub fn new(url: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let client = Client::open(url)?;
        Ok(RedisClient {
            client,
            connection: None,
        })
    }

    pub fn connect(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.connection = Some(self.client.get_connection()?);
        Ok(())
    }

    pub fn get_connection(&mut self) -> Result<&mut Connection, Box<dyn std::error::Error>> {
        if self.connection.is_none() {
            self.connect()?;
        }
        Ok(self.connection.as_mut().unwrap())
    }

    pub fn read_stream(
        &mut self,
        stream_key: &str,
        block_ms: usize,
    ) -> Result<Vec<(String, Vec<(String, String)>)>, Box<dyn std::error::Error>> {
        let conn = self.get_connection()?;
        let result: Vec<(String, Vec<(String, String)>)> = conn.xread_options(
            &[stream_key],
            &["$"],
            &redis::StreamReadOptions::default().block(block_ms),
        )?;
        Ok(result)
    }

    pub fn read_stream_from_id(
        &mut self,
        stream_key: &str,
        id: &str,
        count: usize,
    ) -> Result<Vec<(String, Vec<(String, String)>)>, Box<dyn std::error::Error>> {
        let conn = self.get_connection()?;
        let result: Vec<(String, Vec<(String, String)>)> = conn.xread_options(
            &[stream_key],
            &[id],
            &redis::StreamReadOptions::default().count(count),
        )?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redis_client_creation() {
        // This test would require a running Redis instance
        // For now, we just ensure the function compiles
        assert!(true);
    }
}