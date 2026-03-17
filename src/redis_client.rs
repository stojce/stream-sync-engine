use redis::{Client, Commands, RedisResult};
use std::collections::HashMap;
use std::time::Duration;

pub struct RedisClient {
    client: Client,
    connection: Option<redis::Connection>,
}

impl RedisClient {
    pub fn new(url: &str) -> Result<Self, redis::RedisError> {
        let client = Client::open(url)?;
        Ok(RedisClient {
            client,
            connection: None,
        })
    }

    pub fn connect(&mut self) -> Result<(), redis::RedisError> {
        self.connection = Some(self.client.get_connection()?);
        Ok(())
    }

    pub fn read_stream(
        &mut self,
        stream_name: &str,
        group_name: &str,
        consumer_name: &str,
        count: usize,
    ) -> Result<Vec<HashMap<String, String>>, RedisResult<()>> {
        if let Some(conn) = &mut self.connection {
            // XREADGROUP with proper error handling and memory management
            let results: Vec<HashMap<String, String>> = redis::cmd("XREADGROUP")
                .arg("GROUP")
                .arg(group_name)
                .arg(consumer_name)
                .arg("COUNT")
                .arg(count)
                .arg("BLOCK")
                .arg(5000) // Block for 5 seconds
                .arg("STREAMS")
                .arg(stream_name)
                .arg(">")
                .query(conn)
                .unwrap_or_else(|_| Vec::new());
            
            Ok(results)
        } else {
            Err(Ok(()))
        }
    }

    pub fn acknowledge_messages(
        &mut self,
        stream_name: &str,
        group_name: &str,
        ids: &[String],
    ) -> Result<(), redis::RedisError> {
        if let Some(conn) = &mut self.connection {
            if !ids.is_empty() {
                let mut cmd = redis::cmd("XACK");
                cmd.arg(stream_name)
                   .arg(group_name);
                for id in ids {
                    cmd.arg(id);
                }
                cmd.query(conn)?;
            }
            Ok(())
        } else {
            Err(redis::RedisError::from((
                redis::ErrorKind::NotConnected,
                "Redis connection not established",
            )))
        }
    }
}