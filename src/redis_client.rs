use redis::{AsyncCommands, Client, ConnectionLike, RedisResult};
use std::collections::HashMap;
use tokio::time::{timeout, Duration};

pub struct RedisClient {
    client: redis::Client,
}

impl RedisClient {
    pub async fn new(url: &str) -> Result<Self, redis::RedisError> {
        let client = redis::Client::open(url)?;
        
        // Test connection
        let mut conn = client.get_async_connection().await?;
        redis::cmd("PING").query_async(&mut conn).await?;
        
        Ok(Self { client })
    }
    
    pub async fn read_stream(
        &self,
        stream: &str,
        id: &str,
        count: usize,
    ) -> Result<Vec<HashMap<String, String>>, redis::RedisError> {
        let mut conn = self.client.get_async_connection().await?;
        
        let results: Vec<(String, HashMap<String, String>)> = 
            redis::Cmd::xread()
                .arg(&[stream])
                .arg(id)
                .arg("COUNT")
                .arg(count.to_string())
                .query_async(&mut conn)
                .await
                .unwrap_or_default();
        
        Ok(results.into_iter().map(|(_, fields)| fields).collect())
    }
    
    pub async fn write_to_stream(
        &self,
        stream: &str,
        values: &[(String, String)],
    ) -> Result<String, redis::RedisError> {
        let mut conn = self.client.get_async_connection().await?;
        redis::Cmd::xadd()
            .arg(stream)
            .arg("*")
            .arg(values)
            .query_async(&mut conn)
            .await
    }
}