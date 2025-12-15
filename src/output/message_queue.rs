use async_trait::async_trait;
use serde_json::Value;
use amiquip::{Connection, QueueDeclareOptions, Result, Publish};

#[derive(Debug, Clone)]
pub struct MessageQueueConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub exchange_name: String,
    pub routing_key: String,
}

pub struct MessageQueueOutput {
    config: MessageQueueConfig,
}

impl MessageQueueOutput {
    pub fn new(config: MessageQueueConfig) -> Self {
        Self { config }
    }

    fn connect(&self) -> Result<Connection> {
        let url = format!("amqp://{}:{}@{}:{}", 
            self.config.username, 
            self.config.password, 
            self.config.host, 
            self.config.port
        );
        Connection::insecure_open(&url)
    }
}

#[async_trait]
impl super::OutputDestination for MessageQueueOutput {
    async fn send(&self, data: Value) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let connection = self.connect()?;
        let channel = connection.open_channel(None)?;
        
        let queue = channel.queue_declare(QueueDeclareOptions::default())?;
        
        let payload = serde_json::to_vec(&data)?;
        channel.publish(Publish::new(&payload, &self.config.routing_key))
            .map_err(|e| Box::new(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))?;
        
        connection.close()
            .map_err(|e| Box::new(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))?;
        
        Ok(())
    }
}