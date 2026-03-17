use crate::redis_client::RedisClient;
use crate::config::EngineConfig;
use crate::output::OutputHandler;
use std::thread;
use std::time::Duration;

pub struct StreamSyncEngine {
    redis_client: RedisClient,
    output_handler: OutputHandler,
    config: EngineConfig,
}

impl StreamSyncEngine {
    pub fn new(config: EngineConfig) -> Result<Self, Box<dyn std::error::Error>> {
        let mut redis_client = RedisClient::new(&config.redis_url)?;
        redis_client.connect()?;
        
        let output_handler = OutputHandler::new(config.output_config.clone());
        
        Ok(StreamSyncEngine {
            redis_client,
            output_handler,
            config,
        })
    }

    pub fn start(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Starting Stream Sync Engine...");
        
        loop {
            match self.redis_client.read_stream(
                &self.config.stream_name,
                &self.config.consumer_group,
                &self.config.consumer_id,
                self.config.batch_size,
            ) {
                Ok(events) => {
                    if !events.is_empty() {
                        let event_ids: Vec<String> = events.iter()
                            .filter_map(|event| event.get("message_id").cloned())
                            .collect();
                        
                        for event in events {
                            if let Err(e) = self.output_handler.handle_event(event) {
                                eprintln!("Error handling event: {}", e);
                            }
                        }
                        
                        if let Err(e) = self.redis_client.acknowledge_messages(
                            &self.config.stream_name,
                            &self.config.consumer_group,
                            &event_ids,
                        ) {
                            eprintln!("Error acknowledging messages: {}", e);
                        }
                    }
                },
                Err(_) => {
                    // No events available, continue with backoff
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
            }
            
            thread::sleep(Duration::from_millis(self.config.poll_interval_ms));
        }
    }
}