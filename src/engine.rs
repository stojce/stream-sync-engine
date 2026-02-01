// Core synchronization engine
use crate::redis_client::{RedisClient, StreamEvent};
use crate::output::OutputHandler;
use crate::config::EngineConfig;
use std::thread;
use std::time::Duration;

pub struct Engine {
    redis_client: RedisClient,
    output_handlers: Vec<Box<dyn OutputHandler>>,
    config: EngineConfig,
}

impl Engine {
    pub fn new(
        redis_url: &str,
        output_handlers: Vec<Box<dyn OutputHandler>>,
        config: EngineConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let redis_client = RedisClient::new(redis_url)?;
        
        Ok(Engine {
            redis_client,
            output_handlers,
            config,
        })
    }

    pub fn run(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        println!("Starting stream sync engine...");
        let mut last_ids: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        
        loop {
            for stream_config in &self.config.streams {
                let stream_name = &stream_config.name;
                let last_id = last_ids.get(stream_name).unwrap_or(&"$".to_string()).clone();
                
                match self.redis_client.read_stream_with_last_id(stream_name, &last_id, 5000) {
                    Ok(events) => {
                        if !events.is_empty() {
                            self.process_events(events, stream_config.name.clone())?;
                            
                            if let Some(last_event) = events.last() {
                                last_ids.insert(stream_name.clone(), last_event.id.clone());
                            }
                        }
                    },
                    Err(e) => {
                        eprintln!("Error reading from Redis stream {}: {}", stream_name, e);
                        thread::sleep(Duration::from_millis(1000));
                    }
                }
            }
        }
    }

    fn process_events(&mut self, events: Vec<StreamEvent>, stream_name: String) -> Result<(), Box<dyn std::error::Error>> {
        for event in events {
            for handler in &mut self.output_handlers {
                handler.handle_event(&event, &stream_name)?;
            }
        }
        
        Ok(())
    }
}