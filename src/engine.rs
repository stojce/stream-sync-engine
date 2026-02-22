use crate::redis_client::{RedisClient, RedisError};
use crate::config::EngineConfig;
use std::collections::HashMap;
use std::thread;
use std::time::Duration;

pub struct StreamSyncEngine {
    redis_client: RedisClient,
    config: EngineConfig,
}

impl StreamSyncEngine {
    pub fn new(config: EngineConfig) -> Result<Self, RedisError> {
        let redis_client = RedisClient::new(&config.redis_url)?;
        
        Ok(StreamSyncEngine {
            redis_client,
            config,
        })
    }
    
    pub fn start(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        loop {
            match self.process_stream_events() {
                Ok(_) => {},
                Err(e) => {
                    eprintln!("Error processing stream events: {}", e);
                    thread::sleep(Duration::from_secs(1));
                }
            }
        }
    }
    
    fn process_stream_events(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let events = self.redis_client.read_stream(
            &self.config.input_stream,
            self.config.block_timeout_ms
        )?;
        
        for event in events {
            if let redis::Value::Bulk(event_data) = event {
                // Extract stream name and entries
                if event_data.len() >= 2 {
                    if let (redis::Value::Data(stream_name_bytes), redis::Value::Bulk(entries)) = (&event_data[0], &event_data[1]) {
                        let stream_name = String::from_utf8_lossy(stream_name_bytes);
                        println!("Processing events from stream: {}", stream_name);
                        
                        for entry in entries {
                            if let redis::Value::Bulk(entry_data) = entry {
                                // Process each entry [ID, [key1, val1, key2, val2, ...]]
                                if entry_data.len() >= 2 {
                                    let id_bytes = entry_data[0].clone();
                                    let id = match id_bytes {
                                        redis::Value::Data(bytes) => String::from_utf8_lossy(&bytes).to_string(),
                                        _ => continue,
                                    };
                                    
                                    let fields = &entry_data[1];
                                    if let redis::Value::Bulk(field_values) = fields {
                                        let mut event_map = HashMap::new();
                                        
                                        // Parse field-value pairs
                                        for chunk in field_values.chunks(2) {
                                            if chunk.len() == 2 {
                                                if let (redis::Value::Data(key), redis::Value::Data(val)) = (&chunk[0], &chunk[1]) {
                                                    let key_str = String::from_utf8_lossy(key);
                                                    let val_str = String::from_utf8_lossy(val);
                                                    event_map.insert(key_str.to_string(), val_str.to_string());
                                                }
                                            }
                                        }
                                        
                                        // Apply transformations
                                        let transformed_event = self.transform_event(event_map);
                                        
                                        // Send to outputs
                                        self.send_to_outputs(&transformed_event)?;
                                        
                                        // Acknowledge the message
                                        self.redis_client.xack(&self.config.input_stream, 
                                                              &self.config.consumer_group, 
                                                              &id)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        
        Ok(())
    }
    
    fn transform_event(&self, mut event: HashMap<String, String>) -> HashMap<String, String> {
        // Apply any configured transformations
        for rule in &self.config.transformation_rules {
            if let Some(source_value) = event.get(&rule.source_field) {
                if rule.operation == "uppercase" {
                    event.insert(rule.target_field.clone(), source_value.to_uppercase());
                } else if rule.operation == "lowercase" {
                    event.insert(rule.target_field.clone(), source_value.to_lowercase());
                }
                // Additional transformation rules can be added here
            }
        }
        event
    }
    
    fn send_to_outputs(&self, event: &HashMap<String, String>) -> Result<(), Box<dyn std::error::Error>> {
        // Implementation would depend on output modules
        println!("Sending event to outputs: {:?}", event);
        Ok(())
    }
}