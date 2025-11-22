use serde::Deserialize;
use std::fs;

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub redis: RedisConfig,
    pub outputs: Vec<OutputConfig>,
    pub pipeline: PipelineConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct RedisConfig {
    pub url: String,
    pub stream_name: String,
    pub group_name: String,
    pub consumer_name: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct OutputConfig {
    #[serde(rename = "type")]
    pub output_type: OutputType,
    pub name: String,
    pub config: serde_json::Value,
}

#[derive(Debug, Deserialize, Clone)]
pub enum OutputType {
    #[serde(rename = "database")]
    Database,
    #[serde(rename = "api")]
    Api,
}

#[derive(Debug, Deserialize, Clone)]
pub struct PipelineConfig {
    pub filters: Option<Vec<String>>,
    pub transformations: Option<Vec<String>>,
}

impl Config {
    pub fn from_file(path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let contents = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&contents)?;
        Ok(config)
    }
}