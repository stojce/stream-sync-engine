# Stream Sync Engine

A high-performance Rust-based real-time data synchronization engine that processes and routes Redis stream events to various output destinations.

## Installation

```bash
# Install Rust toolchain
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Clone and build project
git clone <repository>
cd stream-sync-engine
cargo build --release
```

## Usage

```bash
# Run with default configuration
cargo run

# Run with custom config file
cargo run -- --config path/to/config.toml
```

## Features

- Real-time Redis stream consumption and processing
- Configurable data transformation pipelines with filtering and mapping
- Multi-destination output support including databases, APIs, and message queues