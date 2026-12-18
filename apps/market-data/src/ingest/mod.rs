//! Kafka ingestion for public market events.

mod kafka;

pub(crate) use kafka::start_consumer;
