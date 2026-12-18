//! Kafka ingestion for private execution reports.

mod kafka;

pub(crate) use kafka::start_consumer;
