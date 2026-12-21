//! Kafka ingestion for public market events.

mod history;
mod kafka;

pub(crate) use history::start_history_consumer;
pub(crate) use kafka::start_consumer;
