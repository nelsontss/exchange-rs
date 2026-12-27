use std::sync::Arc;
use std::{env, net::SocketAddr};

use engine_pod::{KafkaConfig, MarketDataGrpcService, Pod, PodConfig, SymbolService};
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::market_data_service_server::MarketDataServiceServer;
use exchange_proto::exchange::v1::symbol_service_server::SymbolServiceServer;
use tonic::transport::{Server, server::TcpIncoming};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    exchange_telemetry::start();
    let addr: SocketAddr = env::var("ENGINE_POD_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_string())
        .parse()?;
    let symbols =
        parse_symbols(&env::var("ENGINE_POD_SYMBOLS").unwrap_or_else(|_| "BTC-USD".to_string()));
    let data_dir = env::var("ENGINE_POD_DATA_DIR").unwrap_or_else(|_| "data".to_string());
    let mut config = PodConfig::new();
    if let Ok(value) = env::var("ENGINE_POD_MAILBOX_CAPACITY") {
        config = config.with_mailbox_capacity(value.parse()?);
    }
    if let Ok(value) = env::var("ENGINE_POD_CHECKPOINT_INTERVAL") {
        config = config.with_checkpoint_interval(value.parse()?);
    }
    if let Ok(value) = env::var("ENGINE_POD_CHECKPOINT_URL") {
        config = config.with_checkpoint_store_url(value);
    }
    if let Ok(brokers) = env::var("ENGINE_POD_KAFKA_BROKERS") {
        let topic = env::var("ENGINE_POD_KAFKA_TOPIC")
            .unwrap_or_else(|_| "engine.wal.commands".to_string());
        let mut kafka = KafkaConfig::new(brokers, topic);
        if let Ok(market_topic) = env::var("ENGINE_POD_KAFKA_MARKET_TOPIC") {
            let private_topic = env::var("ENGINE_POD_KAFKA_PRIVATE_TOPIC")
                .unwrap_or_else(|_| "private.reports".to_string());
            kafka = kafka.with_event_topics(market_topic, private_topic);
        } else if let Ok(private_topic) = env::var("ENGINE_POD_KAFKA_PRIVATE_TOPIC") {
            kafka = kafka.with_event_topics("market.events", private_topic);
        }
        config = config.with_kafka(kafka);
    }
    let pod = Pod::open_with_config(&data_dir, symbols, config).await?;
    let pod = Arc::new(pod);

    let incoming = TcpIncoming::bind(addr)?;
    let addr = incoming.local_addr()?;
    let service = SymbolServiceServer::new(SymbolService::new(pod.clone()));
    let market_data_service = MarketDataServiceServer::new(MarketDataGrpcService::new(pod));
    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(exchange_proto::FILE_DESCRIPTOR_SET)
        .build_v1()?;

    eprintln!("engine-pod listening on {addr}");
    Server::builder()
        .add_service(service)
        .add_service(market_data_service)
        .add_service(reflection)
        .serve_with_incoming_shutdown(incoming, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

fn parse_symbols(value: &str) -> Vec<Symbol> {
    value
        .split(',')
        .map(str::trim)
        .filter(|symbol| !symbol.is_empty())
        .map(Symbol::from)
        .collect()
}
