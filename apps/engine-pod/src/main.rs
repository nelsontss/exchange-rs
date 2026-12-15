use std::{env, net::SocketAddr};

use engine_pod::{Pod, SymbolService};
use exchange_domain::Symbol;
use exchange_proto::exchange::v1::symbol_service_server::SymbolServiceServer;
use tonic::transport::{Server, server::TcpIncoming};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = env::var("ENGINE_POD_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_string())
        .parse()?;
    let symbols =
        parse_symbols(&env::var("ENGINE_POD_SYMBOLS").unwrap_or_else(|_| "BTC-USD".to_string()));
    let data_dir = env::var("ENGINE_POD_DATA_DIR").unwrap_or_else(|_| "data".to_string());
    let pod = match env::var("ENGINE_POD_MAILBOX_CAPACITY") {
        Ok(value) => {
            let capacity: usize = value.parse()?;
            Pod::open_with_mailbox_capacity(&data_dir, symbols, capacity)?
        }
        Err(_) => Pod::open(&data_dir, symbols)?,
    };

    let incoming = TcpIncoming::bind(addr)?;
    let addr = incoming.local_addr()?;
    let service = SymbolServiceServer::new(SymbolService::new(pod));

    eprintln!("engine-pod listening on {addr}");
    Server::builder()
        .add_service(service)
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
