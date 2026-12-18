//! gRPC adapter exposing public-safe book snapshots.

use std::sync::Arc;

use exchange_domain::Symbol;
use exchange_proto::exchange::v1::{
    BookLevel, GetBookSnapshotRequest, GetBookSnapshotResponse,
    market_data_service_server::MarketDataService,
};
use tonic::{Request, Response, Status};

use crate::engine::{BookLevelSnapshot, BookSnapshotError, Pod};

/// The pod's public book-snapshot gRPC service.
pub struct MarketDataGrpcService {
    pod: Arc<Pod>,
}

impl MarketDataGrpcService {
    /// Wraps a pod in the public market-data snapshot service.
    pub fn new(pod: Arc<Pod>) -> Self {
        Self { pod }
    }
}

#[tonic::async_trait]
impl MarketDataService for MarketDataGrpcService {
    async fn get_book_snapshot(
        &self,
        request: Request<GetBookSnapshotRequest>,
    ) -> Result<Response<GetBookSnapshotResponse>, Status> {
        let symbol = Symbol::new(request.into_inner().symbol);
        let snapshot = self
            .pod
            .book_snapshot(&symbol)
            .await
            .map_err(snapshot_status)?;
        let book = snapshot.book;
        Ok(Response::new(GetBookSnapshotResponse {
            symbol: book.symbol.to_string(),
            latest_command_seq: book.latest_command_seq,
            last_offset: snapshot.last_offset,
            bids: book.bids.into_iter().map(book_level).collect(),
            asks: book.asks.into_iter().map(book_level).collect(),
        }))
    }
}

fn book_level(level: BookLevelSnapshot) -> BookLevel {
    BookLevel {
        price_ticks: level.price_ticks,
        quantity_lots: level.quantity_lots,
    }
}

fn snapshot_status(error: BookSnapshotError) -> Status {
    match error {
        BookSnapshotError::UnknownSymbol => Status::not_found("unknown symbol"),
        BookSnapshotError::Unavailable => Status::unavailable("symbol is unavailable"),
    }
}
