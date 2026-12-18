//! gRPC adapter exposing the pod's command surface.

use std::sync::Arc;

use exchange_domain::{OrderId, ParticipantId, RequestId, Side, Symbol, TimeInForce};
use exchange_proto::exchange::v1::{
    self, CancelOrderRequest, CancelOrderResponse, CancelRejection, OrderInfo, SubmitOrderRequest,
    SubmitOrderResponse, SubmitRejection, cancel_order_response, cancel_rejection,
    submit_order_response, submit_rejection,
};
use tonic::{Request, Response, Status};

use crate::engine::{
    CancelAck, CancelRejectCode, CancelRequest, CommandError, Order, OrderSnapshot, Pod,
    RejectCode, SubmitAck,
};

/// The pod's gRPC service implementation.
pub struct SymbolService {
    pod: Arc<Pod>,
}

impl SymbolService {
    /// Wraps a pod in the gRPC service.
    pub fn new(pod: Arc<Pod>) -> Self {
        Self { pod }
    }
}

#[tonic::async_trait]
impl v1::symbol_service_server::SymbolService for SymbolService {
    async fn submit_order(
        &self,
        request: Request<SubmitOrderRequest>,
    ) -> Result<Response<SubmitOrderResponse>, Status> {
        let request = request.into_inner();
        let order = to_order(request)?;
        submit_result(self.pod.submit(order).await)
    }

    async fn cancel_order(
        &self,
        request: Request<CancelOrderRequest>,
    ) -> Result<Response<CancelOrderResponse>, Status> {
        let request = request.into_inner();
        let cancel = to_cancel_request(request)?;
        cancel_result(self.pod.cancel(cancel).await)
    }
}

fn to_order(request: SubmitOrderRequest) -> Result<Order, Status> {
    Ok(Order {
        symbol: Symbol::new(request.symbol),
        request_id: RequestId::new(request.request_id),
        participant: ParticipantId::new(request.participant),
        side: parse_side(request.side)?,
        price: request.price_ticks,
        quantity: request.quantity_lots,
        time_in_force: parse_time_in_force(request.time_in_force)?,
    })
}

fn to_cancel_request(request: CancelOrderRequest) -> Result<CancelRequest, Status> {
    let order_id = request
        .order_id
        .parse::<u64>()
        .map(OrderId::new)
        .map_err(|_| Status::invalid_argument("order_id must be an unsigned integer"))?;
    Ok(CancelRequest {
        symbol: Symbol::new(request.symbol),
        request_id: RequestId::new(request.request_id),
        participant: ParticipantId::new(request.participant),
        order_id,
    })
}

fn parse_side(value: i32) -> Result<Side, Status> {
    match v1::Side::try_from(value) {
        Ok(v1::Side::Buy) => Ok(Side::Buy),
        Ok(v1::Side::Sell) => Ok(Side::Sell),
        Ok(v1::Side::Unspecified) => Err(Status::invalid_argument("side is required")),
        Err(_) => Err(Status::invalid_argument("unknown side")),
    }
}

fn parse_time_in_force(value: i32) -> Result<TimeInForce, Status> {
    match v1::TimeInForce::try_from(value) {
        Ok(v1::TimeInForce::Gtc) => Ok(TimeInForce::Gtc),
        Ok(v1::TimeInForce::PostOnly) => Ok(TimeInForce::PostOnly),
        Ok(v1::TimeInForce::Ioc) => Ok(TimeInForce::Ioc),
        Ok(v1::TimeInForce::Fok) => Ok(TimeInForce::Fok),
        Ok(v1::TimeInForce::Unspecified) => {
            Err(Status::invalid_argument("time_in_force is required"))
        }
        Err(_) => Err(Status::invalid_argument("unknown time_in_force")),
    }
}

fn submit_result(
    result: Result<SubmitAck, CommandError>,
) -> Result<Response<SubmitOrderResponse>, Status> {
    match result {
        Ok(ack) => Ok(Response::new(submit_response(ack))),
        Err(CommandError::Overloaded) => Ok(Response::new(SubmitOrderResponse {
            outcome: Some(submit_order_response::Outcome::Rejected(SubmitRejection {
                code: submit_rejection::Code::Overloaded as i32,
            })),
        })),
        Err(CommandError::Unavailable) => Err(Status::unavailable("symbol is unavailable")),
    }
}

fn cancel_result(
    result: Result<CancelAck, CommandError>,
) -> Result<Response<CancelOrderResponse>, Status> {
    match result {
        Ok(ack) => Ok(Response::new(cancel_response(ack))),
        Err(CommandError::Overloaded) => Ok(Response::new(CancelOrderResponse {
            outcome: Some(cancel_order_response::Outcome::Rejected(CancelRejection {
                code: cancel_rejection::Code::Overloaded as i32,
            })),
        })),
        Err(CommandError::Unavailable) => Err(Status::unavailable("symbol is unavailable")),
    }
}

fn submit_response(ack: SubmitAck) -> SubmitOrderResponse {
    let outcome = match ack {
        SubmitAck::Accepted { order } => {
            submit_order_response::Outcome::Accepted(order_info(order))
        }
        SubmitAck::Rejected { code } => submit_order_response::Outcome::Rejected(SubmitRejection {
            code: submit_reject_code(code) as i32,
        }),
    };
    SubmitOrderResponse {
        outcome: Some(outcome),
    }
}

fn cancel_response(ack: CancelAck) -> CancelOrderResponse {
    let outcome = match ack {
        CancelAck::Cancelled { order } => {
            cancel_order_response::Outcome::Cancelled(order_info(order))
        }
        CancelAck::Rejected { code } => cancel_order_response::Outcome::Rejected(CancelRejection {
            code: cancel_reject_code(code) as i32,
        }),
    };
    CancelOrderResponse {
        outcome: Some(outcome),
    }
}

fn order_info(order: OrderSnapshot) -> OrderInfo {
    OrderInfo {
        order_id: order.order_id.to_string(),
        symbol: order.symbol.to_string(),
        side: match order.side {
            Side::Buy => v1::Side::Buy as i32,
            Side::Sell => v1::Side::Sell as i32,
        },
        price_ticks: order.price,
        quantity_lots: order.quantity,
        time_in_force: match order.time_in_force {
            TimeInForce::Gtc => v1::TimeInForce::Gtc as i32,
            TimeInForce::PostOnly => v1::TimeInForce::PostOnly as i32,
            TimeInForce::Ioc => v1::TimeInForce::Ioc as i32,
            TimeInForce::Fok => v1::TimeInForce::Fok as i32,
        },
    }
}

fn submit_reject_code(code: RejectCode) -> submit_rejection::Code {
    match code {
        RejectCode::UnknownSymbol => submit_rejection::Code::UnknownSymbol,
        RejectCode::QuantityNotPositive => submit_rejection::Code::QuantityNotPositive,
        RejectCode::WouldCross => submit_rejection::Code::WouldCross,
        RejectCode::InsufficientLiquidity => submit_rejection::Code::InsufficientLiquidity,
        RejectCode::QuantityOverflow => submit_rejection::Code::QuantityOverflow,
        RejectCode::IdExhausted => submit_rejection::Code::IdExhausted,
    }
}

fn cancel_reject_code(code: CancelRejectCode) -> cancel_rejection::Code {
    match code {
        CancelRejectCode::UnknownSymbol => cancel_rejection::Code::UnknownSymbol,
        CancelRejectCode::OrderNotFound => cancel_rejection::Code::OrderNotFound,
        CancelRejectCode::OrderNotActive => cancel_rejection::Code::OrderNotActive,
    }
}
