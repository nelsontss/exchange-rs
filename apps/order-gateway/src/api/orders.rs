//! REST order endpoints and request/response translation.

use axum::Json;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{SecondsFormat, Utc};
use exchange_domain::{Side, TimeInForce};
use exchange_proto::exchange::v1::{
    CancelOrderRequest, Side as ProtoSide, SubmitOrderRequest, TimeInForce as ProtoTimeInForce,
    cancel_order_response, submit_order_response,
};
use serde::{Deserialize, Serialize};

use super::AppState;
use super::error::{ApiError, map_cancel_rejection, map_rpc_error, map_submit_rejection};
use exchange_domain::{DecimalError, SymbolSpec};

const PARTICIPANT_HEADER: &str = "x-participant-id";

#[derive(Deserialize)]
pub(crate) struct SubmitOrderBody {
    request_id: String,
    symbol: String,
    side: String,
    price: String,
    quantity: String,
    #[serde(default)]
    time_in_force: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct CancelOrderBody {
    request_id: String,
    symbol: String,
}

#[derive(Serialize)]
struct OrderResponse {
    request_id: String,
    order: OrderBody,
}

#[derive(Serialize)]
struct OrderBody {
    order_id: String,
    symbol: String,
    side: &'static str,
    price: String,
    quantity: String,
    time_in_force: &'static str,
}

#[derive(Serialize)]
pub(crate) struct HealthResponse {
    status: &'static str,
    ts: String,
}

/// `POST /v1/orders` — submit an order.
pub(crate) async fn submit_order(
    State(state): State<AppState>,
    headers: HeaderMap,
    payload: Result<Json<SubmitOrderBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = payload.map_err(json_rejection)?;
    let request_id = body.request_id;
    let with_id = |error: ApiError| error.with_request_id(Some(request_id.clone()));

    validate_request_id(&request_id).map_err(with_id)?;
    let side: Side = body
        .side
        .parse()
        .map_err(|_| with_id(ApiError::invalid_request("side must be `buy` or `sell`")))?;
    let time_in_force: TimeInForce = body
        .time_in_force
        .as_deref()
        .unwrap_or("gtc")
        .parse()
        .map_err(|_| {
            with_id(ApiError::invalid_request(
                "time_in_force must be `gtc`, `post_only`, `ioc` or `fok`",
            ))
        })?;
    let spec = state.symbols.get(&body.symbol).ok_or_else(|| {
        with_id(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown_symbol",
            "symbol does not exist",
        ))
    })?;
    let price_ticks = spec
        .price_to_ticks(&body.price)
        .map_err(|error| with_id(price_error(error)))?;
    let quantity_lots = spec
        .quantity_to_lots(&body.quantity)
        .map_err(|error| with_id(quantity_error(error)))?;
    if quantity_lots == 0 {
        return Err(with_id(ApiError::quantity_not_positive()));
    }

    let request = SubmitOrderRequest {
        request_id: request_id.clone(),
        participant: resolve_participant(&state, &headers),
        symbol: body.symbol,
        side: to_proto_side(side) as i32,
        price_ticks,
        quantity_lots,
        time_in_force: to_proto_time_in_force(time_in_force) as i32,
    };
    let response = state
        .pod
        .submit_order(request)
        .await
        .map_err(|error| with_id(map_rpc_error(error)))?;

    match response.outcome {
        Some(submit_order_response::Outcome::Accepted(order)) => {
            let order = order_body(spec, order).map_err(with_id)?;
            Ok((
                StatusCode::CREATED,
                Json(OrderResponse { request_id, order }),
            )
                .into_response())
        }
        Some(submit_order_response::Outcome::Rejected(rejection)) => {
            Err(with_id(map_submit_rejection(rejection.code)))
        }
        None => Err(with_id(ApiError::internal(
            "pod returned an empty submit response",
        ))),
    }
}

/// `POST /v1/orders/{order_id}/cancel` — cancel a live order.
pub(crate) async fn cancel_order(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
    payload: Result<Json<CancelOrderBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = payload.map_err(json_rejection)?;
    let request_id = body.request_id;
    let with_id = |error: ApiError| error.with_request_id(Some(request_id.clone()));

    validate_request_id(&request_id).map_err(with_id)?;
    if order_id.is_empty() || order_id.parse::<u64>().is_err() {
        return Err(with_id(ApiError::invalid_request(
            "order_id must be an unsigned integer",
        )));
    }
    let spec = state.symbols.get(&body.symbol).ok_or_else(|| {
        with_id(ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_symbol",
            "symbol does not exist",
        ))
    })?;

    let request = CancelOrderRequest {
        request_id: request_id.clone(),
        participant: resolve_participant(&state, &headers),
        symbol: body.symbol,
        order_id,
    };
    let response = state
        .pod
        .cancel_order(request)
        .await
        .map_err(|error| with_id(map_rpc_error(error)))?;

    match response.outcome {
        Some(cancel_order_response::Outcome::Cancelled(order)) => {
            let order = order_body(spec, order).map_err(with_id)?;
            Ok((StatusCode::OK, Json(OrderResponse { request_id, order })).into_response())
        }
        Some(cancel_order_response::Outcome::Rejected(rejection)) => {
            Err(with_id(map_cancel_rejection(rejection.code)))
        }
        None => Err(with_id(ApiError::internal(
            "pod returned an empty cancel response",
        ))),
    }
}

/// `GET /v1/health` — liveness response.
pub(crate) async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        ts: Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true),
    })
}

fn json_rejection(rejection: JsonRejection) -> ApiError {
    ApiError::invalid_request(format!("invalid JSON body: {}", rejection.body_text()))
}

fn validate_request_id(request_id: &str) -> Result<(), ApiError> {
    let valid_length = !request_id.is_empty() && request_id.len() <= 64;
    let valid_chars = request_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':'));
    if valid_length && valid_chars {
        Ok(())
    } else {
        Err(ApiError::invalid_request(
            "request_id must be 1-64 characters of [A-Za-z0-9_.:-]",
        ))
    }
}

fn resolve_participant(state: &AppState, headers: &HeaderMap) -> String {
    headers
        .get(PARTICIPANT_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| state.dev_participant.clone())
}

fn price_error(error: DecimalError) -> ApiError {
    match error {
        DecimalError::Malformed => ApiError::invalid_price("price must be a decimal string"),
        DecimalError::OffUnit => {
            ApiError::invalid_price("price must be positive and on the symbol tick size")
        }
        DecimalError::Overflow => ApiError::invalid_price("price is out of range"),
    }
}

fn quantity_error(error: DecimalError) -> ApiError {
    match error {
        DecimalError::Malformed => ApiError::invalid_quantity("quantity must be a decimal string"),
        DecimalError::OffUnit => {
            ApiError::invalid_quantity("quantity must be on the symbol lot size")
        }
        DecimalError::Overflow => ApiError::invalid_quantity("quantity is out of range"),
    }
}

fn to_proto_side(side: Side) -> ProtoSide {
    match side {
        Side::Buy => ProtoSide::Buy,
        Side::Sell => ProtoSide::Sell,
    }
}

fn to_proto_time_in_force(time_in_force: TimeInForce) -> ProtoTimeInForce {
    match time_in_force {
        TimeInForce::Gtc => ProtoTimeInForce::Gtc,
        TimeInForce::PostOnly => ProtoTimeInForce::PostOnly,
        TimeInForce::Ioc => ProtoTimeInForce::Ioc,
        TimeInForce::Fok => ProtoTimeInForce::Fok,
    }
}

fn order_body(
    spec: &SymbolSpec,
    order: exchange_proto::exchange::v1::OrderInfo,
) -> Result<OrderBody, ApiError> {
    let side = match ProtoSide::try_from(order.side) {
        Ok(ProtoSide::Buy) => "buy",
        Ok(ProtoSide::Sell) => "sell",
        _ => return Err(ApiError::internal("pod returned an invalid order side")),
    };
    let time_in_force = match ProtoTimeInForce::try_from(order.time_in_force) {
        Ok(ProtoTimeInForce::Gtc) => "gtc",
        Ok(ProtoTimeInForce::PostOnly) => "post_only",
        Ok(ProtoTimeInForce::Ioc) => "ioc",
        Ok(ProtoTimeInForce::Fok) => "fok",
        _ => return Err(ApiError::internal("pod returned an invalid time in force")),
    };
    let price = spec
        .format_price(order.price_ticks)
        .map_err(|_| ApiError::internal("pod returned an unformattable price"))?;
    let quantity = spec
        .format_quantity(order.quantity_lots)
        .map_err(|_| ApiError::internal("pod returned an unformattable quantity"))?;
    Ok(OrderBody {
        order_id: order.order_id,
        symbol: order.symbol,
        side,
        price,
        quantity,
        time_in_force,
    })
}
