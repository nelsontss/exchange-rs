//! Client API error envelope and pod outcome mapping.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use exchange_proto::exchange::v1::{cancel_rejection, submit_rejection};
use serde::Serialize;

use crate::client::PodRpcError;

/// Error rendered using the `docs/api.md` error envelope.
#[derive(Clone, Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    request_id: Option<String>,
}

impl ApiError {
    /// Creates an API error with an HTTP status and stable error code.
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            request_id: None,
        }
    }

    /// Attaches the client `request_id` for error echoing.
    pub fn with_request_id(mut self, request_id: Option<String>) -> Self {
        self.request_id = request_id.filter(|value| !value.is_empty());
        self
    }

    /// Invalid JSON or request field (`400 invalid_request`).
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    /// Missing or invalid bearer token (`401 unauthorized`).
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "unauthorized", message)
    }

    /// Valid token lacking required scope (`403 forbidden`).
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "forbidden", message)
    }

    /// Identity verification backend unavailable (`503 service_unavailable`).
    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            message,
        )
    }

    /// Price parsing/on-tick failure (`422 invalid_price`).
    pub fn invalid_price(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, "invalid_price", message)
    }

    /// Quantity parsing/on-lot failure (`422 invalid_quantity`).
    pub fn invalid_quantity(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_quantity",
            message,
        )
    }

    /// Zero quantity (`422 quantity_not_positive`).
    pub fn quantity_not_positive() -> Self {
        Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "quantity_not_positive",
            "quantity must be greater than zero",
        )
    }

    /// Unexpected internal error (`500 internal_error`).
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
    }
}

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    error: ErrorBody<'a>,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorEnvelope {
            error: ErrorBody {
                code: self.code,
                message: &self.message,
                request_id: self.request_id.as_deref(),
            },
        };
        (self.status, Json(body)).into_response()
    }
}

/// Maps a pod transport/RPC failure to the client API error contract.
pub fn map_rpc_error(error: PodRpcError) -> ApiError {
    match error {
        PodRpcError::InvalidArgument(message) => {
            ApiError::invalid_request(format!("pod rejected request: {message}"))
        }
        PodRpcError::DeadlineExceeded(_) => ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "timeout",
            "command outcome unknown; retry with the same request_id",
        ),
        PodRpcError::Unavailable(_) => ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "service_unavailable",
            "engine pod is unavailable",
        ),
        PodRpcError::Other(_) => ApiError::internal("engine pod command failed"),
    }
}

/// Maps a submit rejection code to the client API error contract.
pub fn map_submit_rejection(code: i32) -> ApiError {
    let code =
        submit_rejection::Code::try_from(code).unwrap_or(submit_rejection::Code::Unspecified);
    match code {
        submit_rejection::Code::UnknownSymbol => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown_symbol",
            "symbol does not exist",
        ),
        submit_rejection::Code::QuantityNotPositive => ApiError::quantity_not_positive(),
        submit_rejection::Code::WouldCross => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "would_cross",
            "post-only order would cross the book",
        ),
        submit_rejection::Code::InsufficientLiquidity => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "insufficient_liquidity",
            "fill-or-kill order cannot fill completely",
        ),
        submit_rejection::Code::QuantityOverflow => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "quantity_overflow",
            "order quantity would overflow",
        ),
        submit_rejection::Code::IdExhausted => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "id_exhausted",
            "no order ids remain",
        ),
        submit_rejection::Code::Overloaded => ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded",
            "this symbol's mailbox is full; retry",
        ),
        submit_rejection::Code::Unspecified => {
            ApiError::internal("engine returned an unspecified rejection")
        }
    }
}

/// Maps a cancel rejection code to the client API error contract.
pub fn map_cancel_rejection(code: i32) -> ApiError {
    let code =
        cancel_rejection::Code::try_from(code).unwrap_or(cancel_rejection::Code::Unspecified);
    match code {
        cancel_rejection::Code::UnknownSymbol => ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_symbol",
            "symbol does not exist",
        ),
        cancel_rejection::Code::OrderNotFound => ApiError::new(
            StatusCode::NOT_FOUND,
            "order_not_found",
            "no order with that id",
        ),
        cancel_rejection::Code::OrderNotActive => ApiError::new(
            StatusCode::CONFLICT,
            "order_not_active",
            "order is already filled or cancelled",
        ),
        cancel_rejection::Code::Overloaded => ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded",
            "this symbol's mailbox is full; retry",
        ),
        cancel_rejection::Code::Unspecified => {
            ApiError::internal("engine returned an unspecified rejection")
        }
    }
}
