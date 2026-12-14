//! Core exchange vocabulary shared across services.
//!
//! This crate is pure domain logic: no I/O, no async runtime, no wire types.

mod ids;

pub use ids::{OrderId, ParticipantId, RequestId, Symbol};

use std::fmt;
use std::str::FromStr;

/// The state of an order after a command has been applied.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum OrderStatus {
    /// Resting on the book with no fills yet.
    Open,
    /// Resting on the book after at least one fill.
    PartiallyFilled,
    /// Fully filled; terminal.
    Filled,
    /// Cancelled with quantity remaining; terminal.
    Cancelled,
}

/// Which side of the book an order trades on.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    /// Wire name used by the client API.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returned when a string is not a valid [`Side`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParseSideError;

impl fmt::Display for ParseSideError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("side must be `buy` or `sell`")
    }
}

impl std::error::Error for ParseSideError {}

impl FromStr for Side {
    type Err = ParseSideError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "buy" => Ok(Self::Buy),
            "sell" => Ok(Self::Sell),
            _ => Err(ParseSideError),
        }
    }
}

/// How long an order stays eligible to trade.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum TimeInForce {
    /// Matches what it can and rests the remainder until it fills or is cancelled.
    #[default]
    Gtc,
    /// Rests, but is rejected if it would trade immediately.
    PostOnly,
    /// Matches what it can and cancels the remainder immediately.
    Ioc,
    /// Matches only when the whole quantity can fill immediately.
    Fok,
}

impl TimeInForce {
    /// Wire name used by the client API.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gtc => "gtc",
            Self::PostOnly => "post_only",
            Self::Ioc => "ioc",
            Self::Fok => "fok",
        }
    }
}

impl fmt::Display for TimeInForce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returned when a string is not a valid [`TimeInForce`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParseTimeInForceError;

impl fmt::Display for ParseTimeInForceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("time_in_force must be `gtc`, `post_only`, `ioc` or `fok`")
    }
}

impl std::error::Error for ParseTimeInForceError {}

impl FromStr for TimeInForce {
    type Err = ParseTimeInForceError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "gtc" => Ok(Self::Gtc),
            "post_only" => Ok(Self::PostOnly),
            "ioc" => Ok(Self::Ioc),
            "fok" => Ok(Self::Fok),
            _ => Err(ParseTimeInForceError),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_round_trips() {
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(side.as_str().parse::<Side>(), Ok(side));
        }
        assert!("bid".parse::<Side>().is_err());
    }

    #[test]
    fn time_in_force_round_trips() {
        for tif in [
            TimeInForce::Gtc,
            TimeInForce::PostOnly,
            TimeInForce::Ioc,
            TimeInForce::Fok,
        ] {
            assert_eq!(tif.as_str().parse::<TimeInForce>(), Ok(tif));
        }
        assert!("day".parse::<TimeInForce>().is_err());
    }
}
