//! Identifiers exchanged between the client API, gateway and engine pods.

use std::fmt;

macro_rules! string_id {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(String);

        impl $name {
            /// Creates an identifier from its textual form.
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            /// Returns the identifier as a string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self::new(value)
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self::new(value)
            }
        }
    };
}

string_id!(Symbol, "A tradable market, e.g. `BTC-USD`.");
string_id!(
    ParticipantId,
    "An authenticated trading account, e.g. `acct-7`."
);
string_id!(
    RequestId,
    "A client request's idempotency key, e.g. `req-001`."
);

/// The venue-assigned identity of an accepted order.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OrderId(u64);

impl OrderId {
    /// Creates an identifier from its raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_ids_preserve_their_value() {
        let symbol = Symbol::from("BTC-USD");
        assert_eq!(symbol.as_str(), "BTC-USD");
        assert_eq!(symbol.to_string(), "BTC-USD");

        let participant = ParticipantId::new("acct-7");
        assert_eq!(participant.as_str(), "acct-7");

        let request = RequestId::from(String::from("req-001"));
        assert_eq!(request.as_str(), "req-001");
    }

    #[test]
    fn order_id_round_trips() {
        let id = OrderId::new(12);
        assert_eq!(id.get(), 12);
        assert_eq!(id.to_string(), "12");
    }
}
