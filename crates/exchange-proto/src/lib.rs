//! Wire contract shared between the engine pods and their callers.

pub mod exchange {
    pub mod v1 {
        tonic::include_proto!("exchange.v1");
    }
}

/// Encoded protobuf descriptor set for the `exchange.v1` package.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/exchange_descriptor.bin"));
