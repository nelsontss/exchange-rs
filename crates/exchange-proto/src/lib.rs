//! Wire contract shared between the engine pods and their callers.

pub mod exchange {
    pub mod v1 {
        tonic::include_proto!("exchange.v1");
    }
}
