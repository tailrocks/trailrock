#![forbid(unsafe_code)]
//! Propagation layers of trailrock: the operation in the OpenTelemetry `Context` (P2) and
//! the transport adapters that carry it. OpenTelemetry is the propagation library only:
//! there is no SDK and no exporter.

#[cfg(feature = "axum")]
pub mod edge;
#[cfg(feature = "egress")]
pub mod egress;
#[cfg(feature = "juniper")]
pub mod graphql;
#[cfg(feature = "tonic")]
pub mod grpc;
pub mod operation;
#[cfg(feature = "tokio")]
pub mod task;

#[cfg(feature = "egress")]
pub use egress::{EgressLayer, EgressService, strip_ca_baggage_headers};
pub use operation::{
    OperationContext, actor_hint, current_operation, operation_in, with_operation,
};
#[cfg(feature = "tokio")]
pub use task::spawn_in_context;
