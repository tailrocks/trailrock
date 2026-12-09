#![forbid(unsafe_code)]
//! Core types of trailrock: operation model, stamp context, baggage rules.
//! No I/O and no async runtime.

pub mod baggage;
pub mod ctx;
pub mod ids;
pub mod model;
pub mod policy;

pub use baggage::{
    ActorHint, BAGGAGE_ACTOR_HINT, BAGGAGE_OPERATION_ID, BAGGAGE_PARENT_OPERATION_ID, BaggageError,
    Listener, MAX_BAGGAGE_LEN, OperationBaggage, PeerInfo, SharedKeyPolicy, TRACE_CARRIER_HEADERS,
    TrustPolicy, has_ca_baggage, parse_baggage, strip_ca_baggage,
};
pub use ctx::StampContext;
pub use ids::{
    IdError, JobName, OperationId, OperationKind, ServiceName, SessionId, TenantId, UserId,
};
pub use model::{
    Actor, ActorKind, AuditEvent, BestEffort, Delivery, DeliveryMode, Flag, Operation, Outcome,
    SystemReason, Transactional,
};
