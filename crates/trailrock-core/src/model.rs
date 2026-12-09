//! Operation, actor, outcome, flags and event delivery.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ids::{JobName, OperationId, OperationKind, ServiceName, SessionId, TenantId, UserId};

/// Why an operation has the `system` actor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemReason {
    /// No actor could be determined; the record is also flagged.
    Unknown,
    /// A schema or data migration.
    Migration,
    /// A cleanup task.
    Janitor,
}

/// Who did it, always from the verified token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Actor {
    /// A signed-in user.
    User {
        /// The user.
        user_id: UserId,
        /// The user's session.
        session_id: SessionId,
    },
    /// A service account.
    ServiceAccount {
        /// The service.
        service: ServiceName,
        /// The key that authenticated the call.
        key_id: String,
    },
    /// A job run.
    Job {
        /// The job.
        job: JobName,
        /// The run.
        run_id: Uuid,
    },
    /// The system itself.
    System {
        /// Why the system acted.
        reason: SystemReason,
    },
}

/// The kind of an [`Actor`], as stored in the stamp context.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorKind {
    /// See [`Actor::User`].
    User,
    /// See [`Actor::ServiceAccount`].
    ServiceAccount,
    /// See [`Actor::Job`].
    Job,
    /// See [`Actor::System`].
    System,
}

impl Actor {
    /// The kind of this actor.
    pub fn kind(&self) -> ActorKind {
        match self {
            Self::User { .. } => ActorKind::User,
            Self::ServiceAccount { .. } => ActorKind::ServiceAccount,
            Self::Job { .. } => ActorKind::Job,
            Self::System { .. } => ActorKind::System,
        }
    }
}

/// One unit of intent: a request, a job run or an agent turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Operation {
    /// The operation id.
    pub id: OperationId,
    /// The parent of a nested operation.
    pub parent: Option<OperationId>,
    /// The kind of operation.
    pub kind: OperationKind,
    /// Who did it.
    pub actor: Actor,
    /// The tenant, when there is one.
    pub tenant: Option<TenantId>,
    /// The request id, when there is one.
    pub request_id: Option<Uuid>,
    /// The correlation id a client sees.
    pub correlation_id: Option<String>,
    /// When the operation started.
    pub started_date: DateTime<Utc>,
}

/// How an operation ended. The finish is a separate append-only record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// It worked.
    Succeeded,
    /// It failed.
    Failed,
    /// It was refused.
    Denied,
    /// The outcome was not recorded.
    Unknown,
}

/// A flag on a record that says why its attribution is weaker than usual.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Flag {
    /// Set by the stamp: no operation context arrived.
    Unattributed,
    /// Set by the stamp or the writer: baggage and token name different actors.
    ActorMismatch,
    /// Set by the stamp: baggage came from an untrusted peer and was dropped.
    UntrustedContext,
    /// Set by the sink: a row change has no stamp.
    StampMissing,
    /// Set by the sink: the session belongs to another actor.
    ForeignSession,
    /// Set by ingest: the actor was claimed, not verified.
    ActorClaimed,
    /// Set by the sink or reconciliation: capture missed changes.
    CaptureGap,
    /// Set by reconciliation: the record was rebuilt.
    Reconciled,
    /// Set by the sink: the record is a snapshot.
    Snapshot,
}

/// How an event reaches the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    /// Written in the action's transaction; must not be lost.
    Transactional,
    /// Sent over the network; may be lost.
    BestEffort,
}

/// A semantic audit event.
pub trait AuditEvent {
    /// The action type.
    const ACTION: &'static str;
    /// How the event is delivered.
    const DELIVERY: Delivery;
}
