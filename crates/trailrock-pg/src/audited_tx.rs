//! A transaction that carries its operation, on a `deadpool-postgres` connection (plan 10, 5.1).

use std::ops::{Deref, DerefMut};

use deadpool_postgres::{Client, Transaction};
use serde::Serialize;
use trailrock_core::{
    AuditEvent, OperationId, SessionId, StampContext, TenantId, Transactional, UserId,
};
use uuid::Uuid;

/// The two settings, local to the transaction (`is_local = true`), so a pooled connection never
/// leaks them to its next user. The stamp trigger reads them at the first write.
const SET_CONTEXT: &str = "SELECT set_config('trailrock.operation_id', $1, true), \
                                  set_config('trailrock.ctx', $2, true)";

const INSERT_EVENT: &str = "INSERT INTO trailrock.event_outbox
        (tenant_id, investigation_id, action_type, target_type, target_id, target_descriptor,
         actor_user_id, actor_name, actor_organization, actor_jurisdiction, actor_role_at_action,
         session_id, tenant_admin_override, reason, severity, payload_text)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
            $15::text::trailrock.audit_severity, $16)";

#[derive(Debug, thiserror::Error)]
pub enum AuditedTxError {
    #[error("postgres")]
    Postgres(#[from] tokio_postgres::Error),
    #[error("a value could not be written as JSON")]
    Json(#[from] serde_json::Error),
}

/// `trailrock.audit_severity`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Info,
    Notice,
    Warning,
    Critical,
}

impl Severity {
    fn as_sql(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Notice => "notice",
            Self::Warning => "warning",
            Self::Critical => "critical",
        }
    }
}

/// The columns of an outbox row that the event type does not decide (`action_type` and the
/// payload come from the event).
#[derive(Clone, Debug)]
pub struct EventFields<'a> {
    pub tenant_id: TenantId,
    pub investigation_id: Option<Uuid>,
    pub target_type: &'a str,
    pub target_id: &'a str,
    pub target_descriptor: &'a str,
    pub actor_user_id: Option<UserId>,
    pub actor_name: &'a str,
    pub actor_organization: &'a str,
    pub actor_jurisdiction: Option<&'a str>,
    pub actor_role_at_action: &'a str,
    pub session_id: Option<SessionId>,
    pub tenant_admin_override: bool,
    pub reason: Option<&'a str>,
    pub severity: Severity,
}

/// A database transaction whose first statements set the operation, so the stamp trigger
/// attributes every write in it. It rolls back when dropped without [`commit`](Self::commit).
///
/// Queries go through [`Deref`] to the `deadpool-postgres` transaction.
pub struct AuditedTransaction<'a> {
    tx: Transaction<'a>,
}

impl<'a> AuditedTransaction<'a> {
    /// Sends `BEGIN`, then one statement that sets `trailrock.operation_id` and `trailrock.ctx`
    /// for this transaction only.
    pub async fn begin(
        client: &'a mut Client,
        operation: OperationId,
        ctx: &StampContext,
    ) -> Result<Self, AuditedTxError> {
        let ctx = serde_json::to_string(ctx)?;
        let tx = client.transaction().await?;
        let statement = tx.prepare_cached(SET_CONTEXT).await?;
        tx.query_one(&statement, &[&operation.as_uuid().to_string(), &ctx])
            .await?;
        Ok(Self { tx })
    }

    /// Writes `event` to `trailrock.event_outbox` in this transaction, so a rollback leaves no
    /// event and a commit cannot lose it (K3). Only [`Transactional`] events type-check.
    pub async fn event<E>(&self, event: &E, fields: &EventFields<'_>) -> Result<(), AuditedTxError>
    where
        E: AuditEvent<Mode = Transactional> + Serialize,
    {
        let payload = serde_json::to_string(event)?;
        let statement = self.tx.prepare_cached(INSERT_EVENT).await?;
        self.tx
            .execute(
                &statement,
                &[
                    &fields.tenant_id.0,
                    &fields.investigation_id,
                    &E::ACTION,
                    &fields.target_type,
                    &fields.target_id,
                    &fields.target_descriptor,
                    &fields.actor_user_id.map(|id| id.0),
                    &fields.actor_name,
                    &fields.actor_organization,
                    &fields.actor_jurisdiction,
                    &fields.actor_role_at_action,
                    &fields.session_id.map(|id| id.0),
                    &fields.tenant_admin_override,
                    &fields.reason,
                    &fields.severity.as_sql(),
                    &payload,
                ],
            )
            .await?;
        Ok(())
    }

    /// Commits. The deferred enforcement trigger runs here, so this is where a transaction
    /// without an operation is refused.
    pub async fn commit(self) -> Result<(), tokio_postgres::Error> {
        self.tx.commit().await
    }

    /// Rolls back.
    pub async fn rollback(self) -> Result<(), tokio_postgres::Error> {
        self.tx.rollback().await
    }
}

impl<'a> Deref for AuditedTransaction<'a> {
    type Target = Transaction<'a>;

    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

impl DerefMut for AuditedTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.tx
    }
}
