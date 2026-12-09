//! The `trailrock.ctx` stamp context.

use serde::{Deserialize, Serialize};

use crate::{
    ids::{OperationId, OperationKind, ServiceName, SessionId, UserId},
    model::{ActorKind, Flag},
};

/// The JSON object a service sets as the transaction-local `trailrock.ctx`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StampContext {
    /// The parent of a nested operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_operation_id: Option<OperationId>,
    /// The kind of operation.
    pub operation_kind: OperationKind,
    /// The kind of actor.
    pub actor_kind: ActorKind,
    /// The user, for a user actor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_user_id: Option<UserId>,
    /// The session, for a user actor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_session_id: Option<SessionId>,
    /// A label for a non-user actor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_label: Option<String>,
    /// The service that opened the transaction.
    pub service: ServiceName,
    /// Flags set by the stamp.
    #[serde(default)]
    pub flags: Vec<Flag>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ctx_roundtrip() {
        let ctx = StampContext {
            parent_operation_id: Some(OperationId::new()),
            operation_kind: OperationKind("graphql_request".into()),
            actor_kind: ActorKind::User,
            actor_user_id: Some(UserId(uuid::Uuid::now_v7())),
            actor_session_id: Some(SessionId(uuid::Uuid::now_v7())),
            actor_label: Some("alice".into()),
            service: ServiceName("investigations".into()),
            flags: vec![Flag::ActorMismatch, Flag::UntrustedContext],
        };
        let json = serde_json::to_string(&ctx).unwrap();
        assert_eq!(serde_json::from_str::<StampContext>(&json).unwrap(), ctx);

        let value = serde_json::to_value(&ctx).unwrap();
        let mut keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "actor_kind",
                "actor_label",
                "actor_session_id",
                "actor_user_id",
                "flags",
                "operation_kind",
                "parent_operation_id",
                "service"
            ]
        );
        assert_eq!(value["actor_kind"], "user");
        assert_eq!(
            value["flags"],
            serde_json::json!(["actor_mismatch", "untrusted_context"])
        );

        let minimal = r#"{"operation_kind":"job_run","actor_kind":"system","service":"janitor"}"#;
        let parsed: StampContext = serde_json::from_str(minimal).unwrap();
        assert_eq!(parsed.actor_kind, ActorKind::System);
        assert!(parsed.flags.is_empty() && parsed.parent_operation_id.is_none());
    }
}
