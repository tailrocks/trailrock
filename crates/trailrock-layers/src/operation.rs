//! The operation of the current request, held in the OpenTelemetry `Context` (P2).
//! Every transport adapter reads and writes it through these accessors.

use opentelemetry::Context;
use trailrock_core::{
    Actor, ActorHint, BAGGAGE_ACTOR_HINT, BAGGAGE_OPERATION_ID, BAGGAGE_PARENT_OPERATION_ID, Flag,
    OperationId,
};

/// What a service knows about the operation it runs in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationContext {
    /// The operation id.
    pub id: OperationId,
    /// The parent of a nested operation (P7).
    pub parent: Option<OperationId>,
    /// The actor of the verified token. Never read from baggage (P5).
    pub actor: Option<Actor>,
    /// Flags for the stamp: `untrusted_context`, `actor_mismatch`.
    pub flags: Vec<Flag>,
}

impl OperationContext {
    /// A new operation with no parent, actor or flag.
    pub fn mint() -> Self {
        Self {
            id: OperationId::new(),
            parent: None,
            actor: None,
            flags: Vec::new(),
        }
    }

    /// P7: a child operation. It has its own id and names this operation as its parent. It
    /// keeps the `untrusted_context` flag, as its root came from an untrusted peer.
    pub fn child(&self) -> Self {
        Self {
            id: OperationId::new(),
            parent: Some(self.id),
            actor: self.actor.clone(),
            flags: self
                .flags
                .iter()
                .copied()
                .filter(|flag| *flag == Flag::UntrustedContext)
                .collect(),
        }
    }

    /// The value of the `baggage` header that carries this operation to the next service (P2).
    pub fn to_baggage(&self) -> String {
        let mut members = vec![format!("{BAGGAGE_OPERATION_ID}={}", self.id)];
        if let Some(parent) = self.parent {
            members.push(format!("{BAGGAGE_PARENT_OPERATION_ID}={parent}"));
        }
        if let Some(hint) = self.actor.as_ref().and_then(actor_hint) {
            members.push(format!("{BAGGAGE_ACTOR_HINT}={}", hint.as_str()));
        }
        members.join(",")
    }
}

/// The `ca.actor_hint` of an actor: an id-shaped label that never carries a name or an email.
/// A system actor has none.
pub fn actor_hint(actor: &Actor) -> Option<ActorHint> {
    let label = match actor {
        Actor::User { user_id, .. } => user_id.0.to_string(),
        Actor::ServiceAccount { service, .. } => service.0.clone(),
        Actor::Job { job, .. } => job.0.clone(),
        Actor::System { .. } => return None,
    };
    ActorHint::parse(&label)
}

/// The operation held by `cx`.
pub fn operation_in(cx: &Context) -> Option<&OperationContext> {
    cx.get::<OperationContext>()
}

/// The operation of the current `Context`.
pub fn current_operation() -> Option<OperationContext> {
    Context::map_current(|cx| operation_in(cx).cloned())
}

/// A copy of `cx` that holds `op`.
pub fn with_operation(cx: &Context, op: OperationContext) -> Context {
    cx.with_value(op)
}

#[cfg(test)]
mod tests {
    use trailrock_core::{ServiceName, SessionId, UserId, parse_baggage};

    use super::*;

    #[test]
    fn baggage_header_parses_back() {
        let parent = OperationContext::mint();
        let user = UserId(uuid::Uuid::now_v7());
        let mut child = parent.child();
        child.actor = Some(Actor::User {
            user_id: user,
            session_id: SessionId(uuid::Uuid::now_v7()),
        });
        let parsed = parse_baggage(&child.to_baggage()).unwrap();
        assert_eq!(parsed.operation_id, Some(child.id));
        assert_eq!(parsed.parent_operation_id, Some(parent.id));
        assert_eq!(
            parsed.actor_hint.unwrap().as_str(),
            user.0.to_string().as_str()
        );

        let service = OperationContext {
            actor: Some(Actor::ServiceAccount {
                service: ServiceName("panoptes".into()),
                key_id: "k1".into(),
            }),
            ..OperationContext::mint()
        };
        assert!(service.to_baggage().ends_with("ca.actor_hint=panoptes"));
        assert!(!OperationContext::mint().to_baggage().contains(','));
    }

    #[test]
    fn child_keeps_the_untrusted_flag() {
        let parent = OperationContext {
            flags: vec![Flag::UntrustedContext, Flag::ActorMismatch],
            ..OperationContext::mint()
        };
        let child = parent.child();
        assert_eq!(child.flags, [Flag::UntrustedContext]);
        assert_eq!(child.child().flags, [Flag::UntrustedContext]);
        assert!(OperationContext::mint().child().flags.is_empty());
    }

    #[test]
    fn context_holds_the_operation() {
        let op = OperationContext::mint();
        let cx = with_operation(&Context::new(), op.clone());
        assert_eq!(operation_in(&cx), Some(&op));
        assert_eq!(operation_in(&Context::new()), None);
        let guard = cx.attach();
        assert_eq!(current_operation(), Some(op));
        drop(guard);
        assert_eq!(current_operation(), None);
    }
}
