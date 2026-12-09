//! W3C baggage rules: the `ca.*` keys, trust policy and the egress filter (P2, P3, P9).

use std::fmt;

use crate::ids::OperationId;

/// Baggage key of the operation id.
pub const BAGGAGE_OPERATION_ID: &str = "ca.operation_id";
/// Baggage key of the parent operation id.
pub const BAGGAGE_PARENT_OPERATION_ID: &str = "ca.parent_operation_id";
/// Baggage key of the actor hint.
pub const BAGGAGE_ACTOR_HINT: &str = "ca.actor_hint";

const MAX_VALUE_LEN: usize = 128;
const OPERATION_ID_LEN: usize = 36;

/// Error from validating `ca.*` baggage. Messages never echo input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BaggageError {
    /// A `ca.*` key that is not in the allow-list.
    #[error("unknown ca.* baggage key")]
    UnknownKey,
    /// A known key whose value is not id-shaped, or not a v7 id where one is required.
    #[error("invalid value for baggage key {key}")]
    InvalidValue {
        /// The key.
        key: &'static str,
    },
    /// A known key that appears twice.
    #[error("duplicate baggage key {key}")]
    Duplicate {
        /// The key.
        key: &'static str,
    },
}

/// An id-shaped actor hint: at most 128 characters of `[A-Za-z0-9._:-]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorHint(String);

impl ActorHint {
    /// Validates a hint.
    pub fn parse(value: &str) -> Option<Self> {
        is_id_shaped(value).then(|| Self(value.to_owned()))
    }

    /// The hint text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The validated `ca.*` members of a `baggage` header.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OperationBaggage {
    /// The caller's operation id.
    pub operation_id: Option<OperationId>,
    /// The caller's parent operation id.
    pub parent_operation_id: Option<OperationId>,
    /// The caller's claim about the actor. Correlation only, never authority.
    pub actor_hint: Option<ActorHint>,
}

fn is_id_shaped(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_VALUE_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

fn is_ca_key(key: &str) -> bool {
    key.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("ca."))
}

fn split_member(member: &str) -> (&str, &str) {
    let head = member.split(';').next().unwrap_or_default();
    let (key, value) = head.split_once('=').unwrap_or((head, ""));
    (key.trim(), value.trim())
}

fn parse_id(key: &'static str, value: &str) -> Result<OperationId, BaggageError> {
    if !is_id_shaped(value) || value.len() != OPERATION_ID_LEN {
        return Err(BaggageError::InvalidValue { key });
    }
    value
        .parse()
        .map_err(|_| BaggageError::InvalidValue { key })
}

fn set<T>(slot: &mut Option<T>, key: &'static str, value: T) -> Result<(), BaggageError> {
    match slot {
        Some(_) => Err(BaggageError::Duplicate { key }),
        None => {
            *slot = Some(value);
            Ok(())
        }
    }
}

/// Validates the `ca.*` members of a `baggage` header value. Other members are ignored.
pub fn parse_baggage(header: &str) -> Result<OperationBaggage, BaggageError> {
    let mut out = OperationBaggage::default();
    for member in header.split(',').map(str::trim) {
        let (key, value) = split_member(member);
        if !is_ca_key(key) {
            continue;
        }
        match key {
            BAGGAGE_OPERATION_ID => set(
                &mut out.operation_id,
                BAGGAGE_OPERATION_ID,
                parse_id(BAGGAGE_OPERATION_ID, value)?,
            )?,
            BAGGAGE_PARENT_OPERATION_ID => set(
                &mut out.parent_operation_id,
                BAGGAGE_PARENT_OPERATION_ID,
                parse_id(BAGGAGE_PARENT_OPERATION_ID, value)?,
            )?,
            BAGGAGE_ACTOR_HINT => set(
                &mut out.actor_hint,
                BAGGAGE_ACTOR_HINT,
                ActorHint::parse(value).ok_or(BaggageError::InvalidValue {
                    key: BAGGAGE_ACTOR_HINT,
                })?,
            )?,
            _ => return Err(BaggageError::UnknownKey),
        }
    }
    Ok(out)
}

/// P9: removes every `ca.*` member from a `baggage` header value.
/// Returns `None` when nothing else is left, so the caller drops the header.
pub fn strip_ca_baggage(header: &str) -> Option<String> {
    let kept: Vec<&str> = header
        .split(',')
        .map(str::trim)
        .filter(|member| !member.is_empty() && !is_ca_key(split_member(member).0))
        .collect();
    (!kept.is_empty()).then(|| kept.join(","))
}

/// The listener a request arrived on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listener {
    /// The internal listener, reachable only inside the compose network.
    Internal,
    /// The public listener.
    Public,
}

/// What a service knows about the peer of a request.
#[derive(Clone, Copy)]
pub struct PeerInfo<'a> {
    /// The listener the request arrived on.
    pub listener: Listener,
    /// The raw `x-ca-service-key` header value, if any.
    pub service_key: Option<&'a str>,
}

impl fmt::Debug for PeerInfo<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerInfo")
            .field("listener", &self.listener)
            .field("service_key", &self.service_key.map(|_| "<redacted>"))
            .finish()
    }
}

/// P3: decides whether baggage from a peer is continued. The application supplies the impl.
pub trait TrustPolicy {
    /// True when the peer is authenticated and its baggage may be continued.
    fn trusts(&self, peer: &PeerInfo<'_>) -> bool;
}

#[cfg(test)]
mod tests {
    use super::*;

    const V4: &str = "67e55044-10b1-426f-9247-bb680e5fe0c8";

    #[test]
    fn baggage_rejects_pii_keys() {
        let id = OperationId::new();
        let parent = OperationId::new();
        let ok = format!(
            "other=a@b.c, ca.operation_id={id};p=1,ca.parent_operation_id={parent},ca.actor_hint=user-1:x"
        );
        let parsed = parse_baggage(&ok).unwrap();
        assert_eq!(parsed.operation_id, Some(id));
        assert_eq!(parsed.parent_operation_id, Some(parent));
        assert_eq!(parsed.actor_hint.unwrap().as_str(), "user-1:x");
        assert_eq!(
            parse_baggage("other=x").unwrap(),
            OperationBaggage::default()
        );

        for header in [
            "ca.email=x",
            "ca.user_name=alice",
            "ca.user@example.com=x",
            "CA.operation_id=x",
            "ca.operation_id.extra=x",
        ] {
            assert_eq!(
                parse_baggage(header),
                Err(BaggageError::UnknownKey),
                "{header}"
            );
        }

        let long = "a".repeat(129);
        let max = "a".repeat(128);
        assert!(parse_baggage(&format!("ca.actor_hint={max}")).is_ok());
        for header in [
            "ca.actor_hint=alice@example.com".to_owned(),
            format!("ca.actor_hint={long}"),
            "ca.actor_hint=".to_owned(),
            "ca.actor_hint".to_owned(),
            "ca.actor_hint=a%40b".to_owned(),
            "ca.actor_hint=a b".to_owned(),
            format!("ca.operation_id={V4}"),
            format!("ca.parent_operation_id=urn:uuid:{id}"),
            format!("ca.operation_id={{{id}}}"),
        ] {
            assert!(
                matches!(
                    parse_baggage(&header),
                    Err(BaggageError::InvalidValue { .. })
                ),
                "{header}"
            );
        }

        assert_eq!(
            parse_baggage("ca.actor_hint=a,ca.actor_hint=b"),
            Err(BaggageError::Duplicate {
                key: BAGGAGE_ACTOR_HINT
            })
        );
    }

    #[test]
    fn egress_strips_ca_baggage() {
        let id = OperationId::new();
        let mixed =
            format!("ca.operation_id={id}, tenant=acme ,CA.actor_hint=x;p,ca.unknown,k=v;prop=1,");
        assert_eq!(
            strip_ca_baggage(&mixed).as_deref(),
            Some("tenant=acme,k=v;prop=1")
        );
        assert_eq!(strip_ca_baggage("a=b,c=d").as_deref(), Some("a=b,c=d"));
        assert_eq!(strip_ca_baggage(&format!("ca.operation_id={id}")), None);
        assert_eq!(
            strip_ca_baggage("ca.actor_hint=x , ca.parent_operation_id=y"),
            None
        );
        assert_eq!(strip_ca_baggage(""), None);
        assert_eq!(strip_ca_baggage("cat=meow").as_deref(), Some("cat=meow"));
    }
}
