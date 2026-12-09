//! W3C baggage rules: the `ca.*` keys, trust policy and the egress filter (P2, P3, P9).

use std::fmt;

use sha2::{Digest, Sha256};

use crate::ids::OperationId;

/// Baggage key of the operation id.
pub const BAGGAGE_OPERATION_ID: &str = "ca.operation_id";
/// Baggage key of the parent operation id.
pub const BAGGAGE_PARENT_OPERATION_ID: &str = "ca.parent_operation_id";
/// Baggage key of the actor hint.
pub const BAGGAGE_ACTOR_HINT: &str = "ca.actor_hint";

/// The most baggage a service reads: 8 KiB over all `baggage` header lines of a request.
/// W3C baggage allows 8192 bytes; anything larger is not parsed (P3).
pub const MAX_BAGGAGE_LEN: usize = 8 * 1024;

/// Header names that carry trace or baggage context from a caller. A listener that faces
/// callers outside the platform removes all of them (P1), and a service removes them from
/// the requests of an untrusted peer (P3). The list covers W3C Trace Context and Baggage, B3
/// (single and multi header), Jaeger, gRPC binary, Google Cloud, AWS, Sentry and Datadog.
pub const TRACE_CARRIER_HEADERS: [&str; 17] = [
    "baggage",
    "traceparent",
    "tracestate",
    "b3",
    "x-b3-traceid",
    "x-b3-spanid",
    "x-b3-parentspanid",
    "x-b3-sampled",
    "x-b3-flags",
    "uber-trace-id",
    "grpc-trace-bin",
    "x-cloud-trace-context",
    "x-amzn-trace-id",
    "sentry-trace",
    "x-datadog-trace-id",
    "x-datadog-parent-id",
    "x-datadog-sampling-priority",
];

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
    /// The header is larger than [`MAX_BAGGAGE_LEN`].
    #[error("baggage is larger than {MAX_BAGGAGE_LEN} bytes")]
    TooLarge,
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

/// True when a `baggage` header value has a `ca.*` member. Does not validate it.
pub fn has_ca_baggage(header: &str) -> bool {
    header
        .split(',')
        .any(|member| is_ca_key(split_member(member.trim()).0))
}

/// Validates the `ca.*` members of a `baggage` header value. Other members are ignored.
/// A header over [`MAX_BAGGAGE_LEN`] is rejected before it is split.
pub fn parse_baggage(header: &str) -> Result<OperationBaggage, BaggageError> {
    if header.len() > MAX_BAGGAGE_LEN {
        return Err(BaggageError::TooLarge);
    }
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

/// A [`TrustPolicy`] that trusts a peer which presents a configured service key (P3).
/// Keys are set per listener: the internal listener takes the service keys of the platform,
/// the public listener takes the gateway key. Keys are compared in constant time, and a key
/// of another listener never matches. An empty key is ignored, so it can never match.
#[derive(Clone, Default)]
pub struct SharedKeyPolicy {
    internal: Vec<[u8; 32]>,
    public: Vec<[u8; 32]>,
}

impl SharedKeyPolicy {
    /// A policy that trusts no peer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Trusts peers on `listener` that present `key`.
    #[must_use]
    pub fn with_key(mut self, listener: Listener, key: &str) -> Self {
        if !key.is_empty() {
            let digest = key_digest(key);
            match listener {
                Listener::Internal => self.internal.push(digest),
                Listener::Public => self.public.push(digest),
            }
        }
        self
    }
}

impl fmt::Debug for SharedKeyPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedKeyPolicy")
            .field("internal_keys", &self.internal.len())
            .field("public_keys", &self.public.len())
            .finish()
    }
}

impl TrustPolicy for SharedKeyPolicy {
    fn trusts(&self, peer: &PeerInfo<'_>) -> bool {
        let Some(presented) = peer.service_key.filter(|key| !key.is_empty()) else {
            return false;
        };
        let presented = key_digest(presented);
        let keys = match peer.listener {
            Listener::Internal => &self.internal,
            Listener::Public => &self.public,
        };
        // No early exit: the time does not depend on which key matches.
        keys.iter()
            .fold(false, |found, key| ct_eq(key, &presented) | found)
    }
}

/// SHA-256 of a key, so the comparison does not depend on the key length.
fn key_digest(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}

fn ct_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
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

    #[test]
    fn oversize_baggage_is_rejected_unparsed() {
        let id = OperationId::new();
        let padding = |n: usize| format!("pad={}", "a".repeat(n - 4));
        let at_limit = format!(
            "ca.operation_id={id},{}",
            padding(MAX_BAGGAGE_LEN - 16 - 36 - 1)
        );
        assert_eq!(at_limit.len(), MAX_BAGGAGE_LEN);
        assert_eq!(parse_baggage(&at_limit).unwrap().operation_id, Some(id));
        let over = format!("{at_limit}a");
        assert_eq!(parse_baggage(&over), Err(BaggageError::TooLarge));
        assert!(has_ca_baggage(&over));
        assert!(!has_ca_baggage("tenant=acme, cat=meow"));
        assert!(has_ca_baggage("a=b, CA.x=1"));
    }

    #[test]
    fn carrier_list_is_fixed() {
        assert_eq!(
            TRACE_CARRIER_HEADERS,
            [
                "baggage",
                "traceparent",
                "tracestate",
                "b3",
                "x-b3-traceid",
                "x-b3-spanid",
                "x-b3-parentspanid",
                "x-b3-sampled",
                "x-b3-flags",
                "uber-trace-id",
                "grpc-trace-bin",
                "x-cloud-trace-context",
                "x-amzn-trace-id",
                "sentry-trace",
                "x-datadog-trace-id",
                "x-datadog-parent-id",
                "x-datadog-sampling-priority",
            ]
        );
        assert!(
            TRACE_CARRIER_HEADERS
                .iter()
                .all(|name| *name == name.to_ascii_lowercase())
        );
    }

    #[test]
    fn shared_key_policy_matches_configured_keys_per_listener() {
        let policy = SharedKeyPolicy::new()
            .with_key(Listener::Internal, "svc-a")
            .with_key(Listener::Internal, "svc-b")
            .with_key(Listener::Public, "gateway")
            .with_key(Listener::Public, "");
        let trusts = |listener, service_key| {
            policy.trusts(&PeerInfo {
                listener,
                service_key,
            })
        };
        assert!(trusts(Listener::Internal, Some("svc-a")));
        assert!(trusts(Listener::Internal, Some("svc-b")));
        assert!(trusts(Listener::Public, Some("gateway")));
        // A key of the other listener, a near miss, a prefix, an extension, empty, absent.
        assert!(!trusts(Listener::Public, Some("svc-a")));
        assert!(!trusts(Listener::Internal, Some("gateway")));
        for key in ["svc-", "svc-aa", "SVC-A", "svc-a ", ""] {
            assert!(!trusts(Listener::Internal, Some(key)), "{key:?}");
        }
        assert!(!trusts(Listener::Public, Some("")));
        assert!(!trusts(Listener::Internal, None));
        assert!(!SharedKeyPolicy::new().trusts(&PeerInfo {
            listener: Listener::Internal,
            service_key: Some("svc-a"),
        }));
        assert!(!format!("{policy:?}").contains("svc-a"));
    }
}
