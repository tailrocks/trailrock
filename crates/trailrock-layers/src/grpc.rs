//! gRPC adapters (feature `tonic`): the server layer that continues or mints the operation
//! (P3 to P6) and the client layer that carries it to the next service (P2, P7).
//!
//! Both are `tower` layers, so they wrap a `tonic` server (`Server::builder().layer(..)`) or a
//! client channel. The server layer runs the handler inside the operation's `Context`, so
//! `current_operation()` works in the handler and in tasks started by `spawn_in_context`.

use std::{
    borrow::Cow,
    sync::Arc,
    task::{Context as TaskContext, Poll},
};

use http::{HeaderMap, HeaderValue, Request};
use opentelemetry::{
    Context,
    context::{FutureExt, WithContext},
};
use tower::{Layer, Service};
use trailrock_core::{
    Actor, Flag, Listener, MAX_BAGGAGE_LEN, OperationBaggage, OperationId, PeerInfo,
    TRACE_CARRIER_HEADERS, TrustPolicy, has_ca_baggage, parse_baggage, strip_ca_baggage,
};

use crate::operation::{OperationContext, actor_hint, current_operation, with_operation};

/// The header that carries the service identity of the calling service (P3).
pub const SERVICE_KEY_HEADER: &str = "x-ca-service-key";
const BAGGAGE_HEADER: &str = "baggage";

/// Finds the actor of the verified token in the request headers (P5). The service supplies it.
type ActorResolver = dyn Fn(&HeaderMap) -> Option<Actor> + Send + Sync;

struct Config {
    listener: Listener,
    trust: Box<dyn TrustPolicy + Send + Sync>,
    actor: Box<ActorResolver>,
}

impl Config {
    /// P3 to P5: continues the operation of a trusted peer, else mints one. Removes the
    /// service key from `headers` once the trust decision is made. From an untrusted peer it
    /// also removes every trace carrier, so the handler cannot read or forward them.
    fn resolve(&self, headers: &mut HeaderMap) -> OperationContext {
        let actor = (self.actor)(headers);
        let trusted = self.trusts(headers);
        headers.remove(SERVICE_KEY_HEADER);

        let mut flags = Vec::new();
        let mut carried = None;
        if baggage_len(headers) > MAX_BAGGAGE_LEN {
            // Treated as absent, whoever sent it, and never parsed.
            headers.remove(BAGGAGE_HEADER);
            flags.push(Flag::UntrustedContext);
        } else if trusted {
            carried = baggage_header(headers).and_then(|header| parse_baggage(&header).ok());
        } else if headers
            .get_all(BAGGAGE_HEADER)
            .iter()
            .any(|line| has_ca_baggage(&String::from_utf8_lossy(line.as_bytes())))
        {
            flags.push(Flag::UntrustedContext);
        }
        if !trusted {
            for name in TRACE_CARRIER_HEADERS {
                headers.remove(name);
            }
        }

        static MINTED: std::sync::OnceLock<OperationId> = std::sync::OnceLock::new();
        let (id, parent, hint) = match carried {
            Some(OperationBaggage {
                operation_id: Some(id),
                parent_operation_id,
                actor_hint: hint,
            }) => (id, parent_operation_id, hint),
            _ => (*MINTED.get_or_init(OperationId::new), None, None),
        };
        if let (Some(hint), Some(actor)) = (&hint, &actor)
            && actor_hint(actor).as_ref() != Some(hint)
        {
            flags.push(Flag::ActorMismatch);
        }
        OperationContext {
            id,
            parent,
            actor,
            flags,
        }
    }

    /// P3. More than one `x-ca-service-key` value, or a value that is not text, is untrusted.
    fn trusts(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(SERVICE_KEY_HEADER).iter();
        let service_key = match (values.next(), values.next()) {
            (Some(value), None) => value.to_str().ok(),
            _ => None,
        };
        self.trust.trusts(&PeerInfo {
            listener: self.listener,
            service_key,
        })
    }
}

/// The size of all `baggage` header values as [`baggage_header`] joins them.
fn baggage_len(headers: &HeaderMap) -> usize {
    let (bytes, lines) = headers
        .get_all(BAGGAGE_HEADER)
        .iter()
        .fold((0usize, 0usize), |(bytes, lines), value| {
            (bytes.saturating_add(value.len()), lines + 1)
        });
    bytes.saturating_add(lines.saturating_sub(1))
}

/// All `baggage` header values as one list. A value that is not UTF-8 is decoded lossily,
/// so it can never pass the `ca.*` validation.
fn baggage_header(headers: &HeaderMap) -> Option<String> {
    let values: Vec<Cow<'_, str>> = headers
        .get_all(BAGGAGE_HEADER)
        .iter()
        .map(|value| String::from_utf8_lossy(value.as_bytes()))
        .collect();
    (!values.is_empty()).then(|| values.join(","))
}

/// The operation of a gRPC request, as set by [`OperationLayer`].
pub fn request_operation<T>(request: &tonic::Request<T>) -> Option<&OperationContext> {
    request.extensions().get::<OperationContext>()
}

/// Server layer. It continues the operation in the `baggage` header only when the
/// [`TrustPolicy`] trusts the peer (P3). Otherwise it mints an operation, flags it
/// `untrusted_context` when the peer sent `ca.*` baggage, and removes the `baggage`,
/// `traceparent`, `tracestate` and other [`TRACE_CARRIER_HEADERS`] from the request before the
/// handler runs. It checks trust before it parses. Baggage over [`MAX_BAGGAGE_LEN`] is never
/// parsed: it counts as absent and flags `untrusted_context`. More than one
/// `x-ca-service-key` value is untrusted, and the key never reaches the handler. It mints
/// an operation when there is no baggage (P4). The actor is the one of the verified token; a different `ca.actor_hint`
/// is flagged `actor_mismatch` (P5).
#[derive(Clone)]
pub struct OperationLayer {
    config: Arc<Config>,
}

impl OperationLayer {
    /// A layer for the listener `listener`. `actor` returns the actor of the verified token.
    pub fn new(
        listener: Listener,
        trust: impl TrustPolicy + Send + Sync + 'static,
        actor: impl Fn(&HeaderMap) -> Option<Actor> + Send + Sync + 'static,
    ) -> Self {
        Self {
            config: Arc::new(Config {
                listener,
                trust: Box::new(trust),
                actor: Box::new(actor),
            }),
        }
    }
}

impl<S> Layer<S> for OperationLayer {
    type Service = OperationService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        OperationService {
            inner,
            config: Arc::clone(&self.config),
        }
    }
}

/// The service made by [`OperationLayer`].
#[derive(Clone)]
pub struct OperationService<S> {
    inner: S,
    config: Arc<Config>,
}

impl<S, B> Service<Request<B>> for OperationService<S>
where
    S: Service<Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = WithContext<S::Future>;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        let operation = self.config.resolve(request.headers_mut());
        request.extensions_mut().insert(operation.clone());
        let cx = with_operation(&Context::current(), operation);
        self.inner.call(request).with_context(cx)
    }
}

/// Client layer. It sets the `baggage` header of an outbound call from the current operation
/// (P2). It replaces any `ca.*` member already in the header, so a handler cannot forward a
/// forged one. A call outside an operation is left as it is.
///
/// For platform-internal channels only: it sends the operation id and the actor hint to the
/// peer. A call that leaves the platform (a model provider, any third party) must not use
/// it, and passes through [`EgressLayer`](crate::EgressLayer), which strips every `ca.*` member.
#[derive(Clone, Copy, Debug, Default)]
pub struct ClientOperationLayer;

impl<S> Layer<S> for ClientOperationLayer {
    type Service = ClientOperationService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ClientOperationService { inner }
    }
}

/// The service made by [`ClientOperationLayer`].
#[derive(Clone, Debug)]
pub struct ClientOperationService<S> {
    inner: S,
}

impl<S, B> Service<Request<B>> for ClientOperationService<S>
where
    S: Service<Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        if let Some(operation) = current_operation() {
            inject(request.headers_mut(), &operation);
        }
        self.inner.call(request)
    }
}

fn inject(headers: &mut HeaderMap, operation: &OperationContext) {
    // Oversize baggage is not forwarded: only the operation travels on.
    let mut members: Vec<String> = if baggage_len(headers) > MAX_BAGGAGE_LEN {
        Vec::new()
    } else {
        headers
            .get_all(BAGGAGE_HEADER)
            .iter()
            .filter_map(|value| strip_ca_baggage(&String::from_utf8_lossy(value.as_bytes())))
            .collect()
    };
    let own = operation.to_baggage();
    members.push(own.clone());
    // Whatever is already there goes first, so a value that cannot be set never leaves a
    // forged `ca.*` member behind.
    headers.remove(BAGGAGE_HEADER);
    let value = HeaderValue::from_str(&members.join(","))
        .ok()
        .filter(|value| value.len() <= MAX_BAGGAGE_LEN)
        .or_else(|| HeaderValue::from_str(&own).ok());
    if let Some(value) = value {
        headers.insert(BAGGAGE_HEADER, value);
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use http::{Response, header::HeaderName};
    use tower::{ServiceExt, service_fn};
    use trailrock_core::{SessionId, SharedKeyPolicy, UserId};

    use super::*;

    const KEY: &str = "internal-key";

    fn key_policy() -> SharedKeyPolicy {
        SharedKeyPolicy::new().with_key(Listener::Internal, KEY)
    }

    fn user(id: UserId) -> Actor {
        Actor::User {
            user_id: id,
            session_id: SessionId(uuid::Uuid::now_v7()),
        }
    }

    fn new_user() -> UserId {
        UserId(uuid::Uuid::now_v7())
    }

    /// Calls a handler behind the server layer and returns the operation the handler saw in
    /// its `Context`, which must equal the one in the request extensions, and the headers it
    /// saw.
    async fn serve_headers(
        headers: &[(&str, String)],
        token_actor: Option<Actor>,
    ) -> (OperationContext, HeaderMap) {
        let layer = OperationLayer::new(Listener::Internal, key_policy(), move |_: &HeaderMap| {
            token_actor.clone()
        });
        let handler = service_fn(|request: Request<()>| async move {
            let headers = request.headers().clone();
            let request = tonic::Request::from_http(request);
            let from_request = request_operation(&request).cloned();
            Ok::<_, Infallible>(Response::new((current_operation(), from_request, headers)))
        });
        let mut request = Request::new(());
        for (name, value) in headers {
            request.headers_mut().append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        let (seen, from_request, seen_headers) = layer
            .layer(handler)
            .oneshot(request)
            .await
            .unwrap()
            .into_body();
        assert_eq!(seen, from_request);
        (
            seen.expect("the handler runs inside an operation"),
            seen_headers,
        )
    }

    async fn serve(headers: &[(&str, String)], token_actor: Option<Actor>) -> OperationContext {
        serve_headers(headers, token_actor).await.0
    }

    /// Headers of a call that carries the service key of a trusted peer.
    fn trusted(baggage: Option<String>) -> Vec<(&'static str, String)> {
        let mut headers = vec![(SERVICE_KEY_HEADER, KEY.to_owned())];
        headers.extend(baggage.map(|value| (BAGGAGE_HEADER, value)));
        headers
    }

    #[tokio::test]
    async fn no_baggage_mints_an_operation() {
        let first = serve(&trusted(None), None).await;
        let second = serve(&[], None).await;
        assert_ne!(first.id, second.id);
        for op in [first, second] {
            assert_eq!(op.parent, None);
            assert!(op.flags.is_empty(), "{:?}", op.flags);
        }
    }

    #[tokio::test]
    async fn untrusted_baggage_is_discarded_and_flagged() {
        let forged = OperationContext::mint();
        let baggage = format!("{},tenant=acme", forged.child().to_baggage());
        let headers = [(BAGGAGE_HEADER, baggage)];
        // No service key.
        let op = serve(&headers, None).await;
        assert_ne!(op.id, forged.id);
        assert_eq!(op.parent, None);
        assert_eq!(op.flags, [Flag::UntrustedContext]);
        // A wrong service key.
        let wrong = [(SERVICE_KEY_HEADER, "wrong".to_owned()), headers[0].clone()];
        let op = serve(&wrong, None).await;
        assert_eq!(op.flags, [Flag::UntrustedContext]);
        // Baggage without ca.* members is no reason to flag.
        let op = serve(&[(BAGGAGE_HEADER, "tenant=acme".to_owned())], None).await;
        assert!(op.flags.is_empty());
    }

    #[tokio::test]
    async fn trusted_baggage_continues() {
        let caller = OperationContext::mint();
        let child = caller.child();
        let headers = trusted(Some(format!("tenant=acme,{}", child.to_baggage())));
        let op = serve(&headers, None).await;
        assert_eq!(op.id, child.id);
        assert_eq!(op.parent, Some(caller.id));
        assert!(op.flags.is_empty());

        // A trusted peer that sends garbage gets a fresh operation.
        let garbage = trusted(Some("ca.operation_id=x".to_owned()));
        let op = serve(&garbage, None).await;
        assert_ne!(op.id, child.id);
        assert_eq!(op.parent, None);
    }

    #[tokio::test]
    async fn child_operation_links_parent() {
        let parent = OperationContext::mint();
        let child = parent.child();
        assert_ne!(child.id, parent.id);
        assert_eq!(child.parent, Some(parent.id));

        // The client layer sets the header from the current operation and replaces a forged
        // `ca.*` member that a handler forwarded.
        let client = ClientOperationLayer.layer(service_fn(|request: Request<()>| async move {
            Ok::<_, Infallible>(Response::new(request.into_parts().0.headers))
        }));
        let mut request = Request::new(());
        request.headers_mut().insert(
            "baggage",
            HeaderValue::from_str(&format!(
                "tenant=acme,ca.operation_id={}",
                OperationId::new()
            ))
            .unwrap(),
        );
        let sent = async { client.oneshot(request).await.unwrap().into_body() }
            .with_context(with_operation(&Context::new(), child.clone()))
            .await;
        let baggage = sent.get("baggage").unwrap().to_str().unwrap().to_owned();
        assert_eq!(baggage, format!("tenant=acme,{}", child.to_baggage()));
        assert_eq!(sent.get_all("baggage").iter().count(), 1);

        // The next service continues the child and links its parent.
        let op = serve(&trusted(Some(baggage)), None).await;
        assert_eq!(op.id, child.id);
        assert_eq!(op.parent, Some(parent.id));
    }

    #[tokio::test]
    async fn actor_hint_mismatch_is_flagged_and_token_wins() {
        let (claimed, verified) = (new_user(), new_user());
        let hinted = OperationContext {
            actor: Some(user(claimed)),
            ..OperationContext::mint()
        };
        let headers = trusted(Some(hinted.to_baggage()));

        let token = user(verified);
        let op = serve(&headers, Some(token.clone())).await;
        assert_eq!(op.flags, [Flag::ActorMismatch]);
        assert_eq!(op.actor, Some(token));
        assert_eq!(op.id, hinted.id);

        let token = user(claimed);
        let op = serve(&headers, Some(token.clone())).await;
        assert!(op.flags.is_empty());
        assert_eq!(op.actor, Some(token));

        // No verified token: nothing to compare, and the hint is not adopted.
        let op = serve(&headers, None).await;
        assert!(op.flags.is_empty());
        assert_eq!(op.actor, None);
    }

    const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[tokio::test]
    async fn untrusted_peer_headers_do_not_reach_the_handler() {
        let baggage = format!("{},tenant=acme", OperationContext::mint().to_baggage());
        let mut carriers = vec![
            (BAGGAGE_HEADER, baggage),
            ("traceparent", TRACEPARENT.to_owned()),
            ("tracestate", "vendor=1".to_owned()),
            ("x-b3-traceid", "463ac35c9f6413ad".to_owned()),
            ("baggage", "second=line".to_owned()),
            ("x-other", "kept".to_owned()),
        ];
        for peer in [vec![], vec![(SERVICE_KEY_HEADER, "wrong".to_owned())]] {
            let headers: Vec<_> = peer.into_iter().chain(carriers.clone()).collect();
            let (op, seen) = serve_headers(&headers, None).await;
            assert_eq!(op.flags, [Flag::UntrustedContext]);
            for name in TRACE_CARRIER_HEADERS {
                assert!(!seen.contains_key(name), "{name}");
            }
            assert!(!seen.contains_key(SERVICE_KEY_HEADER));
            assert_eq!(seen.get("x-other").unwrap(), "kept");
        }

        // A trusted peer keeps its trace headers, and the key is removed after the decision.
        carriers.push((SERVICE_KEY_HEADER, KEY.to_owned()));
        let (op, seen) = serve_headers(&carriers, None).await;
        assert!(op.flags.is_empty());
        assert!(seen.contains_key("traceparent") && seen.contains_key("baggage"));
        assert!(!seen.contains_key(SERVICE_KEY_HEADER));
    }

    #[tokio::test]
    async fn repeated_service_key_is_untrusted() {
        let caller = OperationContext::mint();
        let baggage = (BAGGAGE_HEADER, caller.to_baggage());
        // Two copies of a valid key: no trust, and neither copy reaches the handler.
        let headers = [
            (SERVICE_KEY_HEADER, KEY.to_owned()),
            (SERVICE_KEY_HEADER, KEY.to_owned()),
            baggage.clone(),
        ];
        let (op, seen) = serve_headers(&headers, None).await;
        assert_ne!(op.id, caller.id);
        assert_eq!(op.flags, [Flag::UntrustedContext]);
        assert!(!seen.contains_key(SERVICE_KEY_HEADER) && !seen.contains_key(BAGGAGE_HEADER));
        // A valid key and a wrong one.
        let headers = [
            (SERVICE_KEY_HEADER, "wrong".to_owned()),
            (SERVICE_KEY_HEADER, KEY.to_owned()),
            baggage.clone(),
        ];
        assert_eq!(serve(&headers, None).await.flags, [Flag::UntrustedContext]);
        // One copy still works.
        let op = serve(&[(SERVICE_KEY_HEADER, KEY.to_owned()), baggage], None).await;
        assert_eq!(op.id, caller.id);
    }

    #[tokio::test]
    async fn oversize_baggage_is_absent_and_flagged() {
        let caller = OperationContext::mint();
        let own = caller.to_baggage();
        let filler = |len: usize| format!("pad={}", "a".repeat(len - 4));
        let at_limit = format!("{own},{}", filler(MAX_BAGGAGE_LEN - own.len() - 1));
        assert_eq!(at_limit.len(), MAX_BAGGAGE_LEN);
        let op = serve(&trusted(Some(at_limit.clone())), None).await;
        assert_eq!(op.id, caller.id);

        // One byte over, in one line and in two lines, from a trusted and an untrusted peer.
        let over = format!("{at_limit}a");
        let (head, tail) = at_limit.split_at(MAX_BAGGAGE_LEN / 2);
        for headers in [
            trusted(Some(over.clone())),
            vec![(BAGGAGE_HEADER, over.clone())],
            vec![
                (SERVICE_KEY_HEADER, KEY.to_owned()),
                (BAGGAGE_HEADER, head.to_owned()),
                (BAGGAGE_HEADER, format!("{tail}ab")),
            ],
        ] {
            let (op, seen) = serve_headers(&headers, None).await;
            assert_ne!(op.id, caller.id);
            assert_eq!(op.parent, None);
            assert_eq!(op.flags, [Flag::UntrustedContext]);
            assert!(!seen.contains_key(BAGGAGE_HEADER));
        }
    }

    #[tokio::test]
    async fn client_layer_does_not_forward_oversize_baggage() {
        let op = OperationContext::mint();
        let client = ClientOperationLayer.layer(service_fn(|request: Request<()>| async move {
            Ok::<_, Infallible>(Response::new(request.into_parts().0.headers))
        }));
        let mut request = Request::new(());
        let forged = format!(
            "ca.operation_id={},pad={}",
            OperationId::new(),
            "a".repeat(MAX_BAGGAGE_LEN)
        );
        request
            .headers_mut()
            .insert(BAGGAGE_HEADER, HeaderValue::from_str(&forged).unwrap());
        let sent = async { client.oneshot(request).await.unwrap().into_body() }
            .with_context(with_operation(&Context::new(), op.clone()))
            .await;
        assert_eq!(sent.get_all(BAGGAGE_HEADER).iter().count(), 1);
        assert_eq!(sent.get(BAGGAGE_HEADER).unwrap(), op.to_baggage().as_str());
    }
}
