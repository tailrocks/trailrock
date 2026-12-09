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
    Actor, Flag, Listener, OperationBaggage, OperationId, PeerInfo, TrustPolicy, parse_baggage,
    strip_ca_baggage,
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
    /// P3 to P5: continues the operation of a trusted peer, else mints one.
    fn resolve(&self, headers: &HeaderMap) -> OperationContext {
        let actor = (self.actor)(headers);
        let peer = PeerInfo {
            listener: self.listener,
            service_key: headers
                .get(SERVICE_KEY_HEADER)
                .and_then(|value| value.to_str().ok()),
        };
        let trusted = self.trust.trusts(&peer);

        let carried = match baggage_header(headers) {
            Some(header) => parse_baggage(&header),
            None => Ok(OperationBaggage::default()),
        };
        let sent_ca = !matches!(&carried, Ok(b) if *b == OperationBaggage::default());

        let mut flags = Vec::new();
        let (id, parent, hint) = match carried {
            Ok(OperationBaggage {
                operation_id: Some(id),
                parent_operation_id,
                actor_hint: hint,
            }) if trusted => (id, parent_operation_id, hint),
            _ => {
                if sent_ca && !trusted {
                    flags.push(Flag::UntrustedContext);
                }
                (OperationId::new(), None, None)
            }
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
/// [`TrustPolicy`] trusts the peer (P3). Otherwise it discards the baggage, mints an operation
/// and flags an untrusted one with `untrusted_context`. It mints one when there is no
/// baggage (P4). The actor is the one of the verified token; a different `ca.actor_hint`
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
        let operation = self.config.resolve(request.headers());
        request.extensions_mut().insert(operation.clone());
        let cx = with_operation(&Context::current(), operation);
        self.inner.call(request).with_context(cx)
    }
}

/// Client layer. It sets the `baggage` header of an outbound call from the current operation
/// (P2). It replaces any `ca.*` member already in the header, so a handler cannot forward a
/// forged one. A call outside an operation is left as it is.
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
    let mut members: Vec<String> = headers
        .get_all(BAGGAGE_HEADER)
        .iter()
        .filter_map(|value| strip_ca_baggage(&String::from_utf8_lossy(value.as_bytes())))
        .collect();
    members.push(operation.to_baggage());
    if let Ok(value) = HeaderValue::from_str(&members.join(",")) {
        headers.insert(BAGGAGE_HEADER, value);
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use http::{Response, header::HeaderName};
    use tower::{ServiceExt, service_fn};
    use trailrock_core::{SessionId, UserId};

    use super::*;

    const KEY: &str = "internal-key";

    struct KeyPolicy;

    impl TrustPolicy for KeyPolicy {
        fn trusts(&self, peer: &PeerInfo<'_>) -> bool {
            peer.listener == Listener::Internal && peer.service_key == Some(KEY)
        }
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
    /// its `Context`, which must equal the one in the request extensions.
    async fn serve(headers: &[(&str, String)], token_actor: Option<Actor>) -> OperationContext {
        let layer = OperationLayer::new(Listener::Internal, KeyPolicy, move |_: &HeaderMap| {
            token_actor.clone()
        });
        let handler = service_fn(|request: Request<()>| async move {
            let request = tonic::Request::from_http(request);
            let from_request = request_operation(&request).cloned();
            Ok::<_, Infallible>(Response::new((current_operation(), from_request)))
        });
        let mut request = Request::new(());
        for (name, value) in headers {
            request.headers_mut().append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        let (seen, from_request) = layer
            .layer(handler)
            .oneshot(request)
            .await
            .unwrap()
            .into_body();
        assert_eq!(seen, from_request);
        seen.expect("the handler runs inside an operation")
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
}
