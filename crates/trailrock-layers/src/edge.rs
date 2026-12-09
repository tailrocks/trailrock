//! Edge adapter (feature `axum`, P1): the gateway and any listener reachable from outside the
//! compose network discard inbound trace and baggage headers and mint the operation.

use axum::{
    extract::{FromRequestParts, Request},
    http::{StatusCode, request::Parts},
    middleware::Next,
    response::Response,
};
use opentelemetry::{Context, context::FutureExt};
use trailrock_core::TRACE_CARRIER_HEADERS;

use crate::operation::{OperationContext, with_operation};

/// P1: removes the inbound trace carriers ([`TRACE_CARRIER_HEADERS`]: `baggage`, `traceparent`,
/// `tracestate`, B3, Jaeger, Datadog and the other vendor headers), mints the operation and runs the rest of the stack inside its `Context`. The operation is also in the
/// request extensions, for [`Operation`]. Install it as the outermost layer with
/// `axum::middleware::from_fn(edge_operation)`. The actor is set later, from the verified
/// token. The id is never written to a response header (P8).
pub async fn edge_operation(mut request: Request, next: Next) -> Response {
    for name in TRACE_CARRIER_HEADERS {
        request.headers_mut().remove(name);
    }
    let operation = OperationContext::mint();
    request.extensions_mut().insert(operation.clone());
    let cx = with_operation(&Context::current(), operation);
    next.run(request).with_context(cx).await
}

/// Extractor of the operation that [`edge_operation`] minted for the request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operation(pub OperationContext);

impl<S: Send + Sync> FromRequestParts<S> for Operation {
    /// The edge layer is missing from the stack: a programming error, not a client error.
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<OperationContext>()
            .cloned()
            .map(Self)
            .ok_or(StatusCode::INTERNAL_SERVER_ERROR)
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        Router,
        body::Body,
        http::{HeaderMap, HeaderName},
        middleware::from_fn,
        routing::get,
    };
    use tower::ServiceExt;
    use trailrock_core::OperationId;

    use super::*;
    use crate::operation::current_operation;

    const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    /// Answers `<operation id>|<id in the Context>|<inbound discarded headers still present>`.
    async fn handler(Operation(op): Operation, headers: HeaderMap) -> String {
        let seen = TRACE_CARRIER_HEADERS
            .iter()
            .filter(|name| headers.contains_key(**name))
            .count();
        let in_context = current_operation().map(|o| o.id);
        format!("{}|{}|{seen}", op.id, in_context.unwrap())
    }

    async fn call(headers: &[(&str, String)]) -> (OperationId, String) {
        let app = Router::new()
            .route("/", get(handler))
            .layer(from_fn(edge_operation));
        let mut request = Request::new(Body::empty());
        for (name, value) in headers {
            request.headers_mut().append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.parse().unwrap(),
            );
        }
        let response = app.oneshot(request).await.unwrap();
        assert!(
            !response
                .headers()
                .keys()
                .any(|k| k.as_str().contains("operation"))
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        let (id, rest) = body.split_once('|').unwrap();
        (id.parse().unwrap(), rest.to_owned())
    }

    #[tokio::test]
    async fn forged_baggage_is_replaced() {
        let forged = OperationId::new();
        let baggage = format!("ca.operation_id={forged},ca.actor_hint=admin,tenant=acme");
        let (id, rest) = call(&[("baggage", baggage)]).await;
        assert_ne!(id, forged);
        assert_eq!(rest, format!("{id}|0"));
    }

    #[tokio::test]
    async fn forged_traceparent_is_dropped() {
        let headers = [
            ("traceparent", TRACEPARENT.to_owned()),
            ("tracestate", "vendor=1".to_owned()),
        ];
        let (id, rest) = call(&headers).await;
        assert_eq!(rest, format!("{id}|0"));
    }

    #[tokio::test]
    async fn every_trace_carrier_is_dropped() {
        let headers: Vec<_> = TRACE_CARRIER_HEADERS
            .iter()
            .map(|name| (*name, "forged".to_owned()))
            .collect();
        assert_eq!(headers.len(), 17);
        let (id, rest) = call(&headers).await;
        assert_eq!(rest, format!("{id}|0"));
    }
}
