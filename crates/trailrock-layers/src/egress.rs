//! Egress filter (feature `egress`, P9): a call that leaves the platform carries no `ca.*`
//! baggage. Other baggage members pass.

use std::task::{Context, Poll};

use http::{HeaderMap, HeaderValue, Request};
use tower::{Layer, Service};
use trailrock_core::strip_ca_baggage;

const BAGGAGE: &str = "baggage";

/// P9: removes every `ca.*` member from every `baggage` header line. A line with no other
/// member is dropped. A line that is not valid text is dropped too, as `ca.*` members cannot be
/// told apart in it. Other members keep their order, one line each.
pub fn strip_ca_baggage_headers(headers: &mut HeaderMap) {
    if !headers.contains_key(BAGGAGE) {
        return;
    }
    let kept: Vec<HeaderValue> = headers
        .get_all(BAGGAGE)
        .iter()
        .filter_map(|line| line.to_str().ok())
        .filter_map(strip_ca_baggage)
        .filter_map(|line| HeaderValue::from_str(&line).ok())
        .collect();
    headers.remove(BAGGAGE);
    for line in kept {
        headers.append(BAGGAGE, line);
    }
}

/// Layer for a client that calls a third party (a model provider, any outside HTTP API). It
/// strips the `ca.*` members of the `baggage` header (P9). Put it outside every layer that
/// can add baggage, so it sees the final headers. It never adds a header.
#[derive(Clone, Copy, Debug, Default)]
pub struct EgressLayer;

impl<S> Layer<S> for EgressLayer {
    type Service = EgressService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        EgressService { inner }
    }
}

/// The service made by [`EgressLayer`].
#[derive(Clone, Debug)]
pub struct EgressService<S> {
    inner: S,
}

impl<S, B> Service<Request<B>> for EgressService<S>
where
    S: Service<Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<B>) -> Self::Future {
        strip_ca_baggage_headers(request.headers_mut());
        self.inner.call(request)
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use http::Response;
    use tower::{ServiceExt, service_fn};
    use trailrock_core::OperationId;

    use super::*;

    fn lines(headers: &HeaderMap) -> Vec<&str> {
        headers
            .get_all("baggage")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect()
    }

    fn headers(baggage: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for line in baggage {
            headers.append("baggage", HeaderValue::from_str(line).unwrap());
        }
        headers.insert("traceparent", HeaderValue::from_static("00-a-b-01"));
        headers
    }

    #[test]
    fn every_baggage_line_is_stripped() {
        let id = OperationId::new();
        let first = format!("tenant=acme,ca.operation_id={id}");
        let second = format!("CA.actor_hint=x,k=v;prop=1,ca.parent_operation_id={id}");
        let mut map = headers(&[&first, &second]);
        strip_ca_baggage_headers(&mut map);
        assert_eq!(lines(&map), ["tenant=acme", "k=v;prop=1"]);
        // Not touched: other headers.
        assert!(map.contains_key("traceparent"));

        // Lines with only ca.* members, in any line, leave no header.
        let mut map = headers(&[&format!("ca.operation_id={id}"), "ca.actor_hint=x"]);
        strip_ca_baggage_headers(&mut map);
        assert!(!map.contains_key("baggage"));

        // The second line is the only one that carries a ca.* member.
        let mut map = headers(&["a=b", &format!("c=d,ca.operation_id={id}")]);
        strip_ca_baggage_headers(&mut map);
        assert_eq!(lines(&map), ["a=b", "c=d"]);

        // A line that is not text is dropped.
        let mut map = headers(&["a=b"]);
        map.append("baggage", HeaderValue::from_bytes(b"ca.x=\xff").unwrap());
        strip_ca_baggage_headers(&mut map);
        assert_eq!(lines(&map), ["a=b"]);

        // Idempotent, and a no-op without baggage.
        strip_ca_baggage_headers(&mut map);
        assert_eq!(lines(&map), ["a=b"]);
        let mut map = HeaderMap::new();
        strip_ca_baggage_headers(&mut map);
        assert!(map.is_empty());
    }

    #[tokio::test]
    async fn egress_layer_strips_before_the_inner_service() {
        let id = OperationId::new();
        let service = EgressLayer.layer(service_fn(|request: Request<()>| async move {
            Ok::<_, Infallible>(Response::new(request.into_parts().0.headers))
        }));
        let mut request = Request::new(());
        *request.headers_mut() = headers(&[
            &format!("ca.operation_id={id},tenant=acme"),
            "ca.actor_hint=x",
        ]);
        let seen = service.oneshot(request).await.unwrap().into_body();
        assert_eq!(lines(&seen), ["tenant=acme"]);
    }
}
