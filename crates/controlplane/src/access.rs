// SPDX-License-Identifier: AGPL-3.0-or-later

//! Who is calling. Access (who may call which method) is declared in the protos with the
//! PlexSpaces `access` option and enforced by the node's authentication layer before a request
//! reaches a service, for gRPC and REST alike; service code never checks a role. What the layer
//! leaves us is the verified user id (`x-user-id`), which [`attach_caller`] turns into the
//! [`Caller`] every method takes (for the audit trail).

use std::time::Instant;

use axum::http::Extensions;
use http_body_util::BodyExt as _;
use tonic::Status;

/// Counts and times one admin request: `tributary_admin_requests_total{protocol,method,code}` and
/// `tributary_admin_request_duration_seconds{protocol,method}`. The labels are bounded: gRPC
/// methods are the proto's, REST requests are `method="rest"` with the HTTP status.
pub(crate) fn observe(protocol: &'static str, method: String, code: String, started: Instant) {
    metrics::counter!("tributary_admin_requests_total", "protocol" => protocol, "method" => method.clone(), "code" => code)
        .increment(1);
    metrics::histogram!("tributary_admin_request_duration_seconds", "protocol" => protocol, "method" => method)
        .record(started.elapsed().as_secs_f64());
}

/// The gRPC code of a response: from its headers when the call failed before any message
/// (trailers-only), else from the trailers that end the body.
fn grpc_code(value: &axum::http::HeaderValue) -> String {
    value
        .to_str()
        .ok()
        .and_then(|v| v.parse::<i32>().ok())
        .map_or_else(
            || "Unknown".to_owned(),
            |c| format!("{:?}", tonic::Code::from(c)),
        )
}

/// Header the node's authentication layer stamps from the verified token.
pub(crate) const USER_HEADER: &str = "x-user-id";

/// Who is calling: the verified user id of the token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Caller {
    pub(crate) id: String,
}

/// The caller attached to a request. A request that reaches a method without one did not pass
/// [`attach_caller`], which is a wiring bug, never a client error.
pub(crate) fn caller_of(ext: &Extensions) -> Result<Caller, Status> {
    ext.get::<Caller>().cloned().ok_or_else(|| {
        tracing::error!("a request reached an admin method without a verified caller");
        Status::internal("caller missing")
    })
}

/// The caller of a request that passed the node's authentication layer: its `x-user-id` header,
/// which the layer writes from the verified token and strips from client input. A request without
/// one is refused (the layer is not in front of this service).
pub(crate) fn caller_from_header(value: Option<&str>) -> Result<Caller, Status> {
    value
        .filter(|v| !v.is_empty())
        .map(|v| Caller { id: v.to_owned() })
        .ok_or_else(|| Status::unauthenticated("no verified caller"))
}

/// Wraps a gRPC service so every request carries the [`Caller`] its stamped header names (a
/// request without one is refused before the service sees it). A tonic interceptor would wrap the
/// response body type, which the node's mount does not accept; this leaves the service's types
/// alone.
#[derive(Clone)]
pub(crate) struct WithCaller<S>(pub(crate) S);

impl<S: tonic::server::NamedService> tonic::server::NamedService for WithCaller<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<axum::http::Request<tonic::body::Body>> for WithCaller<S>
where
    S: tower::Service<
            axum::http::Request<tonic::body::Body>,
            Response = axum::http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = axum::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, mut request: axum::http::Request<tonic::body::Body>) -> Self::Future {
        let (started, method) = (Instant::now(), request.uri().path().to_owned());
        let caller = caller_from_header(
            request
                .headers()
                .get(USER_HEADER)
                .and_then(|v| v.to_str().ok()),
        );
        match caller {
            Ok(caller) => {
                request.extensions_mut().insert(caller);
                let call = self.0.call(request);
                Box::pin(async move {
                    let response = call.await?;
                    if let Some(code) = response.headers().get("grpc-status") {
                        observe("grpc", method, grpc_code(code), started);
                        return Ok(response);
                    }
                    // The code arrives in the trailers that end the body.
                    let (parts, body) = response.into_parts();
                    let mut method = Some(method);
                    let body = body.map_frame(move |frame| {
                        if let Some(code) = frame.trailers_ref().and_then(|t| t.get("grpc-status"))
                        {
                            if let Some(method) = method.take() {
                                observe("grpc", method, grpc_code(code), started);
                            }
                        }
                        frame
                    });
                    Ok(axum::http::Response::from_parts(
                        parts,
                        tonic::body::Body::new(body),
                    ))
                })
            }
            Err(status) => {
                observe("grpc", method, "Unauthenticated".to_owned(), started);
                Box::pin(std::future::ready(Ok(
                    status.into_http::<tonic::body::Body>()
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_caller_is_the_stamped_user_and_nothing_else() {
        assert_eq!(caller_from_header(Some("u-1")).unwrap().id, "u-1");
        assert!(caller_from_header(None).is_err());
        assert!(caller_from_header(Some("")).is_err());
    }

    #[tokio::test]
    async fn a_service_sees_the_caller_and_a_request_without_one_never_reaches_it() {
        use tower::{Service, ServiceExt};
        use tributary_proto::fleet::v1::node_service_server::NodeServiceServer;

        use crate::admin::Admin;
        use crate::Store;
        let admin = Admin::new(
            Store::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                "tenants/acme",
            ),
            std::sync::Arc::new(|| 0),
        );
        let mut svc = WithCaller(NodeServiceServer::new(admin));
        let call = |user: Option<&str>| {
            let mut r = axum::http::Request::builder()
                .method("POST")
                .uri("/tributary.fleet.v1.NodeService/ListNodes")
                .header("content-type", "application/grpc");
            if let Some(u) = user {
                r = r.header(USER_HEADER, u);
            }
            r.body(tonic::body::Body::empty()).unwrap()
        };
        let denied = svc.ready().await.unwrap().call(call(None)).await.unwrap();
        assert_eq!(
            denied.headers().get("grpc-status").unwrap(),
            &(tonic::Code::Unauthenticated as i32).to_string()
        );
        // With a caller the request reaches the method (an empty body is an invalid request,
        // which only the service itself would say).
        let reached = svc
            .ready()
            .await
            .unwrap()
            .call(call(Some("u-1")))
            .await
            .unwrap();
        assert_ne!(
            reached
                .headers()
                .get("grpc-status")
                .map(|v| v.as_bytes().to_vec()),
            Some(
                (tonic::Code::Unauthenticated as i32)
                    .to_string()
                    .into_bytes()
            )
        );
    }
}
