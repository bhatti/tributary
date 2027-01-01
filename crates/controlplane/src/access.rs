// SPDX-License-Identifier: AGPL-3.0-or-later

//! Who is calling, and whether the tenant may call now. Access (who may call which method) is
//! declared in the protos with the PlexSpaces `access` option and enforced by the node's
//! authentication layer before a request reaches a service, for gRPC and REST alike; service code
//! never checks a role. What the layer leaves us is the verified user id (`x-user-id`), which
//! [`WithCaller`] turns into the [`Caller`] every method takes (for the audit trail), together
//! with the request id (the client's `x-request-id` when it is a ULID, else a new one) that the
//! logs, the audit entry, the error detail and the response header all carry. [`Admission`] is the
//! one place the tenant's request quota is applied, for gRPC and REST alike, before a method runs.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use axum::http::{Extensions, HeaderValue};
use http_body_util::BodyExt as _;
use tonic::Status;

use crate::apierr::{stamp, ApiError};
use crate::quota::Quota;

/// Counts and times one admin request: `tributary_admin_requests_total{protocol,method,code}` and
/// `tributary_admin_request_duration_seconds{protocol,method}`. The labels are bounded: gRPC
/// methods are the proto's (anything else is `unknown`), REST requests are `method="rest"` with
/// the HTTP status.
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
/// Header a client may send to name its call, and every response carries.
pub(crate) const REQUEST_ID_HEADER: &str = "x-request-id";

/// Who is calling and which request this is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Caller {
    /// The verified user id of the token.
    pub(crate) id: String,
    /// The request id: a ULID.
    pub(crate) request_id: String,
}

/// The request id of a call: the client's when it is a valid ULID, else a new one. Nothing else a
/// client sends is echoed.
pub(crate) fn request_id_from(header: Option<&str>) -> String {
    header
        .filter(|h| ulid::Ulid::from_string(h).is_ok())
        .map_or_else(|| ulid::Ulid::new().to_string(), str::to_owned)
}

/// The caller attached to a request. A request that reaches a method without one did not pass
/// [`WithCaller`], which is a wiring bug, never a client error.
pub(crate) fn caller_of(ext: &Extensions) -> Result<Caller, Status> {
    ext.get::<Caller>().cloned().ok_or_else(|| {
        tracing::error!("a request reached an admin method without a verified caller");
        ApiError::Internal.into()
    })
}

/// The caller of a request that passed the node's authentication layer: its `x-user-id` header,
/// which the layer writes from the verified token and strips from client input. A request without
/// one is refused (the layer is not in front of this service).
pub(crate) fn caller_from_header(value: Option<&str>, request_id: &str) -> Result<Caller, Status> {
    value
        .filter(|v| !v.is_empty())
        .map(|v| Caller {
            id: v.to_owned(),
            request_id: request_id.to_owned(),
        })
        .ok_or_else(|| Status::unauthenticated("no verified caller"))
}

/// The request quota of the tenant and the set of methods that may appear as a metric label.
#[derive(Clone)]
pub(crate) struct Admission {
    quota: Arc<Quota>,
    clock: crate::admin::Clock,
    methods: Arc<HashSet<String>>,
}

impl Admission {
    pub(crate) fn new(quota: Quota, clock: crate::admin::Clock, methods: HashSet<String>) -> Self {
        for m in &methods {
            metrics::counter!("tributary_admin_throttled_total", "method" => m.clone())
                .increment(0);
        }
        Self {
            quota: Arc::new(quota),
            clock,
            methods: Arc::new(methods),
        }
    }

    /// This admission with another quota (same clock and methods).
    pub(crate) fn requota(self, quota: Quota) -> Self {
        Self {
            quota: Arc::new(quota),
            ..self
        }
    }

    /// `method` (a gRPC path) if it is one of ours, else `unknown`: a client cannot mint labels.
    pub(crate) fn label(&self, method: &str) -> String {
        if self.methods.contains(method) {
            method.to_owned()
        } else {
            "unknown".to_owned()
        }
    }

    /// Takes one request from the tenant's quota, counting a refusal.
    pub(crate) fn admit(&self, method: &str) -> Result<(), ApiError> {
        self.quota.admit((self.clock)()).inspect_err(|_| {
            metrics::counter!("tributary_admin_throttled_total", "method" => self.label(method))
                .increment(1);
        })
    }
}

/// Wraps a gRPC service so every request carries the [`Caller`] its stamped header names (a
/// request without one is refused before the service sees it), is admitted by the tenant's quota,
/// and answers with its request id. A tonic interceptor would wrap the response body type, which
/// the node's mount does not accept; this leaves the service's types alone.
#[derive(Clone)]
pub(crate) struct WithCaller<S> {
    inner: S,
    admission: Admission,
}

impl<S> WithCaller<S> {
    pub(crate) fn new(inner: S, admission: Admission) -> Self {
        Self { inner, admission }
    }
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for WithCaller<S> {
    const NAME: &'static str = S::NAME;
}

/// A trailers-only error response for `status`, with the request id on it.
fn refusal(status: Status, request_id: &str) -> axum::http::Response<tonic::body::Body> {
    let mut response = stamp(status, request_id).into_http::<tonic::body::Body>();
    set_request_id(response.headers_mut(), request_id);
    response
}

pub(crate) fn set_request_id(headers: &mut axum::http::HeaderMap, request_id: &str) {
    if let Ok(value) = HeaderValue::from_str(request_id) {
        headers.insert(REQUEST_ID_HEADER, value);
    }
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
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: axum::http::Request<tonic::body::Body>) -> Self::Future {
        let started = Instant::now();
        let path = request.uri().path().to_owned();
        let method = self.admission.label(&path);
        let request_id = request_id_from(
            request
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|v| v.to_str().ok()),
        );
        let caller = caller_from_header(
            request
                .headers()
                .get(USER_HEADER)
                .and_then(|v| v.to_str().ok()),
            &request_id,
        );
        let refused = match caller {
            Err(status) => Some((status, "Unauthenticated")),
            Ok(caller) => match self.admission.admit(&path) {
                Err(e) => Some((e.into(), "ResourceExhausted")),
                Ok(()) => {
                    request.extensions_mut().insert(caller);
                    None
                }
            },
        };
        if let Some((status, code)) = refused {
            observe("grpc", method, code.to_owned(), started);
            return Box::pin(std::future::ready(Ok(refusal(status, &request_id))));
        }
        let call = self.inner.call(request);
        Box::pin(async move {
            let mut response = call.await?;
            set_request_id(response.headers_mut(), &request_id);
            if let Some(code) = response.headers().get("grpc-status") {
                observe("grpc", method, grpc_code(code), started);
                // A call that failed before any message: put the request id in its detail.
                let failed = tonic::Status::from_header_map(response.headers())
                    .filter(|s| s.code() != tonic::Code::Ok);
                if let Some(status) = failed {
                    if stamp(status, &request_id)
                        .add_header(response.headers_mut())
                        .is_err()
                    {
                        tracing::warn!("an error detail could not be written to the headers");
                    }
                }
                return Ok(response);
            }
            // The code arrives in the trailers that end the body.
            let (parts, body) = response.into_parts();
            let mut method = Some(method);
            let body = body.map_frame(move |frame| {
                if let Some(code) = frame.trailers_ref().and_then(|t| t.get("grpc-status")) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::Admin;
    use crate::Store;

    fn admin() -> Admin {
        Admin::new(
            Store::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                "tenants/acme",
            ),
            std::sync::Arc::new(|| 0),
        )
    }

    #[test]
    fn the_caller_is_the_stamped_user_and_nothing_else() {
        let id = "01JABCDEFGHJKMNPQRSTVWXYZ0";
        assert_eq!(caller_from_header(Some("u-1"), id).unwrap().id, "u-1");
        assert!(caller_from_header(None, id).is_err());
        assert!(caller_from_header(Some(""), id).is_err());
    }

    #[test]
    fn a_client_request_id_is_kept_only_when_it_is_a_ulid() {
        let id = "01JABCDEFGHJKMNPQRSTVWXYZ0";
        assert_eq!(request_id_from(Some(id)), id);
        for junk in [None, Some(""), Some("secret-token-123"), Some("<script>")] {
            let made = request_id_from(junk);
            assert!(ulid::Ulid::from_string(&made).is_ok(), "{junk:?}");
            assert_ne!(Some(made.as_str()), junk);
        }
    }

    #[tokio::test]
    async fn a_service_sees_the_caller_and_a_request_without_one_never_reaches_it() {
        use tower::{Service, ServiceExt};
        use tributary_proto::fleet::v1::node_service_server::NodeServiceServer;

        let admin = admin();
        let admission = admin.admission();
        let mut svc = WithCaller::new(NodeServiceServer::new(admin), admission);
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
        assert!(denied.headers().contains_key(REQUEST_ID_HEADER));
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
        assert!(reached.headers().contains_key(REQUEST_ID_HEADER));
    }
}
