// SPDX-License-Identifier: AGPL-3.0-or-later
//! REST for the admin services, derived from the `google.api.http` annotations in the protos.
//!
//! Theory of operation: the route table is built at start from the compiled descriptor set, so a
//! method's URL, verb and body mapping are exactly what the proto (and the generated OpenAPI)
//! says; there is no second, hand-written list of paths. Each route becomes one axum route that
//! the node mounts for its gRPC method (`with_http_route`), so the node's authentication layer
//! applies the method's declared access before the handler runs. A request's path variables and
//! query parameters are written into a dynamic message with the JSON body (proto3 JSON), the
//! message is re-encoded and handed to the same service implementation gRPC uses, and the reply is
//! rendered back as JSON. Errors are `{code, message}` with the HTTP status of the gRPC code.
//! Methods without a handler here are not routed.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use axum::body::Bytes;
use axum::http::{Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use plexspaces_grpc_middleware::jwt::JwtClaims;
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MethodDescriptor, ReflectMessage, Value,
};
use tonic::{Code, Request, Status};
use tributary_proto::common::v1::ErrorReason;
use tributary_proto::fleet::v1::audit_service_server::AuditService;
use tributary_proto::fleet::v1::config_fragment_service_server::ConfigFragmentService;
use tributary_proto::fleet::v1::enrollment_token_service_server::EnrollmentTokenService;
use tributary_proto::fleet::v1::group_service_server::GroupService;
use tributary_proto::fleet::v1::job_service_server::JobService;
use tributary_proto::fleet::v1::node_service_server::NodeService;
use tributary_proto::fleet::v1::software_release_service_server::SoftwareReleaseService;
use tributary_proto::fleet::v1::usage_service_server::UsageService;
use tributary_proto::fleet::v1::{
    CancelJobRequest, CreateEnrollmentTokenRequest, CreateJobRequest, CreateSoftwareReleaseRequest,
    GetJobRequest, GetSoftwareReleaseRequest, GetUsageSummaryRequest, ListAuditEntriesRequest,
    ListJobResultsRequest, ListJobsRequest, ListNodesRequest, ListSoftwareReleasesRequest,
    ListUsageRequest, RetryJobRequest, RevokeNodeRequest,
};
use tributary_proto::fleet::v1::{
    CreateConfigFragmentRequest, CreateConfigFragmentVersionRequest, CreateGroupRequest,
    GetConfigFragmentRequest, GetConfigFragmentVersionRequest, GetGroupRequest, GetReleaseRequest,
    GetResolvedConfigRequest, ListConfigFragmentVersionsRequest, ListConfigFragmentsRequest,
    ListGroupsRequest, ListReleasesRequest, PreviewNodeConfigRequest, ReleaseActionRequest,
    UpdateGroupRequest,
};

use crate::access::{request_id_from, set_request_id, Admission, Caller, REQUEST_ID_HEADER};
use crate::admin::Admin;
use crate::apierr::{detail_of, stamp, ApiError};
use crate::mount::MAX_MESSAGE_BYTES;

type Reply = Pin<Box<dyn Future<Output = Result<Vec<u8>, Status>> + Send>>;
/// Takes the authenticated caller and the encoded request, returns the encoded response.
type Handler = Box<dyn Fn(Admin, Caller, Vec<u8>) -> Reply + Send + Sync>;

macro_rules! handler {
    ($req:ty, $method:ident) => {
        Box::new(|admin: Admin, caller: Caller, bytes: Vec<u8>| -> Reply {
            Box::pin(async move {
                let req =
                    <$req>::decode(bytes.as_slice()).map_err(|_| ApiError::invalid("body"))?;
                let mut request = Request::new(req);
                request.extensions_mut().insert(caller);
                Ok(admin.$method(request).await?.into_inner().encode_to_vec())
            })
        }) as Handler
    };
}

fn handlers() -> HashMap<String, Handler> {
    let mut m: HashMap<String, Handler> = HashMap::new();
    let p = "tributary.fleet.v1";
    let mut add = |svc: &str, method: &str, h: Handler| {
        m.insert(format!("{p}.{svc}.{method}"), h);
    };
    add(
        "NodeService",
        "ListNodes",
        handler!(ListNodesRequest, list_nodes),
    );
    add(
        "NodeService",
        "RevokeNode",
        handler!(RevokeNodeRequest, revoke_node),
    );
    add(
        "EnrollmentTokenService",
        "CreateEnrollmentToken",
        handler!(CreateEnrollmentTokenRequest, create_enrollment_token),
    );
    add(
        "SoftwareReleaseService",
        "CreateSoftwareRelease",
        handler!(CreateSoftwareReleaseRequest, create_software_release),
    );
    add(
        "SoftwareReleaseService",
        "GetSoftwareRelease",
        handler!(GetSoftwareReleaseRequest, get_software_release),
    );
    add(
        "SoftwareReleaseService",
        "ListSoftwareReleases",
        handler!(ListSoftwareReleasesRequest, list_software_releases),
    );
    add(
        "JobService",
        "CreateJob",
        handler!(CreateJobRequest, create_job),
    );
    add("JobService", "GetJob", handler!(GetJobRequest, get_job));
    add(
        "JobService",
        "CancelJob",
        handler!(CancelJobRequest, cancel_job),
    );
    add(
        "JobService",
        "ListJobs",
        handler!(ListJobsRequest, list_jobs),
    );
    add(
        "JobService",
        "RetryJob",
        handler!(RetryJobRequest, retry_job),
    );
    add(
        "JobService",
        "ListJobResults",
        handler!(ListJobResultsRequest, list_job_results),
    );
    add(
        "AuditService",
        "ListAuditEntries",
        handler!(ListAuditEntriesRequest, list_audit_entries),
    );
    add(
        "UsageService",
        "ListUsage",
        handler!(ListUsageRequest, list_usage),
    );
    add(
        "UsageService",
        "GetUsageSummary",
        handler!(GetUsageSummaryRequest, get_usage_summary),
    );
    for (svc, method, h) in group_handlers() {
        m.insert(format!("{p}.{svc}.{method}"), h);
    }
    m
}

/// Handlers of the group and config fragment services.
fn group_handlers() -> Vec<(&'static str, &'static str, Handler)> {
    vec![
        (
            "GroupService",
            "GetGroup",
            handler!(GetGroupRequest, get_group),
        ),
        (
            "GroupService",
            "ListGroups",
            handler!(ListGroupsRequest, list_groups),
        ),
        (
            "GroupService",
            "CreateGroup",
            handler!(CreateGroupRequest, create_group),
        ),
        (
            "GroupService",
            "UpdateGroup",
            handler!(UpdateGroupRequest, update_group),
        ),
        (
            "GroupService",
            "PreviewNodeConfig",
            handler!(PreviewNodeConfigRequest, preview_node_config),
        ),
        (
            "GroupService",
            "GetRelease",
            handler!(GetReleaseRequest, get_release),
        ),
        (
            "GroupService",
            "ListReleases",
            handler!(ListReleasesRequest, list_releases),
        ),
        (
            "GroupService",
            "PauseRelease",
            handler!(ReleaseActionRequest, pause_release),
        ),
        (
            "GroupService",
            "ResumeRelease",
            handler!(ReleaseActionRequest, resume_release),
        ),
        (
            "GroupService",
            "RollbackRelease",
            handler!(ReleaseActionRequest, rollback_release),
        ),
        (
            "GroupService",
            "GetResolvedConfig",
            handler!(GetResolvedConfigRequest, get_resolved_config),
        ),
        (
            "ConfigFragmentService",
            "GetConfigFragment",
            handler!(GetConfigFragmentRequest, get_config_fragment),
        ),
        (
            "ConfigFragmentService",
            "ListConfigFragments",
            handler!(ListConfigFragmentsRequest, list_config_fragments),
        ),
        (
            "ConfigFragmentService",
            "CreateConfigFragment",
            handler!(CreateConfigFragmentRequest, create_config_fragment),
        ),
        (
            "ConfigFragmentService",
            "CreateConfigFragmentVersion",
            handler!(
                CreateConfigFragmentVersionRequest,
                create_config_fragment_version
            ),
        ),
        (
            "ConfigFragmentService",
            "GetConfigFragmentVersion",
            handler!(GetConfigFragmentVersionRequest, get_config_fragment_version),
        ),
        (
            "ConfigFragmentService",
            "ListConfigFragmentVersions",
            handler!(
                ListConfigFragmentVersionsRequest,
                list_config_fragment_versions
            ),
        ),
    ]
}

/// One piece of a path template.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Piece {
    /// A fixed segment.
    Lit(String),
    /// `{field=a/*/b/*}`: consumes one segment per pattern element (`None` is `*`).
    Var(String, Vec<Option<String>>),
}

/// A parsed `google.api.http` rule.
#[derive(Debug, Clone)]
struct Template {
    pieces: Vec<Piece>,
}

fn parse_template(t: &str) -> Option<Template> {
    let t = t.strip_prefix('/')?;
    let mut pieces = Vec::new();
    let mut rest = t;
    while !rest.is_empty() {
        if let Some(inner) = rest.strip_prefix('{') {
            let (var, after) = inner.split_once('}')?;
            let (field, pattern) = var.split_once('=').unwrap_or((var, "*"));
            let pattern = pattern
                .split('/')
                .map(|s| (s != "*").then(|| s.to_owned()))
                .collect();
            pieces.push(Piece::Var(field.to_owned(), pattern));
            rest = after.strip_prefix('/').unwrap_or(after);
        } else {
            let (lit, after) = rest.split_once('/').unwrap_or((rest, ""));
            pieces.push(Piece::Lit(lit.to_owned()));
            rest = after;
        }
    }
    Some(Template { pieces })
}

impl Template {
    /// Path variables if `path` matches.
    fn matches(&self, path: &str) -> Option<Vec<(String, String)>> {
        let path = path.strip_prefix('/')?;
        let mut segs = path.split('/');
        let mut vars = Vec::new();
        for piece in &self.pieces {
            match piece {
                Piece::Lit(l) => {
                    if segs.next()? != l {
                        return None;
                    }
                }
                Piece::Var(field, pattern) => {
                    let mut parts = Vec::new();
                    for want in pattern {
                        let seg = segs.next().filter(|s| !s.is_empty())?;
                        if want.as_deref().is_some_and(|w| w != seg) {
                            return None;
                        }
                        parts.push(seg);
                    }
                    vars.push((field.clone(), parts.join("/")));
                }
            }
        }
        segs.next().is_none().then_some(vars)
    }
}

/// A routed method.
struct Route {
    http: Method,
    template: Template,
    /// `*`, a field name, or empty for no body.
    body: String,
    method: MethodDescriptor,
}

fn routes(pool: &DescriptorPool, handlers: &HashMap<String, Handler>) -> Vec<Route> {
    let http = pool
        .get_extension_by_name("google.api.http")
        .expect("google.api.http is in the descriptor set");
    let mut out = Vec::new();
    for service in pool.services() {
        for method in service.methods() {
            if !handlers.contains_key(method.full_name()) {
                continue;
            }
            let options = method.options();
            let Some(rule) = options.get_extension(&http).as_message().cloned() else {
                continue;
            };
            let text = |name: &str| {
                rule.get_field_by_name(name)
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default()
            };
            let (verb, path) = ["get", "post", "patch", "put", "delete"]
                .iter()
                .map(|v| (*v, text(v)))
                .find(|(_, p)| !p.is_empty())
                .expect("every admin method has an http verb");
            let Some(template) = parse_template(&path) else {
                continue;
            };
            out.push(Route {
                http: verb.to_uppercase().parse().expect("a valid http method"),
                template,
                body: text("body"),
                method,
            });
        }
    }
    out
}

fn http_status(code: Code, reason: ErrorReason) -> StatusCode {
    match (code, reason) {
        (_, ErrorReason::ErrorReasonTooLarge) => StatusCode::PAYLOAD_TOO_LARGE,
        (Code::Ok, _) => StatusCode::OK,
        (Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange, _) => {
            StatusCode::BAD_REQUEST
        }
        (Code::Unauthenticated, _) => StatusCode::UNAUTHORIZED,
        (Code::PermissionDenied, _) => StatusCode::FORBIDDEN,
        (Code::NotFound, _) => StatusCode::NOT_FOUND,
        (Code::AlreadyExists | Code::Aborted, _) => StatusCode::CONFLICT,
        (Code::ResourceExhausted, _) => StatusCode::TOO_MANY_REQUESTS,
        (Code::Unimplemented, _) => StatusCode::NOT_IMPLEMENTED,
        (Code::Unavailable, _) => StatusCode::SERVICE_UNAVAILABLE,
        (Code::DeadlineExceeded, _) => StatusCode::GATEWAY_TIMEOUT,
        (Code::Cancelled | Code::Unknown | Code::DataLoss | Code::Internal, _) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

/// An error response: `{code, message, requestId, details: [{reason, resource, field,
/// retryAfter}]}` with the HTTP status of the error and, for a throttled call, `Retry-After`. The
/// body is the typed error only (see `apierr`); nothing of the request is repeated.
fn error(status: Status, request_id: &str) -> Response {
    let status = stamp(status, request_id);
    let detail = detail_of(&status);
    let reason = detail
        .as_ref()
        .and_then(|d| ErrorReason::try_from(d.reason).ok())
        .unwrap_or(ErrorReason::ErrorReasonUnspecified);
    let mut body = serde_json::json!({
        "code": status.code() as i32,
        "message": status.message(),
        "requestId": request_id,
    });
    let mut retry_after = None;
    if let Some(d) = detail {
        let wait = d
            .retry_after
            .map(|w| (w.seconds.max(0) as u64, w.nanos.max(0) as u32));
        retry_after = wait.map(|(secs, nanos)| secs + u64::from(nanos > 0));
        body["details"] = serde_json::json!([{
            "reason": reason.as_str_name(),
            "resource": d.resource,
            "field": d.field,
            "retryAfter": wait.map(|(secs, nanos)| format!("{secs}.{:03}s", nanos / 1_000_000)),
        }]);
    }
    let mut response = (http_status(status.code(), reason), axum::Json(body)).into_response();
    if let Some(secs) = retry_after {
        response
            .headers_mut()
            .insert(axum::http::header::RETRY_AFTER, secs.into());
    }
    set_request_id(response.headers_mut(), request_id);
    response
}

/// Sets a query-string value on a top-level scalar field.
fn set_scalar(msg: &mut DynamicMessage, name: &str, text: &str) -> Result<(), Status> {
    // `group.name` addresses a field of a nested message.
    if let Some((head, tail)) = name.split_once('.') {
        let field = msg
            .descriptor()
            .get_field_by_name(head)
            .ok_or_else(|| ApiError::invalid("query"))?;
        return match msg.get_field_mut(&field) {
            Value::Message(inner) => set_scalar(inner, tail, text),
            Value::Bool(_)
            | Value::I32(_)
            | Value::I64(_)
            | Value::U32(_)
            | Value::U64(_)
            | Value::F32(_)
            | Value::F64(_)
            | Value::String(_)
            | Value::Bytes(_)
            | Value::EnumNumber(_)
            | Value::List(_)
            | Value::Map(_) => Err(ApiError::invalid("query").into()),
        };
    }
    let field = msg
        .descriptor()
        .get_field_by_name(name)
        .or_else(|| msg.descriptor().get_field_by_json_name(name))
        .ok_or_else(|| ApiError::invalid("query"))?;
    let bad = || Status::from(ApiError::invalid("query"));
    let value = match field.kind() {
        Kind::String => Value::String(text.to_owned()),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => Value::I32(text.parse().map_err(|_| bad())?),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => Value::I64(text.parse().map_err(|_| bad())?),
        Kind::Uint32 | Kind::Fixed32 => Value::U32(text.parse().map_err(|_| bad())?),
        Kind::Uint64 | Kind::Fixed64 => Value::U64(text.parse().map_err(|_| bad())?),
        Kind::Bool => Value::Bool(text.parse().map_err(|_| bad())?),
        // An enum is written by name, with or without the enum's prefix (`USAGE_GROUP_BY_HOUR` or
        // `HOUR`), or by number.
        Kind::Enum(e) => {
            let prefix = e
                .get_value(0)
                .and_then(|zero| zero.name().strip_suffix("UNSPECIFIED").map(str::to_owned))
                .unwrap_or_default();
            Value::EnumNumber(
                e.get_value_by_name(text)
                    .or_else(|| e.get_value_by_name(&format!("{prefix}{text}")))
                    .map(|v| v.number())
                    .or_else(|| text.parse().ok())
                    .ok_or_else(bad)?,
            )
        }
        Kind::Double | Kind::Float | Kind::Bytes => return Err(bad()),
        Kind::Message(desc) if desc.full_name() == "google.protobuf.FieldMask" => {
            let mut mask = DynamicMessage::new(desc);
            let paths = text
                .split(',')
                .filter(|p| !p.is_empty())
                .map(|p| Value::String(snake_case(p)))
                .collect();
            mask.set_field_by_name("paths", Value::List(paths));
            Value::Message(mask)
        }
        // A timestamp is RFC 3339 text, as in proto3 JSON.
        Kind::Message(desc) if desc.full_name() == "google.protobuf.Timestamp" => {
            let json = serde_json::Value::String(text.to_owned());
            Value::Message(DynamicMessage::deserialize(desc, json).map_err(|_| bad())?)
        }
        Kind::Message(_) => return Err(bad()),
    };
    // A repeated field is given by repeating the parameter.
    if field.is_list() {
        if let Value::List(items) = msg.get_field_mut(&field) {
            items.push(value);
        }
    } else {
        msg.set_field(&field, value);
    }
    Ok(())
}

/// `displayName` to `display_name`: a field mask is written in JSON names, stored in proto names.
fn snake_case(path: &str) -> String {
    let mut out = String::with_capacity(path.len() + 4);
    for c in path.chars() {
        if c.is_ascii_uppercase() {
            out.push('_');
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

fn query_pairs(uri: &Uri) -> Vec<(String, String)> {
    uri.query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect()
        })
        .unwrap_or_default()
}

struct Shared {
    admin: Admin,
    admission: Admission,
    handlers: HashMap<String, Handler>,
    routes: Vec<Route>,
}

impl Shared {
    async fn serve(
        &self,
        route: usize,
        grpc: &str,
        uri: Uri,
        headers: &axum::http::HeaderMap,
        user: String,
        body: axum::body::Body,
    ) -> Response {
        let started = std::time::Instant::now();
        let request_id =
            request_id_from(headers.get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()));
        let caller = Caller {
            id: user,
            request_id: request_id.clone(),
        };
        let result = match self.admission.admit(grpc) {
            Err(e) => Err(Status::from(e)),
            Ok(()) => match axum::body::to_bytes(body, MAX_MESSAGE_BYTES).await {
                Err(_) => Err(ApiError::TooLarge.into()),
                Ok(bytes) => self.dispatch(route, uri, caller, bytes).await,
            },
        };
        let response = match result {
            Ok(json) => {
                let mut ok = (StatusCode::OK, axum::Json(json)).into_response();
                set_request_id(ok.headers_mut(), &request_id);
                ok
            }
            Err(status) => error(status, &request_id),
        };
        crate::access::observe(
            "rest",
            "rest".to_owned(),
            response.status().as_u16().to_string(),
            started,
        );
        response
    }

    async fn dispatch(
        &self,
        route: usize,
        uri: Uri,
        caller: Caller,
        body: Bytes,
    ) -> Result<serde_json::Value, Status> {
        let route = &self.routes[route];
        let vars = route
            .template
            .matches(uri.path())
            .ok_or_else(|| ApiError::not_found(uri.path()))?;
        let input = route.method.input();
        // Unknown JSON fields are refused on every public write, so a typo or a field from a newer
        // client is an error and never silently ignored (node messages ignore them instead).
        let strict = prost_reflect::DeserializeOptions::new().deny_unknown_fields(true);
        let mut message = if route.body == "*" && !body.is_empty() {
            let mut de = serde_json::Deserializer::from_slice(&body);
            DynamicMessage::deserialize_with_options(input.clone(), &mut de, &strict)
                .map_err(|_| ApiError::invalid("body"))?
        } else {
            DynamicMessage::new(input.clone())
        };
        if !route.body.is_empty() && route.body != "*" && !body.is_empty() {
            let field = input.get_field_by_name(&route.body).ok_or_else(|| {
                tracing::error!(route = route.body, "a route names an unknown body field");
                ApiError::Internal
            })?;
            let Kind::Message(desc) = field.kind() else {
                tracing::error!(route = route.body, "a body field is not a message");
                return Err(ApiError::Internal.into());
            };
            let mut de = serde_json::Deserializer::from_slice(&body);
            let sub = DynamicMessage::deserialize_with_options(desc, &mut de, &strict)
                .map_err(|_| ApiError::invalid("body"))?;
            message.set_field(&field, Value::Message(sub));
        }
        for (k, v) in &vars {
            set_scalar(&mut message, k, v)?;
        }
        if route.body != "*" {
            for (k, v) in query_pairs(&uri) {
                set_scalar(&mut message, &k, &v)?;
            }
        }
        let handler = self.handlers.get(route.method.full_name()).ok_or_else(|| {
            tracing::error!("a route has no handler");
            ApiError::Internal
        })?;
        let reply = handler(self.admin.clone(), caller, message.encode_to_vec()).await?;
        let out = DynamicMessage::decode(route.method.output(), reply.as_slice()).map_err(|e| {
            tracing::error!(error = %e, "a reply does not decode as its method's output");
            ApiError::Internal
        })?;
        serde_json::to_value(&out).map_err(|e| {
            tracing::error!(error = %e, "a reply does not render as JSON");
            Status::from(ApiError::Internal)
        })
    }
}

impl Template {
    /// The axum path of this template: a path variable `{field=a/*/b/*}` becomes one parameter
    /// per `*` (the template matcher above checks the rest).
    fn axum_path(&self) -> String {
        let mut out = String::new();
        let mut n = 0;
        for piece in &self.pieces {
            match piece {
                Piece::Lit(l) => {
                    out.push('/');
                    out.push_str(l);
                }
                Piece::Var(_, pattern) => {
                    for want in pattern {
                        out.push('/');
                        match want {
                            Some(w) => out.push_str(w),
                            None => {
                                out.push_str(&format!("{{p{n}}}"));
                                n += 1;
                            }
                        }
                    }
                }
            }
        }
        out
    }
}

/// The REST routes of the admin services: for each method with a handler, its gRPC path
/// (`/package.Service/Method`) and a router holding its one axum route. The node serves them
/// behind its authentication layer, which verifies the token, applies the access the method
/// declares and leaves the verified claims for the handler.
pub fn http_routes(admin: Admin) -> Vec<(String, Router)> {
    let pool =
        DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET).expect("descriptor set decodes");
    let handlers = handlers();
    let routes = routes(&pool, &handlers);
    let shared = Arc::new(Shared {
        admission: admin.admission(),
        admin,
        handlers,
        routes,
    });
    (0..shared.routes.len())
        .map(|i| {
            let route = &shared.routes[i];
            let grpc = format!(
                "/{}/{}",
                route.method.parent_service().full_name(),
                route.method.name()
            );
            let path = route.template.axum_path();
            let filter = match route.http {
                ref m if m == Method::GET => axum::routing::MethodFilter::GET,
                ref m if m == Method::POST => axum::routing::MethodFilter::POST,
                ref m if m == Method::PATCH => axum::routing::MethodFilter::PATCH,
                ref m if m == Method::PUT => axum::routing::MethodFilter::PUT,
                _ => axum::routing::MethodFilter::DELETE,
            };
            let shared = shared.clone();
            let method = grpc.clone();
            let handler = move |axum::Extension(claims): axum::Extension<JwtClaims>,
                                uri: Uri,
                                headers: axum::http::HeaderMap,
                                body: axum::body::Body| {
                let (shared, method) = (shared.clone(), method.clone());
                async move {
                    shared
                        .serve(i, &method, uri, &headers, claims.sub, body)
                        .await
                }
            };
            (
                grpc,
                Router::new().route(&path, axum::routing::on(filter, handler)),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use object_store::memory::InMemory;
    use tower::ServiceExt;

    use super::*;
    use crate::admin::Clock;
    use crate::{identity, Store};

    const TENANT: &str = "tenants/acme";

    #[test]
    fn templates_match_the_shapes_the_protos_use() {
        let t = parse_template("/v1/{name=tenants/*/nodes/*}/revoke").unwrap();
        assert_eq!(
            t.matches("/v1/tenants/acme/nodes/n1/revoke"),
            Some(vec![("name".into(), "tenants/acme/nodes/n1".into())])
        );
        assert_eq!(t.matches("/v1/tenants/acme/nodes/n1"), None);
        assert_eq!(t.matches("/v1/tenants/acme/groups/n1/revoke"), None);
        let t = parse_template("/v1/{parent=tenants/*}/nodes").unwrap();
        assert!(t.matches("/v1/tenants/acme/nodes").is_some());
        assert_eq!(t.matches("/v1/tenants/acme/nodes/extra"), None);
        assert_eq!(t.matches("/v1/tenants//nodes"), None);
        let t = parse_template("/v1/{group.name=tenants/*/groups/*}").unwrap();
        assert_eq!(
            t.matches("/v1/tenants/acme/groups/edge"),
            Some(vec![(
                "group.name".to_owned(),
                "tenants/acme/groups/edge".to_owned()
            )])
        );
    }

    #[test]
    fn every_handler_has_a_route_so_none_is_unreachable_over_rest() {
        let pool = DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET).unwrap();
        let h = handlers();
        let r = routes(&pool, &h);
        assert_eq!(r.len(), h.len());
    }

    struct Rest {
        app: Router,
        store: Store,
    }

    /// Every admin REST route merged as the node merges them (an overlapping pair would panic
    /// here, as it would at node start), behind a layer that attaches the claims the node's
    /// authentication layer leaves.
    fn rest() -> Rest {
        let store = Store::new(Arc::new(InMemory::new()), TENANT);
        let now = Arc::new(AtomicU64::new(1_000));
        let clock: Clock = Arc::new(move || now.load(Ordering::SeqCst));
        let app = http_routes(Admin::new(store.clone(), clock))
            .into_iter()
            .fold(Router::new(), |all, (_, r)| all.merge(r))
            .layer(axum::middleware::from_fn(
                |mut request: axum::extract::Request, next: axum::middleware::Next| async move {
                    request.extensions_mut().insert(JwtClaims {
                        sub: "u-test".into(),
                        ..Default::default()
                    });
                    next.run(request).await
                },
            ));
        Rest { app, store }
    }

    async fn call(
        app: &Router,
        method: &str,
        uri: &str,
        body: &str,
    ) -> (StatusCode, serde_json::Value) {
        let req = HttpRequest::builder().method(method).uri(uri);
        let res = app
            .clone()
            .oneshot(req.body(Body::from(body.to_owned())).unwrap())
            .await
            .unwrap();
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    #[test]
    fn templates_become_axum_paths_and_every_route_is_distinct() {
        let t = parse_template("/v1/{name=tenants/*/nodes/*}/revoke").unwrap();
        assert_eq!(t.axum_path(), "/v1/tenants/{p0}/nodes/{p1}/revoke");
        let t = parse_template("/v1/{parent=tenants/*}/nodes").unwrap();
        assert_eq!(t.axum_path(), "/v1/tenants/{p0}/nodes");
        let pool = DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET).unwrap();
        let routes = http_routes(Admin::new(
            Store::new(Arc::new(InMemory::new()), TENANT),
            Arc::new(|| 0),
        ));
        // Each route names a method that exists and declares access (the node refuses it else).
        assert_eq!(routes.len(), handlers().len());
        for (grpc, _) in &routes {
            let (service, method) = grpc.trim_start_matches('/').split_once('/').unwrap();
            assert!(pool
                .get_service_by_name(service)
                .is_some_and(|s| s.methods().any(|m| m.name() == method)));
        }
        // Merging every router must not panic (overlaps panic in axum).
        let merged = routes
            .into_iter()
            .fold(Router::new(), |all, (_, r)| all.merge(r));
        drop(merged);
    }

    #[tokio::test]
    async fn rest_and_grpc_share_the_rules_and_the_json_is_proto3_json() {
        let r = rest();
        let (s, issued) = call(
            &r.app,
            "POST",
            "/v1/tenants/acme/enrollmentTokens",
            r#"{"labels": {"role": "edge"}, "ttl": "3600s"}"#,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{issued}");
        let tok = issued["token"].as_str().unwrap();
        identity::enroll(&r.store, tok, "n1", 1_001).await.unwrap();

        let (s, nodes) = call(&r.app, "GET", "/v1/tenants/acme/nodes?pageSize=10", "").await;
        assert_eq!(s, StatusCode::OK, "{nodes}");
        assert_eq!(nodes["nodes"][0]["name"], "tenants/acme/nodes/n1");
        assert_eq!(nodes["nodes"][0]["labels"]["role"], "edge");

        let (s, revoked) = call(&r.app, "POST", "/v1/tenants/acme/nodes/n1/revoke", "{}").await;
        assert_eq!(s, StatusCode::OK, "{revoked}");
        assert_eq!(revoked["revoked"], true);
    }

    #[tokio::test]
    async fn errors_map_to_http_statuses_with_a_code_and_message() {
        let r = rest();
        let (s, e) = call(&r.app, "GET", "/v1/tenants/other/nodes", "").await;
        assert_eq!(s, StatusCode::NOT_FOUND);
        assert_eq!(e["code"], 5);
        let (s, _) = call(&r.app, "GET", "/v1/nothing", "").await;
        assert_eq!(s, StatusCode::NOT_FOUND);
        let (s, _) = call(&r.app, "GET", "/v1/tenants/acme/nodes?pageSize=abc", "").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        let (s, _) = call(&r.app, "GET", "/v1/tenants/acme/nodes?bogus=1", "").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        let (s, _) = call(
            &r.app,
            "POST",
            "/v1/tenants/acme/enrollmentTokens",
            r#"{"nope": 1}"#,
        )
        .await;
        assert_eq!(
            s,
            StatusCode::BAD_REQUEST,
            "unknown JSON fields are refused"
        );
    }

    #[tokio::test]
    async fn usage_is_queried_with_times_enums_and_a_repeated_group_by_in_the_query_string() {
        use tributary_proto::fleet::prv::{UsageDimension, UsageKind, UsageReport, UsageWindow};
        let r = rest();
        // 2024-02-29 13:00:00 UTC.
        let t0: i64 = 1_709_211_600;
        let window = |i: i64, stage: &str, events: u64| UsageWindow {
            epoch: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            window_start: Some(prost_types::Timestamp {
                seconds: t0 + i * 60,
                nanos: 0,
            }),
            window_seconds: 60,
            dimension: Some(UsageDimension {
                kind: UsageKind::UsageKindSourceReceived as i32,
                stage: stage.into(),
                reason: String::new(),
            }),
            events,
            bytes: events * 10,
        };
        let sent = prost_types::Timestamp {
            seconds: t0 + 300,
            nanos: 0,
        };
        crate::usage::ingest(
            &r.store,
            "n1",
            "edge",
            UsageReport {
                report_id: ulid::Ulid::new().to_string(),
                tenant: "acme".into(),
                node_sent_at: Some(sent),
                windows: vec![window(0, "source:a", 4), window(1, "source:b", 6)],
            },
            (t0 as u64 + 300) * 1000,
        )
        .await
        .unwrap();
        let uri =
            "/v1/tenants/acme/usage?startTime=2024-02-29T12:00:00Z&endTime=2024-02-29T15:00:00Z\
                   &groupBy=STAGE&groupBy=HOUR&filter=kind%3DSOURCE_RECEIVED&pageSize=10";
        let (s, body) = call(&r.app, "GET", uri, "").await;
        assert_eq!(s, StatusCode::OK, "{body}");
        let rows = body["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "{body}");
        assert_eq!(rows[0]["stage"], "source:a");
        assert_eq!(rows[0]["events"], "4");
        assert_eq!(rows[0]["windowStart"], "2024-02-29T13:00:00Z");
        let (s, sum) = call(
            &r.app,
            "GET",
            "/v1/tenants/acme/usageSummary?startTime=2024-02-29T12:00:00Z&endTime=2024-02-29T15:00:00Z",
            "",
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{sum}");
        assert_eq!(sum["receivedEvents"], "10");
        let (s, _) = call(
            &r.app,
            "GET",
            "/v1/tenants/acme/usage?startTime=yesterday&endTime=today",
            "",
        )
        .await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        let (s, _) = call(&r.app, "GET", "/v1/tenants/acme/usage?startTime=2024-02-29T12:00:00Z&endTime=2024-02-29T15:00:00Z&groupBy=COLOUR", "").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn a_software_release_is_sent_as_the_body_field_and_read_back() {
        let r = rest();
        let sha = "cd".repeat(32);
        let body =
            format!(r#"{{"artifactUri": "s3://b/x", "sha256": "{sha}", "signature": "AQIDBA=="}}"#);
        let (s, created) = call(
            &r.app,
            "POST",
            "/v1/tenants/acme/softwareReleases?softwareReleaseId=2.0.0",
            &body,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{created}");
        assert_eq!(created["name"], "tenants/acme/softwareReleases/2.0.0");
        let (s, got) = call(&r.app, "GET", "/v1/tenants/acme/softwareReleases/2.0.0", "").await;
        assert_eq!(s, StatusCode::OK, "{got}");
        assert_eq!(got["sha256"], sha);
        assert_eq!(got["signature"], "AQIDBA==");
        // The id is required.
        let (s, _) = call(&r.app, "POST", "/v1/tenants/acme/softwareReleases", &body).await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn a_group_is_created_then_updated_through_a_field_mask_and_a_nested_path_variable() {
        let r = rest();
        let (s, created) = call(
            &r.app,
            "POST",
            "/v1/tenants/acme/groups?groupId=edge",
            r#"{"displayName": "Edge"}"#,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{created}");
        assert_eq!(created["name"], "tenants/acme/groups/edge");
        let (s, updated) = call(
            &r.app,
            "PATCH",
            "/v1/tenants/acme/groups/edge?updateMask=displayName",
            r#"{"displayName": "Edge fleet"}"#,
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{updated}");
        assert_eq!(updated["displayName"], "Edge fleet");
        let (s, _) = call(
            &r.app,
            "PATCH",
            "/v1/tenants/acme/groups/edge?updateMask=etag",
            r#"{"displayName": "x"}"#,
        )
        .await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
    }
}
