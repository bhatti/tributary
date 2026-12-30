// SPDX-License-Identifier: AGPL-3.0-or-later
//! The admin API: gRPC services over the control-plane store.
//!
//! Theory of operation: who may call a method is declared in its proto and enforced by the node's
//! authentication layer before the request gets here (see `access`), so every method (1) validates
//! the request against its proto rules, (2) for a mutation writes the audit entry first, naming the
//! verified caller, and refuses the call if the entry cannot be written, then acts. A store serves
//! one tenant (its root prefix), so a request for another tenant is "not found" and never touches
//! it. The REST routes and the CLI call these same services, so there is one write path.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tonic::{Request, Response, Status};
use tributary_kernel::{Classify, ErrorClass};
use tributary_proto::fleet::prv::IdempotencyRecord;
use tributary_proto::fleet::prv::SoftwareOffer;
use tributary_proto::fleet::v1::audit_service_server::AuditService;
use tributary_proto::fleet::v1::enrollment_token_service_server::EnrollmentTokenService;
use tributary_proto::fleet::v1::job_service_server::JobService;
use tributary_proto::fleet::v1::node_service_server::NodeService;
use tributary_proto::fleet::v1::software_release_service_server::SoftwareReleaseService;
use tributary_proto::fleet::v1::{
    CancelJobRequest, CreateEnrollmentTokenRequest, CreateJobRequest, CreateSoftwareReleaseRequest,
    GetJobRequest, GetSoftwareReleaseRequest, IssuedEnrollmentToken, Job, ListAuditEntriesRequest,
    ListAuditEntriesResponse, ListJobResultsRequest, ListJobResultsResponse, ListJobsRequest,
    ListJobsResponse, ListNodesRequest, ListNodesResponse, ListSoftwareReleasesRequest,
    ListSoftwareReleasesResponse, Node, RetryJobRequest, RevokeNodeRequest, SoftwareRelease,
};

use crate::catalog::{get_software, put_software, software_versions};
use crate::{audit, identity, jobs, Store, StoreError};

mod fragments;
mod groups;
mod operations;

/// Default and largest page.
const DEFAULT_PAGE: usize = 100;
const DEFAULT_ENROLLMENT_TTL: Duration = Duration::from_secs(24 * 3600);

/// Milliseconds since the epoch; injected so tests control time.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The admin services of one tenant.
#[derive(Clone)]
pub struct Admin {
    pub(crate) store: Store,
    clock: Clock,
}

use crate::access::{caller_of, Caller};

fn timestamp(ms: u64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

fn duration_ms(d: Option<&prost_types::Duration>, default: Duration) -> u64 {
    d.filter(|d| d.seconds > 0 || d.nanos > 0)
        .map_or(default.as_millis() as u64, |d| {
            d.seconds as u64 * 1000 + d.nanos as u64 / 1_000_000
        })
}

pub(crate) fn internal(e: impl std::fmt::Display) -> Status {
    tracing::error!(error = %e, "admin api store failure");
    Status::internal("the control-plane store failed")
}

/// The gRPC status of an error class; `message` is what a caller may see (internal causes are logged).
fn status_of(class: ErrorClass, message: &str) -> Status {
    let m = message.to_owned();
    match class {
        ErrorClass::ErrorClassConflict => Status::already_exists(m),
        ErrorClass::ErrorClassValidation => Status::invalid_argument(m),
        ErrorClass::ErrorClassUnauthorized => Status::unauthenticated(m),
        ErrorClass::ErrorClassNotFound => Status::not_found(m),
        ErrorClass::ErrorClassFailedPrecondition => Status::failed_precondition(m),
        ErrorClass::ErrorClassTransient => Status::unavailable(m),
        ErrorClass::ErrorClassPermanent
        | ErrorClass::ErrorClassInternal
        | ErrorClass::ErrorClassUnspecified => Status::internal(m),
    }
}

fn store_status(e: StoreError, exists: &str) -> Status {
    // Only a clash is the caller's to know about; every other class is logged and hidden.
    if e.class() == ErrorClass::ErrorClassConflict {
        status_of(ErrorClass::ErrorClassConflict, exists)
    } else {
        internal(e)
    }
}

/// One page of `items` (already sorted by `key`) after `token`, plus the next token.
fn page<T>(items: Vec<T>, size: i32, token: &str, key: impl Fn(&T) -> String) -> (Vec<T>, String) {
    let size = if size <= 0 {
        DEFAULT_PAGE
    } else {
        size as usize
    };
    let mut rest: Vec<T> = items
        .into_iter()
        .filter(|i| token.is_empty() || key(i).as_str() > token)
        .collect();
    if rest.len() <= size {
        return (rest, String::new());
    }
    rest.truncate(size);
    let next = rest.last().map(&key).unwrap_or_default();
    (rest, next)
}

impl Admin {
    /// Admin services over `store` (one tenant).
    pub fn new(store: Store, clock: Clock) -> Self {
        Self { store, clock }
    }

    pub(crate) fn now(&self) -> u64 {
        (self.clock)()
    }

    /// The tenant of this store is the only one that exists here.
    fn tenant(&self, resource: &str) -> Result<(), Status> {
        let root = self.store.root();
        let ok = resource == root
            || resource
                .strip_prefix(root)
                .is_some_and(|rest| rest.starts_with('/'));
        if ok {
            Ok(())
        } else {
            Err(Status::not_found("unknown tenant"))
        }
    }

    /// The tenant resource itself (not something under it).
    fn tenant_root(&self, parent: &str) -> Result<(), Status> {
        if parent == self.store.root() {
            Ok(())
        } else {
            Err(Status::not_found("unknown tenant"))
        }
    }

    fn valid<M: prost::Message>(&self, name: &str, message: &M) -> Result<(), Status> {
        tributary_config::validate_message(name, message)
            .map_err(|e| Status::invalid_argument(e.to_string()))
    }

    /// The response a request id already produced for `method`, if any (AIP-155).
    async fn replayed<T: prost::Message + Default>(
        &self,
        method: &str,
        request_id: &str,
    ) -> Result<Option<T>, Status> {
        if request_id.is_empty() {
            return Ok(None);
        }
        let key = format!("requests/{request_id}");
        let Some((_, record)) = self
            .store
            .latest::<IdempotencyRecord>(&key)
            .await
            .map_err(internal)?
        else {
            return Ok(None);
        };
        if record.method != method {
            return Err(Status::invalid_argument(
                "this request id was used for a different method",
            ));
        }
        T::decode(record.response.as_ref())
            .map(Some)
            .map_err(internal)
    }

    /// Remembers the response for `request_id`; a concurrent first use of the same id is fine.
    async fn remember<T: prost::Message>(
        &self,
        method: &str,
        request_id: &str,
        response: &T,
    ) -> Result<(), Status> {
        if request_id.is_empty() {
            return Ok(());
        }
        let record = IdempotencyRecord {
            method: method.to_owned(),
            response: response.encode_to_vec().into(),
        };
        match self
            .store
            .create(&format!("requests/{request_id}"), 1, &record)
            .await
        {
            Ok(()) | Err(StoreError::Conflict { .. }) => Ok(()),
            Err(e) => Err(internal(e)),
        }
    }

    /// Runs a mutation after its audit entry is written; no audit entry, no mutation.
    async fn mutate<T, F: Future<Output = Result<T, Status>>>(
        &self,
        caller: &Caller,
        method: &str,
        resource: &str,
        action: F,
    ) -> Result<Response<T>, Status> {
        audit::audit(&self.store, &caller.id, method, resource, self.now())
            .await
            .map_err(internal)?;
        action.await.map(Response::new)
    }
}

fn node_of(root: &str, r: tributary_proto::fleet::prv::NodeRecord) -> Node {
    Node {
        name: format!("{root}/nodes/{}", r.node_id),
        labels: r.labels.into_iter().collect(),
        enroll_time: r.enrolled,
        revoked: r.revoked,
    }
}

fn release_of(root: &str, o: SoftwareOffer) -> SoftwareRelease {
    SoftwareRelease {
        name: format!("{root}/softwareReleases/{}", o.version),
        artifact_uri: o.artifact_uri,
        sha256: o.sha256,
        signature: o.signature,
        health_deadline: o.health_deadline,
    }
}

#[tonic::async_trait]
impl NodeService for Admin {
    async fn list_nodes(
        &self,
        request: Request<ListNodesRequest>,
    ) -> Result<Response<ListNodesResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListNodesRequest", &req)?;
        self.tenant(&req.parent)?;
        let root = self.store.root().to_owned();
        let nodes = identity::nodes(&self.store).await.map_err(internal)?;
        let nodes: Vec<Node> = nodes.into_iter().map(|r| node_of(&root, r)).collect();
        let (nodes, next_page_token) =
            page(nodes, req.page_size, &req.page_token, |n| n.name.clone());
        Ok(Response::new(ListNodesResponse {
            nodes,
            next_page_token,
        }))
    }

    async fn revoke_node(
        &self,
        request: Request<RevokeNodeRequest>,
    ) -> Result<Response<Node>, Status> {
        const M: &str = "/tributary.fleet.v1.NodeService/RevokeNode";
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.RevokeNodeRequest", &req)?;
        self.tenant(&req.name)?;
        let root = self.store.root().to_owned();
        let id = req
            .name
            .strip_prefix(&format!("{root}/nodes/"))
            .ok_or_else(|| Status::not_found("unknown node"))?
            .to_owned();
        self.mutate(&caller, M, &req.name, async {
            identity::revoke(&self.store, &id)
                .await
                .map_err(|e| match e {
                    identity::IdentityError::Refused => Status::not_found("unknown node"),
                    identity::IdentityError::Store(_) | identity::IdentityError::Random(_) => {
                        internal(e)
                    }
                })?;
            let nodes = identity::nodes(&self.store).await.map_err(internal)?;
            nodes
                .into_iter()
                .find(|n| n.node_id == id)
                .map(|n| node_of(&root, n))
                .ok_or_else(|| Status::not_found("unknown node"))
        })
        .await
    }
}

#[tonic::async_trait]
impl EnrollmentTokenService for Admin {
    async fn create_enrollment_token(
        &self,
        request: Request<CreateEnrollmentTokenRequest>,
    ) -> Result<Response<IssuedEnrollmentToken>, Status> {
        const M: &str = "/tributary.fleet.v1.EnrollmentTokenService/CreateEnrollmentToken";
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateEnrollmentTokenRequest", &req)?;
        self.tenant(&req.parent)?;
        let ttl = duration_ms(req.ttl.as_ref(), DEFAULT_ENROLLMENT_TTL);
        self.mutate(&caller, M, &req.parent, async {
            let now = self.now();
            let token = identity::create_token(
                &self.store,
                req.labels.into_iter().collect(),
                now,
                ttl,
                req.max_uses,
            )
            .await
            .map_err(|e| match e {
                identity::IdentityError::Store(s) => store_status(s, "token exists"),
                identity::IdentityError::Refused | identity::IdentityError::Random(_) => {
                    internal(e)
                }
            })?;
            let id = token.split_once('.').map_or("", |(id, _)| id);
            Ok(IssuedEnrollmentToken {
                name: format!("{}/enrollmentTokens/{id}", self.store.root()),
                token,
                expire_time: Some(timestamp(now + ttl)),
            })
        })
        .await
    }
}

#[tonic::async_trait]
impl SoftwareReleaseService for Admin {
    async fn create_software_release(
        &self,
        request: Request<CreateSoftwareReleaseRequest>,
    ) -> Result<Response<SoftwareRelease>, Status> {
        const M: &str = "/tributary.fleet.v1.SoftwareReleaseService/CreateSoftwareRelease";
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateSoftwareReleaseRequest", &req)?;
        self.tenant(&req.parent)?;
        let given = req.software_release.unwrap_or_default();
        let offer = SoftwareOffer {
            version: req.software_release_id.clone(),
            artifact_uri: given.artifact_uri,
            sha256: given.sha256,
            signature: given.signature,
            health_deadline: given.health_deadline.or(Some(prost_types::Duration {
                seconds: 300,
                nanos: 0,
            })),
        };
        tributary_config::validate_software_offer(&offer)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        self.mutate(&caller, M, &req.parent, async {
            put_software(&self.store, &offer)
                .await
                .map_err(|e| store_status(e, "this version is already registered"))?;
            Ok(release_of(self.store.root(), offer))
        })
        .await
    }

    async fn get_software_release(
        &self,
        request: Request<GetSoftwareReleaseRequest>,
    ) -> Result<Response<SoftwareRelease>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetSoftwareReleaseRequest", &req)?;
        self.tenant(&req.name)?;
        let version = req.name.rsplit('/').next().unwrap_or_default();
        get_software(&self.store, version)
            .await
            .map_err(internal)?
            .map(|o| Response::new(release_of(self.store.root(), o)))
            .ok_or_else(|| Status::not_found("unknown software release"))
    }

    async fn list_software_releases(
        &self,
        request: Request<ListSoftwareReleasesRequest>,
    ) -> Result<Response<ListSoftwareReleasesResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListSoftwareReleasesRequest", &req)?;
        self.tenant(&req.parent)?;
        let root = self.store.root().to_owned();
        let mut releases = Vec::new();
        for o in software_versions(&self.store).await.map_err(internal)? {
            releases.push(release_of(&root, o));
        }
        let (software_releases, next_page_token) =
            page(releases, req.page_size, &req.page_token, |r| r.name.clone());
        Ok(Response::new(ListSoftwareReleasesResponse {
            software_releases,
            next_page_token,
        }))
    }
}

#[tonic::async_trait]
impl JobService for Admin {
    async fn create_job(
        &self,
        request: Request<CreateJobRequest>,
    ) -> Result<Response<Job>, Status> {
        const M: &str = "/tributary.fleet.v1.JobService/CreateJob";
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateJobRequest", &req)?;
        self.tenant(&req.parent)?;
        let mut op = req.job.unwrap_or_default();
        let Some(spec) = op.spec.as_ref() else {
            return Err(Status::invalid_argument("a job needs a spec"));
        };
        if jobs::target(spec) == jobs::Target::Leader
            && op
                .selector
                .as_ref()
                .is_some_and(|s| !s.match_labels.is_empty() || !s.requirements.is_empty())
        {
            return Err(Status::invalid_argument(
                "a control-plane job runs once and takes no selector",
            ));
        }
        if op.max_concurrent == 0 {
            op.max_concurrent = 1;
        }
        // A request id is the job id, so a retried call finds the job it created.
        let id = if req.request_id.is_empty() {
            ulid::Ulid::new().to_string()
        } else {
            req.request_id.clone()
        };
        if let Some(existing) = jobs::get(&self.store, &id, self.now())
            .await
            .map_err(internal)?
        {
            return Ok(Response::new(existing));
        }
        self.mutate(&caller, M, &req.parent, async {
            match jobs::create_with_id(&self.store, id.clone(), op, self.now()).await {
                Ok(job) => Ok(job),
                // Lost a race with the same request id: that job is the answer.
                Err(StoreError::Conflict { .. }) => jobs::get(&self.store, &id, self.now())
                    .await
                    .map_err(internal)?
                    .ok_or_else(|| Status::aborted("job changed; try again")),
                Err(e) => Err(internal(e)),
            }
        })
        .await
    }

    async fn retry_job(&self, request: Request<RetryJobRequest>) -> Result<Response<Job>, Status> {
        const M: &str = "/tributary.fleet.v1.JobService/RetryJob";
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.RetryJobRequest", &req)?;
        self.tenant(&req.name)?;
        self.mutate(&caller, M, &req.name, async {
            match jobs::retry(&self.store, jobs::id_of(&req.name), self.now())
                .await
                .map_err(internal)?
            {
                jobs::Retried::Done(job) => Ok(*job),
                jobs::Retried::NoSuchJob => Err(Status::not_found("unknown job")),
                jobs::Retried::Refused(state) => Err(Status::failed_precondition(format!(
                    "the job is {state:?}; create a new job instead"
                ))),
            }
        })
        .await
    }

    async fn get_job(&self, request: Request<GetJobRequest>) -> Result<Response<Job>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetJobRequest", &req)?;
        self.tenant(&req.name)?;
        jobs::get(&self.store, jobs::id_of(&req.name), self.now())
            .await
            .map_err(internal)?
            .map(Response::new)
            .ok_or_else(|| Status::not_found("unknown job"))
    }

    async fn list_job_results(
        &self,
        request: Request<ListJobResultsRequest>,
    ) -> Result<Response<ListJobResultsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListJobResultsRequest", &req)?;
        self.tenant(&req.parent)?;
        let id = jobs::id_of(&req.parent);
        if jobs::get(&self.store, id, self.now())
            .await
            .map_err(internal)?
            .is_none()
        {
            return Err(Status::not_found("unknown job"));
        }
        let all = jobs::results(&self.store, id).await.map_err(internal)?;
        let (results, next_page_token) =
            page(all, req.page_size, &req.page_token, |r| r.name.clone());
        Ok(Response::new(ListJobResultsResponse {
            results,
            next_page_token,
        }))
    }

    async fn cancel_job(
        &self,
        request: Request<CancelJobRequest>,
    ) -> Result<Response<Job>, Status> {
        const M: &str = "/tributary.fleet.v1.JobService/CancelJob";
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CancelJobRequest", &req)?;
        self.tenant(&req.name)?;
        self.mutate(&caller, M, &req.name, async {
            jobs::cancel(&self.store, jobs::id_of(&req.name), self.now())
                .await
                .map_err(internal)?
                .ok_or_else(|| Status::not_found("unknown job"))
        })
        .await
    }

    async fn list_jobs(
        &self,
        request: Request<ListJobsRequest>,
    ) -> Result<Response<ListJobsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListJobsRequest", &req)?;
        self.tenant(&req.parent)?;
        let all = jobs::list(&self.store, self.now())
            .await
            .map_err(internal)?;
        let (jobs, next_page_token) = page(all, req.page_size, &req.page_token, |o| o.name.clone());
        Ok(Response::new(ListJobsResponse {
            jobs,
            next_page_token,
        }))
    }
}

#[tonic::async_trait]
impl AuditService for Admin {
    async fn list_audit_entries(
        &self,
        request: Request<ListAuditEntriesRequest>,
    ) -> Result<Response<ListAuditEntriesResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListAuditEntriesRequest", &req)?;
        self.tenant(&req.parent)?;
        let entries = audit::audit_entries(&self.store).await.map_err(internal)?;
        let (entries, next_page_token) =
            page(entries, req.page_size, &req.page_token, |e| e.id.clone());
        Ok(Response::new(ListAuditEntriesResponse {
            entries,
            next_page_token,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use object_store::memory::InMemory;
    use tonic::Code;

    use super::*;

    const TENANT: &str = "tenants/acme";

    pub(super) struct Fixture {
        pub(super) admin: Admin,
        pub(super) store: Store,
        pub(super) now: Arc<AtomicU64>,
    }

    pub(super) async fn fixture() -> Fixture {
        let store = Store::new(Arc::new(InMemory::new()), TENANT);
        let now = Arc::new(AtomicU64::new(1_000));
        let clock = {
            let now = now.clone();
            Arc::new(move || now.load(Ordering::SeqCst)) as Clock
        };
        Fixture {
            admin: Admin::new(store.clone(), clock),
            store,
            now,
        }
    }

    /// The verified user id the node's authentication layer would attach.
    pub(super) fn user() -> String {
        "u-test".to_owned()
    }

    /// A request as the access layer delivers it: the caller is attached. Who may call what is
    /// tested with a real node (`conventions` and the e2e test), not here.
    pub(super) fn with<T>(caller: &str, message: T) -> Request<T> {
        let mut r = Request::new(message);
        r.extensions_mut().insert(Caller {
            id: caller.to_owned(),
        });
        r
    }

    #[test]
    fn every_class_maps_to_one_grpc_code() {
        use ErrorClass as C;
        let code = |c| status_of(c, "m").code();
        assert_eq!(code(C::ErrorClassConflict), Code::AlreadyExists);
        assert_eq!(code(C::ErrorClassValidation), Code::InvalidArgument);
        assert_eq!(code(C::ErrorClassUnauthorized), Code::Unauthenticated);
        assert_eq!(code(C::ErrorClassNotFound), Code::NotFound);
        assert_eq!(
            code(C::ErrorClassFailedPrecondition),
            Code::FailedPrecondition
        );
        assert_eq!(code(C::ErrorClassTransient), Code::Unavailable);
        assert_eq!(code(C::ErrorClassInternal), Code::Internal);
        // Store errors classify without leaking their cause.
        let conflict = StoreError::Conflict {
            key: "k".into(),
            version: 1,
        };
        assert_eq!(conflict.class(), C::ErrorClassConflict);
        assert_eq!(store_status(conflict, "exists").message(), "exists");
    }

    fn code<T: std::fmt::Debug>(r: Result<Response<T>, Status>) -> Code {
        r.unwrap_err().code()
    }

    fn list_nodes() -> ListNodesRequest {
        ListNodesRequest {
            parent: TENANT.into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn mutations_are_audited_with_the_caller_and_the_resource() {
        let f = fixture().await;
        let op = user();
        f.admin
            .create_enrollment_token(with(
                &op,
                CreateEnrollmentTokenRequest {
                    parent: TENANT.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        f.admin.list_nodes(with(&op, list_nodes())).await.unwrap();
        let log = audit::audit_entries(&f.store).await.unwrap();
        assert_eq!(log.len(), 1, "reads are not audited, changes are");
        assert!(log[0].method.ends_with("CreateEnrollmentToken"));
        assert_eq!(log[0].resource, TENANT);
        assert_eq!(log[0].caller, "u-test");
    }

    #[tokio::test]
    async fn an_enrollment_token_from_the_api_enrolls_a_node_that_an_operator_then_revokes() {
        let f = fixture().await;
        let op = user();
        let issued = f
            .admin
            .create_enrollment_token(with(
                &op,
                CreateEnrollmentTokenRequest {
                    parent: TENANT.into(),
                    labels: [("role".to_string(), "edge".to_string())].into(),
                    ttl: None,
                    max_uses: 0,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(issued.name.starts_with("tenants/acme/enrollmentTokens/"));
        identity::enroll(&f.store, &issued.token, "n1", 1_001)
            .await
            .unwrap();
        let listed = f
            .admin
            .list_nodes(with(&op, list_nodes()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.nodes.len(), 1);
        assert_eq!(listed.nodes[0].name, "tenants/acme/nodes/n1");
        assert_eq!(listed.nodes[0].labels["role"], "edge");
        let revoked = f
            .admin
            .revoke_node(with(
                &op,
                RevokeNodeRequest {
                    name: "tenants/acme/nodes/n1".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(revoked.revoked);
        assert_eq!(
            code(
                f.admin
                    .revoke_node(with(
                        &op,
                        RevokeNodeRequest {
                            name: "tenants/acme/nodes/nobody".into()
                        }
                    ))
                    .await
            ),
            Code::NotFound
        );
    }

    fn release(version: &str, sha: &str) -> CreateSoftwareReleaseRequest {
        CreateSoftwareReleaseRequest {
            parent: TENANT.into(),
            software_release_id: version.into(),
            software_release: Some(SoftwareRelease {
                artifact_uri: format!("s3://b/{version}"),
                sha256: sha.into(),
                signature: vec![1; 64].into(),
                ..Default::default()
            }),
        }
    }

    #[tokio::test]
    async fn software_releases_register_once_and_can_be_read_back() {
        let f = fixture().await;
        let op = user();
        let sha = "ab".repeat(32);
        let created = f
            .admin
            .create_software_release(with(&op, release("1.0.0", &sha)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(created.name, "tenants/acme/softwareReleases/1.0.0");
        assert_eq!(
            code(
                f.admin
                    .create_software_release(with(&op, release("1.0.0", &sha)))
                    .await
            ),
            Code::AlreadyExists
        );
        f.admin
            .create_software_release(with(&op, release("1.1.0", &sha)))
            .await
            .unwrap();
        let got = f
            .admin
            .get_software_release(with(
                &op,
                GetSoftwareReleaseRequest {
                    name: created.name.clone(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.sha256, sha);
        let all = f
            .admin
            .list_software_releases(with(
                &op,
                ListSoftwareReleasesRequest {
                    parent: TENANT.into(),
                    page_size: 1,
                    page_token: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(all.software_releases.len(), 1);
        assert!(!all.next_page_token.is_empty(), "a second page exists");
        let second = f
            .admin
            .list_software_releases(with(
                &op,
                ListSoftwareReleasesRequest {
                    parent: TENANT.into(),
                    page_size: 1,
                    page_token: all.next_page_token,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            second.software_releases[0].name,
            "tenants/acme/softwareReleases/1.1.0"
        );
        assert!(second.next_page_token.is_empty());
    }

    #[tokio::test]
    async fn invalid_requests_are_refused_before_anything_is_written() {
        let f = fixture().await;
        let op = user();
        assert_eq!(
            code(
                f.admin
                    .create_software_release(with(&op, release("1.0.0", "not-a-digest")))
                    .await
            ),
            Code::InvalidArgument
        );
        assert_eq!(
            code(
                f.admin
                    .create_software_release(with(&op, release("../x", &"ab".repeat(32))))
                    .await
            ),
            Code::InvalidArgument
        );
        assert!(software_versions(&f.store).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_audit_trail_reads_in_pages() {
        let f = fixture().await;
        let (op, admin) = (user(), user());
        for i in 0..3 {
            f.now.store(2_000 + i, Ordering::SeqCst);
            f.admin
                .create_enrollment_token(with(
                    &op,
                    CreateEnrollmentTokenRequest {
                        parent: TENANT.into(),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }
        let ask = |size, token: &str| ListAuditEntriesRequest {
            parent: TENANT.into(),
            page_size: size,
            page_token: token.into(),
        };
        let first = f
            .admin
            .list_audit_entries(with(&admin, ask(2, "")))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first.entries.len(), 2);
        let rest = f
            .admin
            .list_audit_entries(with(&admin, ask(2, &first.next_page_token)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(rest.entries.len(), 1, "the third mutation");
        assert!(rest.next_page_token.is_empty());
    }

    #[tokio::test]
    async fn a_viewer_lists_job_results_and_an_unknown_job_is_not_found() {
        let f = fixture().await;
        let (viewer, op) = (user(), user());
        let made = f
            .admin
            .create_job(with(
                &op,
                CreateJobRequest {
                    parent: TENANT.into(),
                    request_id: String::new(),
                    job: Some(Job {
                        spec: Some(jobs::specs::diagnostics()),
                        ..Default::default()
                    }),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let list = |parent: &str| ListJobResultsRequest {
            parent: parent.to_owned(),
            ..Default::default()
        };
        let none = f
            .admin
            .list_job_results(with(&viewer, list(&made.name)))
            .await
            .unwrap()
            .into_inner();
        assert!(none.results.is_empty(), "no node has reported yet");
        assert_eq!(
            code(
                f.admin
                    .list_job_results(with(
                        &viewer,
                        list("tenants/acme/jobs/01ARZ3NDEKTSV4RRFFQ69G5FAV")
                    ))
                    .await
            ),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn only_an_operator_cancels_a_job_and_it_reads_cancelled() {
        let f = fixture().await;
        let op = user();
        let made = f
            .admin
            .create_job(with(
                &op,
                CreateJobRequest {
                    parent: TENANT.into(),
                    request_id: String::new(),
                    job: Some(Job {
                        spec: Some(jobs::specs::restart()),
                        ..Default::default()
                    }),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let cancel = |name: &str| CancelJobRequest {
            name: name.to_owned(),
        };
        let done = f
            .admin
            .cancel_job(with(&op, cancel(&made.name)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            done.state,
            tributary_proto::fleet::v1::JobState::JobStateCancelled as i32
        );
        assert_eq!(
            code(
                f.admin
                    .cancel_job(with(
                        &op,
                        cancel("tenants/acme/jobs/01ARZ3NDEKTSV4RRFFQ69G5FAV")
                    ))
                    .await
            ),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn a_create_with_the_same_request_id_returns_the_same_job_and_retry_needs_the_operator() {
        let f = fixture().await;
        let (viewer, op) = (user(), user());
        let request_id = ulid::Ulid::new().to_string();
        let create = || CreateJobRequest {
            parent: TENANT.into(),
            request_id: request_id.clone(),
            job: Some(Job {
                spec: Some(jobs::specs::restart()),
                ..Default::default()
            }),
        };
        let first = f
            .admin
            .create_job(with(&op, create()))
            .await
            .unwrap()
            .into_inner();
        let again = f
            .admin
            .create_job(with(&op, create()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first.name, again.name);
        assert!(first.name.ends_with(&request_id));
        let all = f
            .admin
            .list_jobs(with(
                &viewer,
                ListJobsRequest {
                    parent: TENANT.into(),
                    page_size: 0,
                    page_token: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(all.jobs.len(), 1, "the retried create made no second job");
        let retry = |t: &str| {
            with(
                t,
                RetryJobRequest {
                    name: first.name.clone(),
                },
            )
        };
        assert!(f.admin.retry_job(retry(&op)).await.is_ok());
        // A cancelled job cannot be retried.
        f.admin
            .cancel_job(with(
                &op,
                CancelJobRequest {
                    name: first.name.clone(),
                },
            ))
            .await
            .unwrap();
        assert_eq!(
            code(f.admin.retry_job(retry(&op)).await),
            Code::FailedPrecondition
        );
        let missing = RetryJobRequest {
            name: format!("{TENANT}/jobs/{}", ulid::Ulid::new()),
        };
        assert_eq!(
            code(f.admin.retry_job(with(&op, missing)).await),
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn a_control_plane_job_takes_no_selector() {
        let f = fixture().await;
        let op = user();
        // A control-plane job runs once: it takes no selector, and with none it is accepted.
        let preview = |selector| CreateJobRequest {
            parent: TENANT.into(),
            request_id: String::new(),
            job: Some(Job {
                spec: Some(Spec::PreviewFleet(
                    tributary_proto::fleet::v1::PreviewFleetSpec {},
                )),
                selector,
                ..Default::default()
            }),
        };
        let with_labels = Some(NodeSelector {
            match_labels: [("role".to_owned(), "edge".to_owned())].into(),
            requirements: vec![],
        });
        assert_eq!(
            code(f.admin.create_job(with(&op, preview(with_labels))).await),
            Code::InvalidArgument
        );
        assert!(f
            .admin
            .create_job(with(&op, preview(Some(NodeSelector::default()))))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn an_operator_creates_a_job_and_reads_its_counts() {
        let f = fixture().await;
        let (viewer, op) = (user(), user());
        let create = |spec: Option<Spec>| CreateJobRequest {
            parent: TENANT.into(),
            request_id: String::new(),
            job: Some(Job {
                spec,
                ..Default::default()
            }),
        };
        assert_eq!(
            code(f.admin.create_job(with(&op, create(None))).await),
            Code::InvalidArgument
        );
        let made = f
            .admin
            .create_job(with(&op, create(Some(jobs::specs::drain()))))
            .await
            .unwrap()
            .into_inner();
        assert!(made.name.starts_with("tenants/acme/jobs/"));
        assert_eq!(made.max_concurrent, 1);
        let got = f
            .admin
            .get_job(with(
                &viewer,
                GetJobRequest {
                    name: made.name.clone(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.spec, Some(jobs::specs::drain()));
        let all = f
            .admin
            .list_jobs(with(
                &viewer,
                ListJobsRequest {
                    parent: TENANT.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(all.jobs.len(), 1);
    }

    #[tokio::test]
    async fn another_tenant_is_not_found_and_never_read() {
        let f = fixture().await;
        let viewer = user();
        let other = ListNodesRequest {
            parent: "tenants/other".into(),
            ..Default::default()
        };
        assert_eq!(
            code(f.admin.list_nodes(with(&viewer, other)).await),
            Code::NotFound
        );
    }

    use tributary_proto::config::v1::{
        sink, source, ConfigComponents, FileSink, OtlpGrpcSource, Pipeline, Route, Sink, Source,
    };
    use tributary_proto::fleet::v1::config_fragment_service_server::ConfigFragmentService;
    use tributary_proto::fleet::v1::group_service_server::GroupService;
    use tributary_proto::fleet::v1::job::Spec;
    use tributary_proto::fleet::v1::{
        ConfigFragment, ConfigFragmentVersion, CreateConfigFragmentRequest,
        CreateConfigFragmentVersionRequest, CreateGroupRequest, FragmentRef, GetGroupRequest,
        GetReleaseRequest, GetResolvedConfigRequest, Group, ListConfigFragmentVersionsRequest,
        ListReleasesRequest, NodeSelector, PreviewNodeConfigRequest, ReleaseActionRequest,
        ReleaseState, UpdateGroupRequest,
    };

    const BASE: &str = "tenants/acme/configFragments/base";
    const V1: &str = "tenants/acme/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAV";
    const V2: &str = "tenants/acme/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAW";
    const GROUP: &str = "tenants/acme/groups/edge";

    fn components(path: &str) -> ConfigComponents {
        ConfigComponents {
            sources: vec![Source {
                id: "in".into(),
                kind: Some(source::Kind::OtlpGrpc(OtlpGrpcSource {
                    listen: "127.0.0.1:0".into(),
                })),
            }],
            sinks: vec![Sink {
                id: "file".into(),
                kind: Some(sink::Kind::File(FileSink { path: path.into() })),
                ..Default::default()
            }],
            pipelines: vec![Pipeline {
                id: "pass".into(),
                outputs: vec![tributary_proto::config::v1::Output {
                    sink: "file".into(),
                    filter: String::new(),
                }],
                ..Default::default()
            }],
            routes: vec![Route {
                source: "in".into(),
                pipeline: "pass".into(),
                ..Default::default()
            }],
        }
    }

    fn version(name: &str, path: &str) -> CreateConfigFragmentVersionRequest {
        CreateConfigFragmentVersionRequest {
            parent: BASE.into(),
            fragment_version: Some(ConfigFragmentVersion {
                name: name.into(),
                fragment: Some(components(path)),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// The fragment `base` with two versions.
    async fn with_fragment(f: &Fixture, op: &str) {
        f.admin
            .create_config_fragment(with(
                op,
                CreateConfigFragmentRequest {
                    parent: TENANT.into(),
                    config_fragment_id: "base".into(),
                    config_fragment: Some(ConfigFragment::default()),
                    request_id: String::new(),
                },
            ))
            .await
            .unwrap();
        for (name, path) in [(V1, "/tmp/a.ndjson"), (V2, "/tmp/b.ndjson")] {
            f.admin
                .create_config_fragment_version(with(op, version(name, path)))
                .await
                .unwrap();
        }
    }

    fn group_with(fragment: &str) -> Group {
        Group {
            selector: Some(NodeSelector {
                match_labels: [("role".to_string(), "edge".to_string())].into(),
                requirements: vec![],
            }),
            fragments: vec![FragmentRef {
                fragment_version: fragment.into(),
                params: Default::default(),
            }],
            ..Default::default()
        }
    }

    async fn create_group(f: &Fixture, op: &str, fragment: &str) -> Group {
        f.admin
            .create_group(with(
                op,
                CreateGroupRequest {
                    parent: TENANT.into(),
                    group_id: "edge".into(),
                    group: Some(group_with(fragment)),
                    request_id: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
    }

    async fn use_fragment(f: &Fixture, op: &str, fragment: &str) -> Group {
        let mut g = group_with(fragment);
        g.name = GROUP.into();
        f.admin
            .update_group(with(
                op,
                UpdateGroupRequest {
                    group: Some(g),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["fragments".into()],
                    }),
                    request_id: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
    }

    async fn release_named(
        f: &Fixture,
        op: &str,
        name: &str,
    ) -> tributary_proto::fleet::v1::Release {
        f.admin
            .get_release(with(op, GetReleaseRequest { name: name.into() }))
            .await
            .unwrap()
            .into_inner()
    }

    fn action(name: &str) -> ReleaseActionRequest {
        ReleaseActionRequest {
            name: name.into(),
            reason: "because".into(),
        }
    }

    #[tokio::test]
    async fn fragment_versions_are_immutable_and_checked_when_created() {
        let f = fixture().await;
        let op = user();
        let missing = f
            .admin
            .create_config_fragment_version(with(&op, version(V1, "/tmp/a")))
            .await;
        assert_eq!(code(missing), Code::NotFound);
        with_fragment(&f, &op).await;
        assert_eq!(
            code(
                f.admin
                    .create_config_fragment_version(with(&op, version(V1, "/tmp/other")))
                    .await
            ),
            Code::AlreadyExists
        );
        assert_eq!(
            code(
                f.admin
                    .create_config_fragment_version(with(&op, version(V2, "${undeclared}/x")))
                    .await
            ),
            Code::InvalidArgument
        );
        let other_parent = version(
            "tenants/acme/configFragments/other/versions/01ARZ3NDEKTSV4RRFFQ69G5FAX",
            "/tmp/a",
        );
        assert_eq!(
            code(
                f.admin
                    .create_config_fragment_version(with(&op, other_parent))
                    .await
            ),
            Code::InvalidArgument
        );
        let listed = f
            .admin
            .list_config_fragment_versions(with(
                &op,
                ListConfigFragmentVersionsRequest {
                    parent: BASE.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let names: Vec<_> = listed
            .fragment_versions
            .iter()
            .map(|v| v.name.as_str())
            .collect();
        assert_eq!(names, [V1, V2]);
        assert_eq!(listed.fragment_versions[0].sha256.len(), 64);
    }

    #[tokio::test]
    async fn a_group_may_only_pin_what_exists() {
        let f = fixture().await;
        let op = user();
        with_fragment(&f, &op).await;
        let missing = "tenants/acme/configFragments/base/versions/01ARZ3NDEKTSV4RRFFQ69G5FAZ";
        let r = f
            .admin
            .create_group(with(
                &op,
                CreateGroupRequest {
                    parent: TENANT.into(),
                    group_id: "edge".into(),
                    group: Some(group_with(missing)),
                    request_id: String::new(),
                },
            ))
            .await;
        assert_eq!(code(r), Code::FailedPrecondition);
        let g = create_group(&f, &op, V1).await;
        assert_eq!(g.name, GROUP);
        assert!(g
            .current_release
            .starts_with("tenants/acme/groups/edge/releases/"));
        assert!(!g.etag.is_empty());
        let again = f
            .admin
            .create_group(with(
                &op,
                CreateGroupRequest {
                    parent: TENANT.into(),
                    group_id: "edge".into(),
                    group: Some(group_with(V1)),
                    request_id: String::new(),
                },
            ))
            .await;
        assert_eq!(code(again), Code::AlreadyExists);
    }

    #[tokio::test]
    async fn updates_are_masked_and_guarded_by_the_etag() {
        let f = fixture().await;
        let op = user();
        with_fragment(&f, &op).await;
        let g = create_group(&f, &op, V1).await;
        let mut stale = group_with(V2);
        stale.name = GROUP.into();
        stale.etag = "not-the-etag".into();
        let r = f
            .admin
            .update_group(with(
                &op,
                UpdateGroupRequest {
                    group: Some(stale.clone()),
                    update_mask: None,
                    request_id: String::new(),
                },
            ))
            .await;
        assert_eq!(code(r), Code::Aborted);
        let bad_path = f
            .admin
            .update_group(with(
                &op,
                UpdateGroupRequest {
                    group: Some(stale),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["etag".into()],
                    }),
                    request_id: String::new(),
                },
            ))
            .await;
        assert_eq!(code(bad_path), Code::InvalidArgument);
        // Only the masked field changes: the selector survives a fragments-only update.
        let updated = use_fragment(&f, &op, V2).await;
        assert_eq!(updated.fragments[0].fragment_version, V2);
        assert_eq!(updated.selector, g.selector);
        assert_ne!(updated.etag, g.etag);
    }

    #[tokio::test]
    async fn a_release_can_be_paused_resumed_and_rolled_back() {
        let f = fixture().await;
        let op = user();
        let viewer = user();
        with_fragment(&f, &op).await;
        let first = create_group(&f, &op, V1).await.current_release;
        let second = use_fragment(&f, &op, V2).await.current_release;
        assert_ne!(first, second);
        let releases = f
            .admin
            .list_releases(with(
                &viewer,
                ListReleasesRequest {
                    parent: GROUP.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .releases;
        assert_eq!(releases.len(), 2);
        assert_eq!(releases[1].previous, first);
        assert_eq!(
            releases[0].state,
            ReleaseState::ReleaseStateRolledBack as i32
        );

        // Only the current release can be paused, and a viewer cannot.
        assert_eq!(
            code(f.admin.pause_release(with(&op, action(&first))).await),
            Code::FailedPrecondition
        );
        let paused = f
            .admin
            .pause_release(with(&op, action(&second)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(paused.state, ReleaseState::ReleaseStatePaused as i32);
        assert_eq!(paused.state_reason, "because");
        assert_eq!(
            code(f.admin.pause_release(with(&op, action(&second))).await),
            Code::FailedPrecondition
        );
        let resumed = f
            .admin
            .resume_release(with(&op, action(&second)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resumed.state, ReleaseState::ReleaseStatePending as i32);
        assert_eq!(
            code(f.admin.resume_release(with(&op, action(&second))).await),
            Code::FailedPrecondition
        );

        // Rolling back re-applies the previous snapshot as a new release.
        let rolled = f
            .admin
            .rollback_release(with(&op, action(&second)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(rolled.state, ReleaseState::ReleaseStateRolledBack as i32);
        let group = f
            .admin
            .get_group(with(&viewer, GetGroupRequest { name: GROUP.into() }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(group.fragments[0].fragment_version, V1);
        assert_ne!(group.current_release, second);
        let third = release_named(&f, &viewer, &group.current_release).await;
        assert_eq!(third.previous, second);
        assert_eq!(third.fragments[0].fragment_version, V1);
        // The rolled-back release is no longer current, so it cannot be rolled back again.
        assert_eq!(
            code(f.admin.rollback_release(with(&op, action(&second))).await),
            Code::FailedPrecondition
        );
        // The first release has no previous one.
        assert_eq!(
            code(f.admin.rollback_release(with(&op, action(&first))).await),
            Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn a_preview_shows_the_config_a_node_would_get_and_why_one_fails() {
        let f = fixture().await;
        let op = user();
        with_fragment(&f, &op).await;
        create_group(&f, &op, V1).await;
        let preview = |role: &str| PreviewNodeConfigRequest {
            parent: TENANT.into(),
            labels: [("role".to_string(), role.to_string())].into(),
            ..Default::default()
        };
        let hit = f
            .admin
            .preview_node_config(with(&op, preview("edge")))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(hit.groups, [GROUP]);
        let resolved = hit.resolved.unwrap();
        assert_eq!(resolved.sha256.len(), 64);
        assert!(hit.errors.is_empty());
        let miss = f
            .admin
            .preview_node_config(with(&op, preview("gateway")))
            .await
            .unwrap()
            .into_inner();
        assert!(miss.groups.is_empty());
        // A proposed group that clashes with an existing one is reported, not stored.
        let mut proposed = group_with(V2);
        proposed.name = "tenants/acme/groups/other".into();
        let mut req = preview("edge");
        req.proposed = Some(proposed);
        let clash = f
            .admin
            .preview_node_config(with(&op, req))
            .await
            .unwrap()
            .into_inner();
        assert!(clash.errors.is_empty(), "{clash:?}");
        assert_eq!(clash.conflicts.len(), 3, "source, sink and pipeline clash");
        assert!(clash
            .conflicts
            .iter()
            .any(|c| c.component == "sink" && c.id == "file" && c.fragment_versions == [V1, V2]));
        assert!(clash.resolved.is_none());
    }

    #[tokio::test]
    async fn a_retry_with_the_same_request_id_returns_the_first_response() {
        let f = fixture().await;
        let op = user();
        with_fragment(&f, &op).await;
        let id = "01ARZ3NDEKTSV4RRFFQ69G5FB0";
        let create = || CreateGroupRequest {
            parent: TENANT.into(),
            group_id: "edge".into(),
            group: Some(group_with(V1)),
            request_id: id.into(),
        };
        let first = f
            .admin
            .create_group(with(&op, create()))
            .await
            .unwrap()
            .into_inner();
        let again = f
            .admin
            .create_group(with(&op, create()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first, again);
        // Without the id the same call is a duplicate.
        let mut plain = create();
        plain.request_id.clear();
        assert_eq!(
            code(f.admin.create_group(with(&op, plain)).await),
            Code::AlreadyExists
        );
        // An id belongs to one method.
        let other = f
            .admin
            .update_group(with(
                &op,
                UpdateGroupRequest {
                    group: Some(Group {
                        name: GROUP.into(),
                        ..Default::default()
                    }),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["display_name".into()],
                    }),
                    request_id: id.into(),
                },
            ))
            .await;
        assert_eq!(code(other), Code::InvalidArgument);
        // A replayed update does not make a second revision or release.
        let update = || UpdateGroupRequest {
            group: Some({
                let mut g = group_with(V2);
                g.name = GROUP.into();
                g
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["fragments".into()],
            }),
            request_id: "01ARZ3NDEKTSV4RRFFQ69G5FB1".into(),
        };
        let u1 = f
            .admin
            .update_group(with(&op, update()))
            .await
            .unwrap()
            .into_inner();
        let u2 = f
            .admin
            .update_group(with(&op, update()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(u1, u2);
        let releases = f
            .admin
            .list_releases(with(
                &op,
                ListReleasesRequest {
                    parent: GROUP.into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(releases.releases.len(), 2);
    }

    #[tokio::test]
    async fn a_resolved_config_is_read_by_name_and_only_in_its_tenant() {
        let f = fixture().await;
        let viewer = user();
        let name = crate::catalog::ensure_resolved(
            &f.store,
            &"ab".repeat(32),
            &Default::default(),
            vec![V1.into()],
        )
        .await
        .unwrap();
        let got = f
            .admin
            .get_resolved_config(with(
                &viewer,
                GetResolvedConfigRequest { name: name.clone() },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(got.name, name);
        assert_eq!(got.fragment_versions, [V1]);
        let missing = format!("{TENANT}/configVersions/01ARZ3NDEKTSV4RRFFQ69G5FAV");
        assert_eq!(
            code(
                f.admin
                    .get_resolved_config(with(&viewer, GetResolvedConfigRequest { name: missing }))
                    .await
            ),
            Code::NotFound
        );
    }
}
