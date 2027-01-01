// SPDX-License-Identifier: AGPL-3.0-or-later
//! The admin API: gRPC services over the control-plane store.
//!
//! Theory of operation: who may call a method is declared in its proto and enforced by the node's
//! authentication layer before the request gets here (see `access`), which also applies the
//! tenant's request quota, so every method (1) validates the request against its proto rules,
//! (2) for a mutation writes the audit entry first, naming the verified caller and the request id,
//! and refuses the call if the entry cannot be written, then acts. A store serves one tenant (its
//! root prefix), so a request for another tenant is "not found" and never touches it. Every
//! failure is an [`ApiError`](crate::apierr::ApiError): it names the resource and never repeats
//! what the caller sent. Lists are pages over the store (see `listing`): their cost is the page,
//! not the collection. The REST routes and the CLI call these same services, so there is one
//! write path.

use std::collections::HashSet;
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
use tributary_proto::fleet::v1::usage_service_server::UsageService;
use tributary_proto::fleet::v1::{
    CancelJobRequest, CreateEnrollmentTokenRequest, CreateJobRequest, CreateSoftwareReleaseRequest,
    GetJobRequest, GetNodeRequest, GetSoftwareReleaseRequest, GetUsageSummaryRequest,
    IssuedEnrollmentToken, Job, JobState, ListAuditEntriesRequest, ListAuditEntriesResponse,
    ListJobResultsRequest, ListJobResultsResponse, ListJobsRequest, ListJobsResponse,
    ListNodesRequest, ListNodesResponse, ListSoftwareReleasesRequest, ListSoftwareReleasesResponse,
    ListUsageRequest, ListUsageResponse, Node, RetryJobRequest, RevokeNodeRequest, SoftwareRelease,
};

use crate::access::{Admission, Caller};
use crate::apierr::ApiError;
use crate::catalog::{get_software, put_software};
use crate::listing::{self, Query, Terms};
use crate::quota::{Quota, DEFAULT_BURST, DEFAULT_PER_SECOND};
use crate::usage::{self, UsageError};
use crate::{audit, identity, jobs, Store, StoreError};

mod fragments;
mod groups;
mod operations;

pub(crate) use crate::apierr::internal;

const DEFAULT_ENROLLMENT_TTL: Duration = Duration::from_secs(24 * 3600);

/// Milliseconds since the epoch; injected so tests control time.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// The gRPC methods of the admin services, as they appear in a request path and in a metric label.
fn method_names() -> HashSet<String> {
    let pool = prost_reflect::DescriptorPool::decode(tributary_proto::DESCRIPTOR_SET)
        .expect("the descriptor set decodes");
    let mut out: HashSet<String> = pool
        .services()
        .filter(|s| s.full_name().starts_with("tributary.fleet.v1."))
        .flat_map(|s| {
            s.methods()
                .map(|m| format!("/{}/{}", s.full_name(), m.name()))
                .collect::<Vec<_>>()
        })
        .collect();
    out.extend(
        [
            "GetOperation",
            "ListOperations",
            "CancelOperation",
            "DeleteOperation",
            "WaitOperation",
        ]
        .map(|m| format!("/google.longrunning.Operations/{m}")),
    );
    out
}

/// The admin services of one tenant.
#[derive(Clone)]
pub struct Admin {
    pub(crate) store: Store,
    clock: Clock,
    admission: Admission,
}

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

/// A store failure as the caller sees it: a clash is the caller's to know about (`resource` exists
/// already); every other failure is logged and hidden.
fn store_status(e: StoreError, resource: &str) -> Status {
    if e.class() == ErrorClass::ErrorClassConflict {
        ApiError::exists(resource).into()
    } else {
        internal(e)
    }
}

impl Admin {
    /// Admin services over `store` (one tenant), with the default request quota.
    pub fn new(store: Store, clock: Clock) -> Self {
        let admission = Admission::new(
            Quota::new(DEFAULT_PER_SECOND, DEFAULT_BURST, clock()),
            clock.clone(),
            method_names(),
        );
        Self {
            store,
            clock,
            admission,
        }
    }

    /// The same services with a request quota of `per_second` and a `burst`.
    pub fn with_quota(mut self, per_second: u32, burst: u32) -> Self {
        let quota = Quota::new(per_second, burst, self.now());
        self.admission = self.admission.requota(quota);
        self
    }

    pub(crate) fn admission(&self) -> Admission {
        self.admission.clone()
    }

    pub(crate) fn now(&self) -> u64 {
        (self.clock)()
    }

    /// The tenant of this store is the only one that exists here.
    fn tenant(&self, resource: &str) -> Result<(), ApiError> {
        let root = self.store.root();
        let ok = resource == root
            || resource
                .strip_prefix(root)
                .is_some_and(|rest| rest.starts_with('/'));
        if ok {
            Ok(())
        } else {
            Err(ApiError::not_found(resource))
        }
    }

    /// The tenant resource itself (not something under it).
    fn tenant_root(&self, parent: &str) -> Result<(), ApiError> {
        if parent == self.store.root() {
            Ok(())
        } else {
            Err(ApiError::not_found(parent))
        }
    }

    /// Checks `message` against its proto rules; the error names the field and nothing else.
    fn valid<M: prost::Message>(&self, name: &str, message: &M) -> Result<(), ApiError> {
        tributary_config::first_violated_field(name, message).map_err(ApiError::invalid)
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
            return Err(ApiError::invalid("request_id").into());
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

    /// Runs a mutation after its audit entry is written; no audit entry, no mutation. The entry
    /// and the log line carry the request id, so one id finds the call in both.
    async fn mutate<T, F: Future<Output = Result<T, Status>>>(
        &self,
        caller: &Caller,
        method: &str,
        resource: &str,
        action: F,
    ) -> Result<Response<T>, Status> {
        audit::audit(
            &self.store,
            &caller.id,
            method,
            resource,
            &caller.request_id,
            self.now(),
        )
        .await
        .map_err(internal)?;
        tracing::info!(
            request_id = %caller.request_id,
            caller = %caller.id,
            method,
            resource,
            "admin mutation"
        );
        action.await.map(Response::new)
    }

    /// [`Admin::mutate`] that is idempotent in `request_id` (AIP-155): a retry with the id of a
    /// call that finished returns that call's response and changes nothing.
    async fn idempotent<T, F>(
        &self,
        caller: &Caller,
        method: &str,
        resource: &str,
        request_id: &str,
        action: F,
    ) -> Result<Response<T>, Status>
    where
        T: prost::Message + Default,
        F: Future<Output = Result<T, Status>>,
    {
        if let Some(done) = self.replayed::<T>(method, request_id).await? {
            return Ok(Response::new(done));
        }
        let out = self.mutate(caller, method, resource, action).await?;
        self.remember(method, request_id, out.get_ref()).await?;
        Ok(out)
    }

    /// One page of the nodes of the tenant that pass the request's filter.
    async fn node_page(&self, req: &ListNodesRequest) -> Result<ListNodesResponse, Status> {
        let terms = Terms::parse(&req.filter, |f| {
            f == "revoked" || f.strip_prefix("labels.").is_some_and(|k| !k.is_empty())
        })
        .map_err(ApiError::from)?;
        let query = Query::new(
            &["ListNodes", &req.parent, &req.filter, &req.order_by],
            req.page_size,
            &req.page_token,
        )?;
        let root = self.store.root().to_owned();
        let (terms, root) = (&terms, &root);
        let page = listing::scan(&self.store, "nodes", &query, move |id: String| async move {
            let Some(r) = identity::get(&self.store, &id).await.map_err(internal)? else {
                return Ok(None);
            };
            let keeps = terms.all(|field| match field {
                "revoked" => Some(r.revoked.to_string()),
                _ => field
                    .strip_prefix("labels.")
                    .and_then(|key| r.labels.get(key).cloned()),
            });
            Ok(keeps.then(|| node_of(root, r)))
        })
        .await?;
        Ok(ListNodesResponse {
            nodes: page.items,
            next_page_token: page.next_page_token,
        })
    }

    /// One page of the results of the job `parent` that pass the filter (used by the job API and
    /// by the operation a finished job is read as).
    async fn result_page(
        &self,
        parent: &str,
        filter: &str,
        order_by: &str,
        page_size: i32,
        page_token: &str,
    ) -> Result<ListJobResultsResponse, Status> {
        let terms = Terms::parse(filter, |f| f == "succeeded").map_err(ApiError::from)?;
        let query = Query::new(
            &["ListJobResults", parent, filter, order_by],
            page_size,
            page_token,
        )?;
        let job = jobs::id_of(parent);
        let terms = &terms;
        let page = listing::scan(
            &self.store,
            &jobs::results_prefix(job),
            &query,
            move |node: String| async move {
                let Some(r) = jobs::result_of(&self.store, job, &node)
                    .await
                    .map_err(internal)?
                else {
                    return Ok(None);
                };
                let keeps = terms.all(|f| (f == "succeeded").then(|| r.succeeded.to_string()));
                Ok(keeps.then_some(r))
            },
        )
        .await?;
        Ok(ListJobResultsResponse {
            results: page.items,
            next_page_token: page.next_page_token,
        })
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
    async fn get_node(&self, request: Request<GetNodeRequest>) -> Result<Response<Node>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetNodeRequest", &req)?;
        self.tenant(&req.name)?;
        let id = self.node_id(&req.name)?;
        identity::get(&self.store, id)
            .await
            .map_err(internal)?
            .map(|r| Response::new(node_of(self.store.root(), r)))
            .ok_or_else(|| ApiError::not_found(&req.name).into())
    }

    async fn list_nodes(
        &self,
        request: Request<ListNodesRequest>,
    ) -> Result<Response<ListNodesResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListNodesRequest", &req)?;
        self.tenant(&req.parent)?;
        Ok(Response::new(self.node_page(&req).await?))
    }

    async fn revoke_node(
        &self,
        request: Request<RevokeNodeRequest>,
    ) -> Result<Response<Node>, Status> {
        const M: &str = "/tributary.fleet.v1.NodeService/RevokeNode";
        let (_, ext, req) = request.into_parts();
        let caller = crate::access::caller_of(&ext)?;
        self.valid("tributary.fleet.v1.RevokeNodeRequest", &req)?;
        self.tenant(&req.name)?;
        let id = self.node_id(&req.name)?.to_owned();
        self.idempotent(&caller, M, &req.name, &req.request_id, async {
            identity::revoke(&self.store, &id)
                .await
                .map_err(|e| match e {
                    identity::IdentityError::Refused => ApiError::not_found(&req.name).into(),
                    identity::IdentityError::Store(_) | identity::IdentityError::Random(_) => {
                        internal(e)
                    }
                })?;
            identity::get(&self.store, &id)
                .await
                .map_err(internal)?
                .map(|r| node_of(self.store.root(), r))
                .ok_or_else(|| ApiError::not_found(&req.name).into())
        })
        .await
    }
}

impl Admin {
    /// The node id of a node resource name of this tenant.
    fn node_id<'a>(&self, name: &'a str) -> Result<&'a str, ApiError> {
        name.strip_prefix(self.store.root())
            .and_then(|rest| rest.strip_prefix("/nodes/"))
            .ok_or_else(|| ApiError::not_found(name))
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
        let caller = crate::access::caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateEnrollmentTokenRequest", &req)?;
        self.tenant(&req.parent)?;
        let ttl = duration_ms(req.ttl.as_ref(), DEFAULT_ENROLLMENT_TTL);
        // The request id is the token id: the secret is shown once and never stored, so a retry
        // cannot be answered with the first response; it is refused as existing instead.
        let id = if req.request_id.is_empty() {
            ulid::Ulid::new().to_string()
        } else {
            req.request_id.clone()
        };
        let name = format!("{}/enrollmentTokens/{id}", self.store.root());
        self.mutate(&caller, M, &req.parent, async {
            let now = self.now();
            let token = identity::create_token_as(
                &self.store,
                id,
                req.labels.into_iter().collect(),
                now,
                ttl,
                req.max_uses,
            )
            .await
            .map_err(|e| match e {
                identity::IdentityError::Store(s) => store_status(s, &name),
                identity::IdentityError::Refused | identity::IdentityError::Random(_) => {
                    internal(e)
                }
            })?;
            Ok(IssuedEnrollmentToken {
                name: name.clone(),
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
        let caller = crate::access::caller_of(&ext)?;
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
        tributary_config::first_violated_field("tributary.fleet.prv.SoftwareOffer", &offer)
            .map_err(ApiError::invalid)?;
        let name = format!(
            "{}/softwareReleases/{}",
            self.store.root(),
            req.software_release_id
        );
        self.idempotent(&caller, M, &req.parent, &req.request_id, async {
            put_software(&self.store, &offer)
                .await
                .map_err(|e| store_status(e, &name))?;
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
            .ok_or_else(|| ApiError::not_found(&req.name).into())
    }

    async fn list_software_releases(
        &self,
        request: Request<ListSoftwareReleasesRequest>,
    ) -> Result<Response<ListSoftwareReleasesResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListSoftwareReleasesRequest", &req)?;
        self.tenant(&req.parent)?;
        let terms = Terms::parse(&req.filter, |f| f == "sha256").map_err(ApiError::from)?;
        let query = Query::new(
            &[
                "ListSoftwareReleases",
                &req.parent,
                &req.filter,
                &req.order_by,
            ],
            req.page_size,
            &req.page_token,
        )?;
        let root = self.store.root().to_owned();
        let (terms, root) = (&terms, &root);
        let page = listing::scan(
            &self.store,
            "software",
            &query,
            move |version: String| async move {
                let Some(o) = get_software(&self.store, &version)
                    .await
                    .map_err(internal)?
                else {
                    return Ok(None);
                };
                let keeps = terms.all(|f| (f == "sha256").then(|| o.sha256.clone()));
                Ok(keeps.then(|| release_of(root, o)))
            },
        )
        .await?;
        Ok(Response::new(ListSoftwareReleasesResponse {
            software_releases: page.items,
            next_page_token: page.next_page_token,
        }))
    }
}

/// The name of a job state as a filter spells it (`RUNNING`).
fn state_name(state: i32) -> String {
    JobState::try_from(state)
        .unwrap_or(JobState::JobStateUnspecified)
        .as_str_name()
        .trim_start_matches("JOB_STATE_")
        .to_owned()
}

#[tonic::async_trait]
impl JobService for Admin {
    async fn create_job(
        &self,
        request: Request<CreateJobRequest>,
    ) -> Result<Response<Job>, Status> {
        const M: &str = "/tributary.fleet.v1.JobService/CreateJob";
        let (_, ext, req) = request.into_parts();
        let caller = crate::access::caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CreateJobRequest", &req)?;
        self.tenant(&req.parent)?;
        let mut op = req.job.unwrap_or_default();
        let Some(spec) = op.spec.as_ref() else {
            return Err(ApiError::invalid("job.spec").into());
        };
        if jobs::target(spec) == jobs::Target::Leader
            && op
                .selector
                .as_ref()
                .is_some_and(|s| !s.match_labels.is_empty() || !s.requirements.is_empty())
        {
            return Err(ApiError::invalid("job.selector").into());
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
                    .ok_or_else(|| {
                        ApiError::changed(format!("{}/jobs/{id}", self.store.root())).into()
                    }),
                Err(e) => Err(internal(e)),
            }
        })
        .await
    }

    async fn retry_job(&self, request: Request<RetryJobRequest>) -> Result<Response<Job>, Status> {
        const M: &str = "/tributary.fleet.v1.JobService/RetryJob";
        let (_, ext, req) = request.into_parts();
        let caller = crate::access::caller_of(&ext)?;
        self.valid("tributary.fleet.v1.RetryJobRequest", &req)?;
        self.tenant(&req.name)?;
        self.idempotent(&caller, M, &req.name, &req.request_id, async {
            match jobs::retry(&self.store, jobs::id_of(&req.name), self.now())
                .await
                .map_err(internal)?
            {
                jobs::Retried::Done(job) => Ok(*job),
                jobs::Retried::NoSuchJob => Err(ApiError::not_found(&req.name).into()),
                jobs::Retried::Refused(_) => Err(ApiError::state(
                    &req.name,
                    "the job is cancelled or expired; create a new job instead",
                )
                .into()),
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
            .ok_or_else(|| ApiError::not_found(&req.name).into())
    }

    async fn list_job_results(
        &self,
        request: Request<ListJobResultsRequest>,
    ) -> Result<Response<ListJobResultsResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListJobResultsRequest", &req)?;
        self.tenant(&req.parent)?;
        if jobs::summary(&self.store, jobs::id_of(&req.parent), self.now())
            .await
            .map_err(internal)?
            .is_none()
        {
            return Err(ApiError::not_found(&req.parent).into());
        }
        Ok(Response::new(
            self.result_page(
                &req.parent,
                &req.filter,
                &req.order_by,
                req.page_size,
                &req.page_token,
            )
            .await?,
        ))
    }

    async fn cancel_job(
        &self,
        request: Request<CancelJobRequest>,
    ) -> Result<Response<Job>, Status> {
        const M: &str = "/tributary.fleet.v1.JobService/CancelJob";
        let (_, ext, req) = request.into_parts();
        let caller = crate::access::caller_of(&ext)?;
        self.valid("tributary.fleet.v1.CancelJobRequest", &req)?;
        self.tenant(&req.name)?;
        self.idempotent(&caller, M, &req.name, &req.request_id, async {
            jobs::cancel(&self.store, jobs::id_of(&req.name), self.now())
                .await
                .map_err(internal)?
                .ok_or_else(|| ApiError::not_found(&req.name).into())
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
        let terms =
            Terms::parse(&req.filter, |f| f == "state" || f == "kind").map_err(ApiError::from)?;
        let query = Query::new(
            &["ListJobs", &req.parent, &req.filter, &req.order_by],
            req.page_size,
            &req.page_token,
        )?;
        let now = self.now();
        let terms = &terms;
        let page = listing::scan(&self.store, "jobs", &query, move |id: String| async move {
            let Some(job) = jobs::summary(&self.store, &id, now)
                .await
                .map_err(internal)?
            else {
                return Ok(None);
            };
            let keeps = terms.all(|f| match f {
                "state" => Some(state_name(job.state)),
                _ => job.spec.as_ref().map(|s| jobs::kind_label(s).to_owned()),
            });
            Ok(keeps.then_some(job))
        })
        .await?;
        Ok(Response::new(ListJobsResponse {
            jobs: page.items,
            next_page_token: page.next_page_token,
        }))
    }
}

fn usage_status(e: UsageError) -> Status {
    match e {
        UsageError::Invalid { field } => ApiError::invalid(field).into(),
        UsageError::Store(e) => internal(e),
    }
}

#[tonic::async_trait]
impl UsageService for Admin {
    async fn list_usage(
        &self,
        request: Request<ListUsageRequest>,
    ) -> Result<Response<ListUsageResponse>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.ListUsageRequest", &req)?;
        self.tenant_root(&req.parent)?;
        usage::list(&self.store, &req)
            .await
            .map(Response::new)
            .map_err(usage_status)
    }

    async fn get_usage_summary(
        &self,
        request: Request<GetUsageSummaryRequest>,
    ) -> Result<Response<tributary_proto::fleet::v1::UsageSummary>, Status> {
        let req = request.into_inner();
        self.valid("tributary.fleet.v1.GetUsageSummaryRequest", &req)?;
        self.tenant_root(&req.parent)?;
        usage::summary(&self.store, &req)
            .await
            .map(Response::new)
            .map_err(usage_status)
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
        let terms = Terms::parse(&req.filter, |f| f == "caller" || f == "method")
            .map_err(ApiError::from)?;
        let query = Query::new(
            &["ListAuditEntries", &req.parent, &req.filter, &req.order_by],
            req.page_size,
            &req.page_token,
        )?;
        let terms = &terms;
        let page = listing::scan(
            &self.store,
            audit::PREFIX,
            &query,
            move |id: String| async move {
                let Some(e) = audit::get(&self.store, &id).await.map_err(internal)? else {
                    return Ok(None);
                };
                let keeps = terms.all(|f| match f {
                    "caller" => Some(e.caller.clone()),
                    _ => Some(e.method.clone()),
                });
                Ok(keeps.then_some(e))
            },
        )
        .await?;
        Ok(Response::new(ListAuditEntriesResponse {
            entries: page.items,
            next_page_token: page.next_page_token,
        }))
    }
}

#[cfg(test)]
mod tests;
