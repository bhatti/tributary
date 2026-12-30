// SPDX-License-Identifier: AGPL-3.0-or-later
//! `google.longrunning.Operations` (AIP-151) over jobs: the standard way for a generic client to
//! poll, list and cancel asynchronous work. An operation is a job seen from outside: its name is the
//! job's name, `done` means the job left the running state, `metadata` is the `Job` and the outcome
//! is a `response` (the job's results) or an `error` (cancelled, expired or every node failed).
//! There is no second store: everything is read from, and cancelled in, the job records.

use crate::access::caller_of;
use prost::Message;
use tonic::{Request, Response, Status};
use tributary_proto::fleet::v1::{Job, JobState, ListJobResultsResponse};
use tributary_proto::google::longrunning::operations_server::Operations;
use tributary_proto::google::longrunning::{
    operation, CancelOperationRequest, DeleteOperationRequest, GetOperationRequest,
    ListOperationsRequest, ListOperationsResponse, Operation, WaitOperationRequest,
};
use tributary_proto::google::rpc::Status as RpcStatus;

use super::{internal, page, Admin};
use crate::jobs;

const SERVICE: &str = "/google.longrunning.Operations";
/// `google.rpc.Code` values used for terminal failures.
const CANCELLED: i32 = 1;
const DEADLINE_EXCEEDED: i32 = 4;
const INTERNAL: i32 = 13;

fn any<M: Message>(type_name: &str, m: &M) -> prost_types::Any {
    prost_types::Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: m.encode_to_vec(),
    }
}

/// The operation view of `job`, with its results as the response when it finished well.
async fn operation_of(admin: &Admin, job: Job) -> Result<Operation, Status> {
    let state = JobState::try_from(job.state).unwrap_or(JobState::JobStateUnspecified);
    let failure = |code: i32, message: &str| {
        operation::Result::Error(RpcStatus {
            code,
            message: message.to_owned(),
            ..Default::default()
        })
    };
    let result = match state {
        JobState::JobStateRunning | JobState::JobStateUnspecified => None,
        JobState::JobStateCancelled => Some(failure(CANCELLED, "the job was cancelled")),
        JobState::JobStateExpired => Some(failure(
            DEADLINE_EXCEEDED,
            "the job reached its ttl with work outstanding",
        )),
        JobState::JobStateCompleted if job.completed == 0 && job.failed > 0 => Some(failure(
            INTERNAL,
            &format!("the job failed on {} nodes", job.failed),
        )),
        JobState::JobStateCompleted => {
            let results = jobs::results(&admin.store, jobs::id_of(&job.name))
                .await
                .map_err(internal)?;
            Some(operation::Result::Response(any(
                "tributary.fleet.v1.ListJobResultsResponse",
                &ListJobResultsResponse {
                    results,
                    next_page_token: String::new(),
                },
            )))
        }
    };
    Ok(Operation {
        name: job.name.clone(),
        metadata: Some(any("tributary.fleet.v1.Job", &job)),
        done: result.is_some(),
        result,
    })
}

/// The job id of an operation name `tenants/{tenant}/jobs/{ULID}`.
fn job_id(admin: &Admin, name: &str) -> Result<String, Status> {
    admin.tenant(name)?;
    let rest = name
        .strip_prefix(admin.store.root())
        .and_then(|r| r.strip_prefix("/jobs/"))
        .filter(|id| ulid::Ulid::from_string(id).is_ok());
    rest.map(str::to_owned)
        .ok_or_else(|| Status::invalid_argument("not an operation name"))
}

#[tonic::async_trait]
impl Operations for Admin {
    async fn list_operations(
        &self,
        request: Request<ListOperationsRequest>,
    ) -> Result<Response<ListOperationsResponse>, Status> {
        let req = request.into_inner();
        self.tenant(&req.name)?;
        if !req.filter.is_empty() {
            return Err(Status::invalid_argument("filters are not supported"));
        }
        if !(0..=1000).contains(&req.page_size) {
            return Err(Status::invalid_argument("page_size must be 0 to 1000"));
        }
        let all = jobs::list(&self.store, self.now())
            .await
            .map_err(internal)?;
        let (page_jobs, next_page_token) =
            page(all, req.page_size, &req.page_token, |j| j.name.clone());
        let mut operations = Vec::with_capacity(page_jobs.len());
        for j in page_jobs {
            operations.push(operation_of(self, j).await?);
        }
        Ok(Response::new(ListOperationsResponse {
            operations,
            next_page_token,
            unreachable: Vec::new(),
        }))
    }

    async fn get_operation(
        &self,
        request: Request<GetOperationRequest>,
    ) -> Result<Response<Operation>, Status> {
        let req = request.into_inner();
        let id = job_id(self, &req.name)?;
        let job = jobs::get(&self.store, &id, self.now())
            .await
            .map_err(internal)?
            .ok_or_else(|| Status::not_found("unknown operation"))?;
        Ok(Response::new(operation_of(self, job).await?))
    }

    async fn delete_operation(
        &self,
        _request: Request<DeleteOperationRequest>,
    ) -> Result<Response<()>, Status> {
        Err(Status::unimplemented(
            "operations are kept until their job's records are pruned",
        ))
    }

    async fn cancel_operation(
        &self,
        request: Request<CancelOperationRequest>,
    ) -> Result<Response<()>, Status> {
        let m = format!("{SERVICE}/CancelOperation");
        let (_, ext, req) = request.into_parts();
        let caller = caller_of(&ext)?;
        let id = job_id(self, &req.name)?;
        self.mutate(&caller, &m, &req.name, async {
            jobs::cancel(&self.store, &id, self.now())
                .await
                .map_err(internal)?
                .map(|_| ())
                .ok_or_else(|| Status::not_found("unknown operation"))
        })
        .await
    }

    async fn wait_operation(
        &self,
        _request: Request<WaitOperationRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented("poll with GetOperation"))
    }
}

#[cfg(test)]
mod tests {
    use tributary_proto::fleet::v1::job::Spec;

    use super::super::tests::{fixture, user, with};
    use super::*;

    fn name_of(job: &Job) -> String {
        job.name.clone()
    }

    #[tokio::test]
    async fn a_control_plane_job_is_polled_as_a_long_running_operation_until_done() {
        let f = fixture().await;
        let viewer = user();
        let op = user();
        let job = jobs::create(
            &f.store,
            Job {
                spec: Some(Spec::PreviewFleet(
                    tributary_proto::fleet::v1::PreviewFleetSpec {},
                )),
                ..Default::default()
            },
            f.now.load(std::sync::atomic::Ordering::SeqCst),
        )
        .await
        .unwrap();
        let get = |token: &str| {
            with(
                token,
                GetOperationRequest {
                    name: name_of(&job),
                },
            )
        };
        let running = f
            .admin
            .get_operation(get(&viewer))
            .await
            .unwrap()
            .into_inner();
        assert!(!running.done);
        assert!(running.result.is_none());
        assert_eq!(
            running.metadata.unwrap().type_url,
            "type.googleapis.com/tributary.fleet.v1.Job"
        );
        // A replica runs it; the operation is done with the job's results as the response.
        crate::leader_jobs::run_pending(
            &f.store,
            f.now.load(std::sync::atomic::Ordering::SeqCst),
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
        let done = f
            .admin
            .get_operation(get(&viewer))
            .await
            .unwrap()
            .into_inner();
        assert!(done.done);
        let Some(operation::Result::Response(any)) = done.result else {
            panic!("a finished job answers with a response");
        };
        let results = ListJobResultsResponse::decode(any.value.as_slice()).unwrap();
        assert_eq!(results.results.len(), 1);
        // It lists, and cancelling a finished job still answers.
        let listed = f
            .admin
            .list_operations(with(
                &viewer,
                ListOperationsRequest {
                    name: f.store.root().to_owned(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.operations.len(), 1);
        let cancel = |t: &str| {
            with(
                t,
                CancelOperationRequest {
                    name: name_of(&job),
                },
            )
        };
        assert!(f.admin.cancel_operation(cancel(&op)).await.is_ok());
    }

    #[tokio::test]
    async fn a_cancelled_job_is_done_with_a_cancelled_error_and_odd_names_are_refused() {
        let f = fixture().await;
        let op = user();
        let job = jobs::create(
            &f.store,
            Job {
                spec: Some(Spec::PreviewFleet(
                    tributary_proto::fleet::v1::PreviewFleetSpec {},
                )),
                ..Default::default()
            },
            f.now.load(std::sync::atomic::Ordering::SeqCst),
        )
        .await
        .unwrap();
        f.admin
            .cancel_operation(with(
                &op,
                CancelOperationRequest {
                    name: name_of(&job),
                },
            ))
            .await
            .unwrap();
        let got = f
            .admin
            .get_operation(with(
                &op,
                GetOperationRequest {
                    name: name_of(&job),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(got.done);
        let Some(operation::Result::Error(e)) = got.result else {
            panic!("a cancelled job answers with an error");
        };
        assert_eq!(e.code, CANCELLED);
        for bad in [
            "operations/x",
            "tenants/acme/jobs/not-a-ulid",
            "tenants/other/jobs/01ARZ3NDEKTSV4RRFFQ69G5FAV",
        ] {
            let err = f
                .admin
                .get_operation(with(&op, GetOperationRequest { name: bad.into() }))
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err.code(),
                    tonic::Code::InvalidArgument | tonic::Code::NotFound
                ),
                "{bad}: {err}"
            );
        }
    }
}
