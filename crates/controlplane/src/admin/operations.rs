// SPDX-License-Identifier: AGPL-3.0-or-later
//! `google.longrunning.Operations` (AIP-151) over jobs: the standard way for a generic client to
//! poll, list and cancel asynchronous work. An operation is a job seen from outside: its name is the
//! job's name, `done` means the job left the running state, `metadata` is the `Job` and the outcome
//! is a `response` (the job's results) or an `error` (cancelled, expired or every node failed).
//! There is no second store: everything is read from, and cancelled in, the job records.

use crate::access::caller_of;
use prost::Message;
use tonic::{Request, Response, Status};
use tributary_proto::fleet::v1::{Job, JobState};
use tributary_proto::google::longrunning::operations_server::Operations;
use tributary_proto::google::longrunning::{
    operation, CancelOperationRequest, DeleteOperationRequest, GetOperationRequest,
    ListOperationsRequest, ListOperationsResponse, Operation, WaitOperationRequest,
};
use tributary_proto::google::rpc::Status as RpcStatus;

use super::{internal, Admin};
use crate::apierr::ApiError;
use crate::jobs;
use crate::listing::{self, Query};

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
            // The first page of results; the page token reads the rest through ListJobResults.
            let results = admin.result_page(&job.name, "", "", 0, "").await?;
            Some(operation::Result::Response(any(
                "tributary.fleet.v1.ListJobResultsResponse",
                &results,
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
        .ok_or_else(|| Status::from(ApiError::invalid("name")))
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
            return Err(ApiError::invalid("filter").into());
        }
        if !(0..=1000).contains(&req.page_size) {
            return Err(ApiError::invalid("page_size").into());
        }
        let query = Query::new(
            &["ListOperations", &req.name],
            req.page_size,
            &req.page_token,
        )?;
        let now = self.now();
        let page = listing::scan(&self.store, "jobs", &query, move |id: String| async move {
            let Some(job) = jobs::summary(&self.store, &id, now)
                .await
                .map_err(internal)?
            else {
                return Ok(None);
            };
            Ok(Some(operation_of(self, job).await?))
        })
        .await?;
        Ok(Response::new(ListOperationsResponse {
            operations: page.items,
            next_page_token: page.next_page_token,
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
            .ok_or_else(|| ApiError::not_found(&req.name))?;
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
                .ok_or_else(|| ApiError::not_found(&req.name).into())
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
    use tributary_proto::fleet::v1::ListJobResultsResponse;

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
