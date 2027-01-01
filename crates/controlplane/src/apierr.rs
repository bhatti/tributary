// SPDX-License-Identifier: AGPL-3.0-or-later
//! The errors of the Admin API boundary.
//!
//! Theory of operation: a failed call is one of the [`ApiError`] variants, each of which names the
//! resource it concerns and nothing else: no field value, no file content, no path, no store
//! detail, so a secret in a request cannot come back in a response. The gRPC status carries the
//! variant as a `tributary.common.v1.ApiError` in the standard `google.rpc.Status` details, and
//! the REST body repeats it in `details`; the message text is fixed per variant. The call's request
//! id is stamped onto the detail at the transport boundary ([`stamp`]), where it is known for
//! every method, reads included. Store failures are logged with their cause by [`internal`] and
//! reach the caller only as `Internal`.

use std::time::Duration;

use prost::Message;
use tonic::{Code, Status};
use tributary_proto::common::v1::{ApiError as Detail, ErrorReason};
use tributary_proto::google::rpc::Status as RpcStatus;

const DETAIL_TYPE: &str = "type.googleapis.com/tributary.common.v1.ApiError";

/// Why an Admin API call failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// A field of the request is not valid; `field` is a proto field path.
    #[error("a field of the request is not valid")]
    InvalidArgument {
        /// The proto path of the field.
        field: String,
    },
    /// The resource does not exist (or belongs to another tenant).
    #[error("the resource was not found")]
    NotFound {
        /// The resource name.
        resource: String,
    },
    /// The resource exists already.
    #[error("the resource exists already")]
    AlreadyExists {
        /// The resource name.
        resource: String,
    },
    /// The resource changed since the caller read it.
    #[error("the resource changed since it was read; read it again")]
    Aborted {
        /// The resource name.
        resource: String,
    },
    /// The request is valid but the resource is not in a state that allows it.
    #[error("the resource is not in a state that allows this: {why}")]
    FailedPrecondition {
        /// The resource name.
        resource: String,
        /// A fixed reason.
        why: &'static str,
    },
    /// The tenant's request quota is used up.
    #[error("the request quota is used up; retry later")]
    Throttled {
        /// How long to wait.
        retry_after: Duration,
    },
    /// The message is bigger than the limit.
    #[error("the message is too large")]
    TooLarge,
    /// A bug or a store failure; the cause is in the log.
    #[error("the control plane failed to serve the call")]
    Internal,
}

impl ApiError {
    /// An invalid field.
    pub fn invalid(field: impl Into<String>) -> Self {
        Self::InvalidArgument {
            field: field.into(),
        }
    }

    /// A missing resource.
    pub fn not_found(resource: impl Into<String>) -> Self {
        Self::NotFound {
            resource: resource.into(),
        }
    }

    /// An existing resource.
    pub fn exists(resource: impl Into<String>) -> Self {
        Self::AlreadyExists {
            resource: resource.into(),
        }
    }

    /// A resource that changed under the caller.
    pub fn changed(resource: impl Into<String>) -> Self {
        Self::Aborted {
            resource: resource.into(),
        }
    }

    /// A resource in the wrong state.
    pub fn state(resource: impl Into<String>, why: &'static str) -> Self {
        Self::FailedPrecondition {
            resource: resource.into(),
            why,
        }
    }

    fn detail(&self) -> Detail {
        let (reason, resource, field, retry_after) = match self {
            Self::InvalidArgument { field } => (
                ErrorReason::ErrorReasonInvalidArgument,
                String::new(),
                field.clone(),
                None,
            ),
            Self::NotFound { resource } => (
                ErrorReason::ErrorReasonNotFound,
                resource.clone(),
                String::new(),
                None,
            ),
            Self::AlreadyExists { resource } => (
                ErrorReason::ErrorReasonAlreadyExists,
                resource.clone(),
                String::new(),
                None,
            ),
            Self::Aborted { resource } => (
                ErrorReason::ErrorReasonAborted,
                resource.clone(),
                String::new(),
                None,
            ),
            Self::FailedPrecondition { resource, .. } => (
                ErrorReason::ErrorReasonFailedPrecondition,
                resource.clone(),
                String::new(),
                None,
            ),
            Self::Throttled { retry_after } => (
                ErrorReason::ErrorReasonThrottled,
                String::new(),
                String::new(),
                Some(prost_types::Duration {
                    seconds: retry_after.as_secs() as i64,
                    nanos: retry_after.subsec_nanos() as i32,
                }),
            ),
            Self::TooLarge => (
                ErrorReason::ErrorReasonTooLarge,
                String::new(),
                String::new(),
                None,
            ),
            Self::Internal => (
                ErrorReason::ErrorReasonInternal,
                String::new(),
                String::new(),
                None,
            ),
        };
        Detail {
            reason: reason as i32,
            resource,
            field,
            request_id: String::new(),
            retry_after,
        }
    }

    fn code(&self) -> Code {
        match self {
            Self::InvalidArgument { .. } => Code::InvalidArgument,
            Self::NotFound { .. } => Code::NotFound,
            Self::AlreadyExists { .. } => Code::AlreadyExists,
            Self::Aborted { .. } => Code::Aborted,
            Self::FailedPrecondition { .. } => Code::FailedPrecondition,
            Self::Throttled { .. } => Code::ResourceExhausted,
            Self::TooLarge => Code::ResourceExhausted,
            Self::Internal => Code::Internal,
        }
    }
}

fn status_with(code: Code, message: String, detail: &Detail) -> Status {
    let rpc = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: DETAIL_TYPE.to_owned(),
            value: detail.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, rpc.encode_to_vec().into())
}

impl From<ApiError> for Status {
    fn from(e: ApiError) -> Self {
        status_with(e.code(), e.to_string(), &e.detail())
    }
}

/// The structured detail of a status this module made, if it has one.
pub fn detail_of(status: &Status) -> Option<Detail> {
    let rpc = RpcStatus::decode(status.details()).ok()?;
    let any = rpc
        .details
        .into_iter()
        .find(|a| a.type_url == DETAIL_TYPE)?;
    Detail::decode(any.value.as_slice()).ok()
}

/// `status` with the call's request id in its detail. A status that is not one of ours (made by
/// the transport, such as a message over the size limit) is made into one first, keeping its code
/// and dropping its text, so no transport detail reaches the caller either.
pub(crate) fn stamp(status: Status, request_id: &str) -> Status {
    let (code, message, mut detail) = match detail_of(&status) {
        Some(detail) => (status.code(), status.message().to_owned(), detail),
        // Our own throttling carries a detail, so a bare OutOfRange or ResourceExhausted is the
        // transport refusing a message over the size limit.
        None if matches!(status.code(), Code::OutOfRange | Code::ResourceExhausted) => {
            let e = ApiError::TooLarge;
            (e.code(), e.to_string(), e.detail())
        }
        None => (
            status.code(),
            ApiError::Internal.to_string(),
            ApiError::Internal.detail(),
        ),
    };
    detail.request_id = request_id.to_owned();
    status_with(code, message, &detail)
}

/// A store failure: logged with its cause, answered as `Internal`.
pub(crate) fn internal(e: impl std::fmt::Display) -> Status {
    tracing::error!(error = %e, "admin api store failure");
    ApiError::Internal.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_variant_maps_to_its_code_and_names_only_the_resource() {
        let cases = [
            (ApiError::invalid("parent"), Code::InvalidArgument),
            (ApiError::not_found("tenants/a/nodes/n"), Code::NotFound),
            (ApiError::exists("tenants/a/groups/g"), Code::AlreadyExists),
            (ApiError::changed("tenants/a/groups/g"), Code::Aborted),
            (
                ApiError::state("tenants/a/jobs/j", "the job is cancelled"),
                Code::FailedPrecondition,
            ),
            (
                ApiError::Throttled {
                    retry_after: Duration::from_millis(1500),
                },
                Code::ResourceExhausted,
            ),
            (ApiError::TooLarge, Code::ResourceExhausted),
            (ApiError::Internal, Code::Internal),
        ];
        for (error, code) in cases {
            let status: Status = error.clone().into();
            assert_eq!(status.code(), code, "{error:?}");
            assert_eq!(status.message(), error.to_string());
            let detail = detail_of(&status).expect("every status carries its detail");
            assert_eq!(
                detail.resource,
                match &error {
                    ApiError::NotFound { resource }
                    | ApiError::AlreadyExists { resource }
                    | ApiError::Aborted { resource }
                    | ApiError::FailedPrecondition { resource, .. } => resource.clone(),
                    ApiError::InvalidArgument { .. }
                    | ApiError::Throttled { .. }
                    | ApiError::TooLarge
                    | ApiError::Internal => String::new(),
                }
            );
        }
    }

    #[test]
    fn a_throttle_carries_its_retry_hint_and_the_request_id_is_stamped_on() {
        let status: Status = ApiError::Throttled {
            retry_after: Duration::from_millis(2500),
        }
        .into();
        let stamped = stamp(status, "01JABCDEFGHJKMNPQRSTVWXYZ0");
        let detail = detail_of(&stamped).unwrap();
        assert_eq!(detail.request_id, "01JABCDEFGHJKMNPQRSTVWXYZ0");
        let wait = detail.retry_after.unwrap();
        assert_eq!((wait.seconds, wait.nanos), (2, 500_000_000));
    }

    #[test]
    fn a_status_from_the_transport_is_made_typed_and_loses_its_text() {
        let id = "01JABCDEFGHJKMNPQRSTVWXYZ0";
        let big = stamp(
            Status::out_of_range("decoded message length too large: found 9 bytes"),
            id,
        );
        assert_eq!(big.code(), Code::ResourceExhausted);
        assert!(!big.message().contains("found 9"));
        let detail = detail_of(&big).unwrap();
        assert_eq!(detail.reason, ErrorReason::ErrorReasonTooLarge as i32);
        let other = stamp(Status::unknown("tcp connect error: /var/secret/path"), id);
        assert_eq!(other.code(), Code::Unknown);
        assert!(!other.message().contains("secret"));
    }
}
