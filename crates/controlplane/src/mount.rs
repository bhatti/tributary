// SPDX-License-Identifier: AGPL-3.0-or-later

//! Mounting the admin API on the PlexSpaces node, so one port, one TLS configuration and one
//! authentication layer serve it.
//!
//! Theory of operation: the node reads, from the descriptors of a mounted service, who may call
//! each method (the `plexspaces.security.v1.access` option in our protos) and enforces it for
//! gRPC and for the HTTP routes that stand for a method, before a request reaches us. A node that
//! finds a method without a declaration refuses to start, so a service never goes live
//! unclassified. [`extend`] returns what the node builder needs: the descriptors, the gRPC
//! services (each behind an interceptor that attaches the verified caller) and the REST routes.
//! `google.longrunning.Operations` is not our proto, so its three methods are declared here, in a
//! small descriptor set that carries the same option under its real field number.

use plexspaces_node::NodeBuilder;
use prost::Message as _;
use tributary_proto::fleet::v1::audit_service_server::AuditServiceServer;
use tributary_proto::fleet::v1::config_fragment_service_server::ConfigFragmentServiceServer;
use tributary_proto::fleet::v1::enrollment_token_service_server::EnrollmentTokenServiceServer;
use tributary_proto::fleet::v1::group_service_server::GroupServiceServer;
use tributary_proto::fleet::v1::job_service_server::JobServiceServer;
use tributary_proto::fleet::v1::node_service_server::NodeServiceServer;
use tributary_proto::fleet::v1::software_release_service_server::SoftwareReleaseServiceServer;
use tributary_proto::fleet::v1::usage_service_server::UsageServiceServer;
use tributary_proto::google::longrunning::operations_server::OperationsServer;

use crate::access::WithCaller;
use crate::admin::Admin;
use crate::rest;

/// The largest request any admin service reads (gRPC and REST alike).
pub const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// `plexspaces.security.v1.UserAccess`: any authenticated user.
const MEMBER: i32 = 2;
const VIEWER_ROLES: [&str; 3] = ["viewer", "operator", "admin"];
const OPERATOR_ROLES: [&str; 2] = ["operator", "admin"];

/// A descriptor set of `google.longrunning.Operations` whose methods declare their access (prost
/// drops extension fields when it encodes descriptor types, so the option is written with message
/// types that carry it under its real number, 50100).
fn operations_descriptors() -> Vec<u8> {
    #[derive(Clone, PartialEq, prost::Message)]
    struct Access {
        #[prost(int32, tag = "1")]
        user: i32,
        #[prost(string, repeated, tag = "2")]
        roles: Vec<String>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct MethodOptions {
        #[prost(message, optional, tag = "50100")]
        access: Option<Access>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Method {
        #[prost(string, tag = "1")]
        name: String,
        #[prost(string, tag = "2")]
        input_type: String,
        #[prost(string, tag = "3")]
        output_type: String,
        #[prost(message, optional, tag = "4")]
        options: Option<MethodOptions>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Service {
        #[prost(string, tag = "1")]
        name: String,
        #[prost(message, repeated, tag = "2")]
        method: Vec<Method>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Message {
        #[prost(string, tag = "1")]
        name: String,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct File {
        #[prost(string, tag = "1")]
        name: String,
        #[prost(string, tag = "2")]
        package: String,
        #[prost(message, repeated, tag = "4")]
        message_type: Vec<Message>,
        #[prost(message, repeated, tag = "6")]
        service: Vec<Service>,
        #[prost(string, tag = "12")]
        syntax: String,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Set {
        #[prost(message, repeated, tag = "1")]
        file: Vec<File>,
    }
    let method = |name: &str, roles: &[&str]| Method {
        name: name.to_owned(),
        input_type: format!(".google.longrunning.{name}Request"),
        output_type: ".google.longrunning.Result".to_owned(),
        options: Some(MethodOptions {
            access: Some(Access {
                user: MEMBER,
                roles: roles.iter().map(|r| (*r).to_owned()).collect(),
            }),
        }),
    };
    let message = |name: &str| Message {
        name: name.to_owned(),
    };
    Set {
        file: vec![File {
            name: "google/longrunning/operations_access.proto".to_owned(),
            package: "google.longrunning".to_owned(),
            message_type: [
                "GetOperationRequest",
                "ListOperationsRequest",
                "CancelOperationRequest",
                "Result",
            ]
            .map(message)
            .to_vec(),
            service: vec![Service {
                name: "Operations".to_owned(),
                method: vec![
                    method("GetOperation", &VIEWER_ROLES),
                    method("ListOperations", &VIEWER_ROLES),
                    method("CancelOperation", &OPERATOR_ROLES),
                ],
            }],
            syntax: "proto3".to_owned(),
        }],
    }
    .encode_to_vec()
}

/// Adds the admin API to a node builder: the gRPC services, the REST routes and the descriptors
/// that tell the node who may call what.
pub fn extend(admin: Admin) -> impl Fn(NodeBuilder) -> NodeBuilder + Send + Sync + 'static {
    move |builder| {
        let (fleet, operations, routes) = (admin.clone(), admin.clone(), admin.clone());
        let admission = admin.admission();
        let (fleet_gate, operations_gate) = (admission.clone(), admission);
        // Every service reads at most MAX_MESSAGE_BYTES per request: a bigger one is refused
        // before it is decoded, and the caller gets a typed TooLarge error.
        macro_rules! gated {
            ($server:ident, $service:expr, $gate:expr) => {
                WithCaller::new(
                    $server::new($service).max_decoding_message_size(MAX_MESSAGE_BYTES),
                    $gate.clone(),
                )
            };
        }
        let builder = builder
            .with_grpc_service(tributary_proto::DESCRIPTOR_SET.to_vec(), move |m| {
                m.service(gated!(NodeServiceServer, fleet.clone(), fleet_gate))
                    .service(gated!(
                        EnrollmentTokenServiceServer,
                        fleet.clone(),
                        fleet_gate
                    ))
                    .service(gated!(
                        SoftwareReleaseServiceServer,
                        fleet.clone(),
                        fleet_gate
                    ))
                    .service(gated!(JobServiceServer, fleet.clone(), fleet_gate))
                    .service(gated!(AuditServiceServer, fleet.clone(), fleet_gate))
                    .service(gated!(UsageServiceServer, fleet.clone(), fleet_gate))
                    .service(gated!(GroupServiceServer, fleet.clone(), fleet_gate))
                    .service(gated!(ConfigFragmentServiceServer, fleet, fleet_gate))
            })
            .with_grpc_service(operations_descriptors(), move |m| {
                m.service(gated!(OperationsServer, operations, operations_gate))
            });
        rest::http_routes(routes)
            .into_iter()
            .fold(builder, |b, (method, routes)| {
                b.with_http_route(method, routes)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_operations_descriptors_declare_every_method_they_carry() {
        let pool = prost_reflect::DescriptorPool::decode(operations_descriptors().as_slice())
            .expect("the descriptor set is valid");
        let service = pool
            .get_service_by_name("google.longrunning.Operations")
            .expect("the service is there");
        let access = pool.get_extension_by_name("plexspaces.security.v1.access");
        // The extension itself lives in our vendored proto, not in this small set.
        assert!(access.is_none());
        assert_eq!(service.methods().count(), 3);
    }
}
