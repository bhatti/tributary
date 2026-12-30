// SPDX-License-Identifier: AGPL-3.0-or-later
//! The Admin API on a real PlexSpaces node with authentication on: the node, not our code,
//! refuses a call without a token (gRPC `Unauthenticated`, HTTP 401) and one whose role is too
//! low (gRPC `PermissionDenied`, HTTP 403), over both gRPC and REST, and the audit trail names
//! the verified caller.

use std::sync::Arc;

use object_store::memory::InMemory;
use plexspaces_grpc_middleware::jwt::{sign_jwt_with_keypair, JwtClaims};
use plexspaces_grpc_middleware::JwtKeyPair;
use plexspaces_node::NodeBuilder;
use plexspaces_proto::node::v1::SecurityConfig;
use plexspaces_proto::security::v1::JwtConfig;
use tonic::{Code, Request};
use tributary_controlplane::admin::Admin;
use tributary_controlplane::{mount, Store};
use tributary_proto::fleet::v1::audit_service_client::AuditServiceClient;
use tributary_proto::fleet::v1::enrollment_token_service_client::EnrollmentTokenServiceClient;
use tributary_proto::fleet::v1::node_service_client::NodeServiceClient;
use tributary_proto::fleet::v1::{
    CreateEnrollmentTokenRequest, ListAuditEntriesRequest, ListNodesRequest,
};

const TENANT: &str = "tenants/tributary";

fn token(key: &JwtKeyPair, sub: &str, role: &str) -> String {
    let issued = 1_700_000_000;
    sign_jwt_with_keypair(
        key,
        &JwtClaims {
            sub: sub.into(),
            iat: issued,
            exp: issued + 4_000_000_000,
            iss: "plexspaces".into(),
            tenant_id: "tributary".into(),
            roles: vec![role.into()],
            is_admin: role == "admin",
            namespaces: vec!["*".into()],
            ..Default::default()
        },
    )
    .expect("a signing key signs")
}

fn bearer<T>(message: T, token: Option<&str>) -> Request<T> {
    let mut r = Request::new(message);
    if let Some(t) = token {
        r.metadata_mut()
            .insert("authorization", format!("Bearer {t}").parse().unwrap());
    }
    r
}

fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

fn code<T>(r: Result<tonic::Response<T>, tonic::Status>) -> Result<(), Code> {
    r.map(|_| ()).map_err(|s| s.code())
}

#[tokio::test]
async fn the_node_refuses_calls_without_a_token_or_with_too_low_a_role() {
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("jwt-es256.pem");
    let key = JwtKeyPair::load_or_generate(&key_path).unwrap();
    let addr = free_addr();
    let admin = Admin::new(
        Store::new(Arc::new(InMemory::new()), TENANT),
        Arc::new(|| 1),
    );
    let node = Arc::new(
        mount::extend(admin)(
            NodeBuilder::new("auth-e2e")
                .with_shared_db_connection_string(format!("{}/node.db", dir.path().display())),
        )
        .with_listen_addr(addr.clone())
        .build()
        .await,
    );
    let security = SecurityConfig {
        disable_auth: false,
        jwt: Some(JwtConfig {
            private_key_file: key_path.to_string_lossy().to_string(),
            ..Default::default()
        }),
        allow_insecure_node_transport: true,
        ..Default::default()
    };
    let mut spec = node.get_release_spec().await.unwrap_or_default();
    spec.runtime.get_or_insert_with(Default::default).security = Some(security.clone());
    node.set_release_spec(spec).await;
    node.service_locator()
        .register_security_config(security)
        .await
        .expect("the security config is valid");
    let running = {
        let n = node.clone();
        tokio::spawn(async move { n.start().await })
    };
    node.wait_ready().await.expect("the node starts");

    let (viewer, operator, admin_token) = (
        token(&key, "vera", "viewer"),
        token(&key, "otto", "operator"),
        token(&key, "ada", "admin"),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let list = ListNodesRequest {
        parent: TENANT.into(),
        ..Default::default()
    };
    let mint = CreateEnrollmentTokenRequest {
        parent: TENANT.into(),
        ..Default::default()
    };

    // gRPC: no token, a role that is too low, and the right role, for a read and for a change.
    let mut nodes = NodeServiceClient::new(channel.clone());
    assert_eq!(
        code(nodes.list_nodes(bearer(list.clone(), None)).await),
        Err(Code::Unauthenticated)
    );
    assert_eq!(
        code(nodes.list_nodes(bearer(list, Some(&viewer))).await),
        Ok(())
    );
    let mut tokens = EnrollmentTokenServiceClient::new(channel.clone());
    assert_eq!(
        code(
            tokens
                .create_enrollment_token(bearer(mint.clone(), None))
                .await
        ),
        Err(Code::Unauthenticated)
    );
    assert_eq!(
        code(
            tokens
                .create_enrollment_token(bearer(mint.clone(), Some(&viewer)))
                .await
        ),
        Err(Code::PermissionDenied)
    );
    assert_eq!(
        code(
            tokens
                .create_enrollment_token(bearer(mint, Some(&operator)))
                .await
        ),
        Ok(())
    );
    let mut audit = AuditServiceClient::new(channel);
    let ask = ListAuditEntriesRequest {
        parent: TENANT.into(),
        ..Default::default()
    };
    assert_eq!(
        code(
            audit
                .list_audit_entries(bearer(ask.clone(), Some(&operator)))
                .await
        ),
        Err(Code::PermissionDenied)
    );
    let entries = audit
        .list_audit_entries(bearer(ask, Some(&admin_token)))
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert_eq!(entries.len(), 1, "only the allowed change is audited");
    assert_eq!(entries[0].caller, "otto");

    // REST: the same rules through the same node.
    let http = reqwest::Client::new();
    let url = format!("http://{addr}/v1/{TENANT}");
    let status = |r: reqwest::RequestBuilder, t: Option<&str>| {
        let r = match t {
            Some(t) => r.bearer_auth(t),
            None => r,
        };
        async move { r.send().await.unwrap().status().as_u16() }
    };
    assert_eq!(status(http.get(format!("{url}/nodes")), None).await, 401);
    assert_eq!(
        status(http.get(format!("{url}/nodes")), Some(&viewer)).await,
        200
    );
    let post = || {
        http.post(format!("{url}/enrollmentTokens"))
            .json(&serde_json::json!({}))
    };
    assert_eq!(status(post(), None).await, 401);
    assert_eq!(status(post(), Some(&viewer)).await, 403);
    assert_eq!(status(post(), Some(&operator)).await, 200);

    running.abort();
}
