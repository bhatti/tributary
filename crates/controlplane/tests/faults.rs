// SPDX-License-Identifier: AGPL-3.0-or-later
//! A failed read is a failure, never an empty value: the store answers one read with EIO and the
//! code that was about to change what it read refuses, writes nothing and leaves the stored bytes
//! as they were.

mod common;

use std::sync::Arc;

use tonic::Code;
use tributary_controlplane::admin::Admin;
use tributary_controlplane::identity;
use tributary_proto::fleet::prv::NodeRecord;
use tributary_proto::fleet::v1::node_service_client::NodeServiceClient;
use tributary_proto::fleet::v1::RevokeNodeRequest;

use common::{bearer, store_over, Harness, Tap, TENANT};

fn record() -> NodeRecord {
    NodeRecord {
        node_id: "n1".into(),
        secret_hash: "a".repeat(64),
        labels: [("role".to_string(), "edge".to_string())].into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_fails_never_becomes_a_write_of_an_empty_node() {
    let tap = Tap::new();
    let store = store_over(&tap);
    store.create("nodes/n1", 1, &record()).await.unwrap();
    let harness = Harness::start(Admin::new(store.clone(), Arc::new(|| 1_000))).await;
    let mut nodes = NodeServiceClient::new(harness.channel().await);
    let operator = harness.token("otto", "operator");
    tap.take_writes();

    // The read of the node record fails once, in the middle of a revoke.
    tap.fail_next_get_of("nodes/n1");
    let failed = nodes
        .revoke_node(bearer(
            RevokeNodeRequest {
                name: format!("{TENANT}/nodes/n1"),
                request_id: ulid::Ulid::new().to_string(),
            },
            &operator,
        ))
        .await
        .unwrap_err();
    assert_eq!(failed.code(), Code::Internal);
    let writes = tap.take_writes();
    assert!(
        writes.iter().all(|w| !w.contains("/nodes/")),
        "the node record was written after a failed read: {writes:?}"
    );
    let (version, stored) = store
        .latest::<NodeRecord>("nodes/n1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (version, stored),
        (1, record()),
        "stored bytes are unchanged"
    );

    // The same call without the fault revokes it (the fault, not the request, was the problem).
    nodes
        .revoke_node(bearer(
            RevokeNodeRequest {
                name: format!("{TENANT}/nodes/n1"),
                request_id: ulid::Ulid::new().to_string(),
            },
            &operator,
        ))
        .await
        .unwrap();
    let (version, stored) = store
        .latest::<NodeRecord>("nodes/n1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(version, 2);
    assert!(stored.revoked);
}

#[tokio::test]
async fn enrollment_that_cannot_read_its_token_creates_no_node() {
    let tap = Tap::new();
    let store = store_over(&tap);
    let token = identity::create_token(&store, Default::default(), 1_000, 60_000, 0)
        .await
        .unwrap();
    tap.take_writes();
    tap.fail_next_get_of("/tokens/");
    let refused = identity::enroll(&store, &token, "n2", 2_000).await;
    assert!(
        matches!(refused, Err(identity::IdentityError::Store(_))),
        "{refused:?}"
    );
    assert!(
        tap.take_writes().is_empty(),
        "a failed read of the token wrote something"
    );
    assert!(store
        .latest::<NodeRecord>("nodes/n2")
        .await
        .unwrap()
        .is_none());
    // The token was not spent by the failure: the retry enrolls.
    identity::enroll(&store, &token, "n2", 3_000).await.unwrap();
}
