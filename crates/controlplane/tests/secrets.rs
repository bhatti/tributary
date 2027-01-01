// SPDX-License-Identifier: AGPL-3.0-or-later
//! Secrets never leave through the API, the logs or the metrics.
//!
//! Sentinels are planted where an implementation could leak them: the JWT signing key (a slice of
//! the PEM on disk), an API token, and an enrollment token. They are then sent back to the server
//! in every place a request carries text (names, filters, page tokens, unknown field names, a bad
//! body, a bad bearer token), through gRPC and REST, together with a store failure and an
//! oversize message. No response body, no captured log line and no metric may contain one.

mod common;

use std::sync::{Arc, Mutex};

use metrics_exporter_prometheus::PrometheusBuilder;
use tracing_subscriber::fmt::MakeWriter;
use tributary_controlplane::admin::Admin;
use tributary_proto::fleet::v1::node_service_client::NodeServiceClient;
use tributary_proto::fleet::v1::{GetNodeRequest, ListNodesRequest, ListSoftwareReleasesRequest};

use common::{bearer, store_over, Harness, Tap, TENANT};

// A well-formed resource name is the one piece of request text an error repeats (it names the
// resource that was not found), so the name probes end in a character no node id may hold.

/// A response as the client sees it: headers and body.
async fn whole(r: reqwest::Response) -> String {
    let headers = format!("{:?}", r.headers());
    format!("{headers} {}", r.text().await.unwrap())
}

/// Everything the subscriber wrote.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_secret_appears_in_a_response_a_log_line_or_a_metric_on_any_error_path() {
    let logs = Captured::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(logs.clone())
            .finish(),
    )
    .expect("this test binary owns the global subscriber");
    let metrics = PrometheusBuilder::new()
        .install_recorder()
        .expect("one recorder");

    let tap = Tap::new();
    let store = store_over(&tap);
    let harness = Harness::start(
        Admin::new(store.clone(), Arc::new(|| 1_700_000_000_000)).with_quota(1_000_000, 1_000_000),
    )
    .await;
    let http = reqwest::Client::new();
    let operator = harness.token("otto", "operator");
    let viewer = harness.token("vera", "viewer");

    // The sentinels. The key one is key material from the PEM on disk; the enrollment token is the
    // one-time secret the leader just issued.
    let key_slice: String = harness
        .key_pem
        .lines()
        .filter(|l| !l.starts_with("-----") && l.len() >= 24)
        .nth(1)
        .expect("a PEM body line")
        .chars()
        .take(24)
        .collect();
    let issued: serde_json::Value = http
        .post(harness.url("/enrollmentTokens"))
        .bearer_auth(&operator)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let enrollment = issued["token"]
        .as_str()
        .expect("the token is returned once")
        .to_owned();
    let api_signature = viewer.rsplit('.').next().unwrap().to_owned();
    let sentinels = [
        ("jwt key", key_slice),
        ("enrollment token", enrollment),
        ("api token", viewer.clone()),
        ("api token signature", api_signature),
    ];

    // Everything the client was shown on an error path.
    let shown = std::cell::RefCell::new(String::new());
    let absorb = |what: &str, text: String| {
        shown.borrow_mut().push_str(&format!("\n[{what}] {text}"));
    };

    let mut nodes = NodeServiceClient::new(harness.channel().await);
    let mut software =
        tributary_proto::fleet::v1::software_release_service_client::SoftwareReleaseServiceClient::new(
            harness.channel().await,
        );
    for (what, secret) in &sentinels {
        // Over gRPC: the secret as a name, a filter value, a filter field, a page token.
        let e = nodes
            .get_node(bearer(
                GetNodeRequest {
                    name: format!("{TENANT}/nodes/{secret}!"),
                },
                &viewer,
            ))
            .await
            .unwrap_err();
        absorb(&format!("grpc name {what}"), format!("{e:?}"));
        let e = nodes
            .list_nodes(bearer(
                ListNodesRequest {
                    parent: TENANT.into(),
                    filter: format!("labels.role = \"{secret}\" AND {secret} = \"x\""),
                    ..Default::default()
                },
                &viewer,
            ))
            .await
            .unwrap_err();
        absorb(&format!("grpc filter {what}"), format!("{e:?}"));
        let e = nodes
            .list_nodes(bearer(
                ListNodesRequest {
                    parent: TENANT.into(),
                    page_token: secret.clone(),
                    ..Default::default()
                },
                &viewer,
            ))
            .await
            .unwrap_err();
        absorb(&format!("grpc page token {what}"), format!("{e:?}"));
        let e = software
            .list_software_releases(bearer(
                ListSoftwareReleasesRequest {
                    parent: TENANT.into(),
                    order_by: secret.clone(),
                    ..Default::default()
                },
                &viewer,
            ))
            .await
            .unwrap_err();
        absorb(&format!("grpc order_by {what}"), format!("{e:?}"));

        // A bearer token that is not valid, and one the caller may not use.
        let e = nodes
            .list_nodes(bearer(
                ListNodesRequest {
                    parent: TENANT.into(),
                    ..Default::default()
                },
                secret,
            ))
            .await;
        if let Err(e) = e {
            absorb(&format!("grpc bad bearer {what}"), format!("{e:?}"));
        }

        // Over REST: in the path, the query, an unknown field name, an invalid value, a body that
        // is not JSON.
        for (label, request) in [
            ("path", http.get(harness.url(&format!("/nodes/{secret}!")))),
            (
                "query",
                http.get(harness.url(&format!("/nodes?filter={secret}&pageToken={secret}"))),
            ),
            (
                "unknown field",
                http.post(harness.url("/softwareReleases"))
                    .json(&serde_json::json!({ secret.as_str(): 1 })),
            ),
            (
                "invalid value",
                http.post(harness.url("/softwareReleases"))
                    .json(&serde_json::json!({ "version": secret, "sha256": secret })),
            ),
            (
                "not json",
                http.post(harness.url("/softwareReleases"))
                    .body(format!("{{ \"version\": {secret}")),
            ),
        ] {
            let r = request.bearer_auth(&operator).send().await.unwrap();
            assert!(
                r.status().is_client_error(),
                "{what} {label}: {}",
                r.status()
            );
            absorb(&format!("rest {label} {what}"), whole(r).await);
        }
        let r = http
            .get(harness.url("/nodes"))
            .bearer_auth(secret)
            .send()
            .await
            .unwrap();
        // The API token itself is the one value that is a valid bearer token.
        let expected = if *what == "api token" { 200 } else { 401 };
        assert_eq!(r.status().as_u16(), expected, "{what} as a bearer token");
        absorb(&format!("rest bad bearer {what}"), whole(r).await);
    }

    // An oversize body that carries the secrets, and a store that fails with a path in its error.
    let big = format!(
        "{{\"version\": \"{}\"}}",
        sentinels[1]
            .1
            .repeat(4 * 1024 * 1024 / sentinels[1].1.len() + 16)
    );
    let r = http
        .post(harness.url("/softwareReleases"))
        .bearer_auth(&operator)
        .body(big)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 413);
    absorb("oversize", whole(r).await);

    // A node that exists, then a read of it that fails with EIO.
    store
        .create(
            "nodes/n1",
            1,
            &tributary_proto::fleet::prv::NodeRecord {
                node_id: "n1".into(),
                secret_hash: "0".repeat(64),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tap.fail_next_get_of("nodes/n1");
    let e = nodes
        .get_node(bearer(
            GetNodeRequest {
                name: format!("{TENANT}/nodes/n1"),
            },
            &viewer,
        ))
        .await
        .unwrap_err();
    assert_eq!(e.code(), tonic::Code::Internal);
    absorb("store failure", format!("{e:?}"));
    for leaked in ["EIO", "Input/output", "os error", "Tap", "nodes/n1/"] {
        assert!(
            !shown.borrow().contains(leaked),
            "a store failure reached the client: {leaked}"
        );
    }

    // The leader's side of enrollment: a wrong token is refused without echoing it.
    let leader_error =
        tributary_controlplane::identity::enroll(&store, &sentinels[1].1, "n2", 1_700_000_000_000)
            .await;
    absorb("enroll", format!("{leader_error:?}"));
    let wrong = tributary_controlplane::identity::enroll(
        &store,
        "01HZZZZZZZZZZZZZZZZZZZZZZZ.sentinel",
        "n3",
        1,
    )
    .await;
    absorb("enroll wrong", format!("{wrong:?}"));

    let shown = shown.into_inner();
    let logged = String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned();
    let rendered = metrics.render();
    assert!(!logged.is_empty(), "the subscriber saw the server's logs");
    assert!(
        !rendered.is_empty(),
        "the recorder saw the server's metrics"
    );
    for (what, secret) in &sentinels {
        for (where_, text) in [
            ("a response", &shown),
            ("a log line", &logged),
            ("the metrics", &rendered),
        ] {
            // The enrollment token legitimately appears in the one success response that issued it.
            assert!(
                !text.contains(secret.as_str()),
                "the {what} appears in {where_}"
            );
        }
    }
}
