// SPDX-License-Identifier: AGPL-3.0-or-later
//! The Admin API contract on a real node: typed errors with the request id, throttling with a
//! retry hint and a counter, a size cap on every message, strict JSON on REST writes, and one
//! request id in the response, the audit trail and the log.

mod common;

use std::sync::{Arc, Mutex, OnceLock};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tonic::Code;
use tracing_subscriber::fmt::MakeWriter;
use tributary_controlplane::admin::Admin;
use tributary_controlplane::apierr::detail_of;
use tributary_proto::common::v1::ErrorReason;
use tributary_proto::fleet::v1::audit_service_client::AuditServiceClient;
use tributary_proto::fleet::v1::node_service_client::NodeServiceClient;
use tributary_proto::fleet::v1::{ListAuditEntriesRequest, ListNodesRequest};

use common::{bearer, store_over, Harness, Tap, TENANT};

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

/// The process-wide subscriber and recorder, installed once for every test of this binary.
fn observe() -> &'static (Captured, PrometheusHandle) {
    static OBSERVE: OnceLock<(Captured, PrometheusHandle)> = OnceLock::new();
    OBSERVE.get_or_init(|| {
        let logs = Captured::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::INFO)
                .with_ansi(false)
                .with_writer(logs.clone())
                .finish(),
        )
        .expect("this binary owns the global subscriber");
        let metrics = PrometheusBuilder::new()
            .install_recorder()
            .expect("one recorder");
        (logs, metrics)
    })
}

fn fixed_clock() -> tributary_controlplane::admin::Clock {
    Arc::new(|| 1_700_000_000_000)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tenant_over_its_quota_is_told_when_to_come_back_and_it_is_counted() {
    let (_, metrics) = observe();
    // Burst of 3, one request a second, and a clock that does not move: no refill.
    let admin = Admin::new(store_over(&Tap::new()), fixed_clock()).with_quota(1, 3);
    let harness = Harness::start(admin).await;
    let viewer = harness.token("vera", "viewer");
    let mut nodes = NodeServiceClient::new(harness.channel().await);
    let list = || {
        bearer(
            ListNodesRequest {
                parent: TENANT.into(),
                ..Default::default()
            },
            &viewer,
        )
    };
    for _ in 0..3 {
        nodes.list_nodes(list()).await.unwrap();
    }
    let throttled = nodes.list_nodes(list()).await.unwrap_err();
    assert_eq!(throttled.code(), Code::ResourceExhausted);
    let detail = detail_of(&throttled).expect("a typed error");
    assert_eq!(detail.reason(), ErrorReason::ErrorReasonThrottled);
    let retry = detail.retry_after.expect("a retry hint");
    assert!(retry.seconds >= 1 || retry.nanos > 0);
    assert!(!detail.request_id.is_empty());
    assert_eq!(
        throttled
            .metadata()
            .get("x-request-id")
            .unwrap()
            .to_str()
            .unwrap(),
        detail.request_id,
        "the header and the detail carry the same id"
    );

    // REST: 429 and a Retry-After header, and the same typed body.
    let r = reqwest::Client::new()
        .get(harness.url("/nodes"))
        .bearer_auth(&viewer)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 429);
    let after: u64 = r.headers()["retry-after"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(after >= 1);
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(body["details"][0]["reason"], "ERROR_REASON_THROTTLED");

    let rendered = metrics.render();
    assert!(
        rendered.contains(
            "tributary_admin_throttled_total{method=\"/tributary.fleet.v1.NodeService/ListNodes\"}"
        ),
        "{rendered}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_over_the_size_cap_is_refused_with_a_typed_error_over_grpc_and_rest() {
    let admin = Admin::new(store_over(&Tap::new()), fixed_clock()).with_quota(1_000, 1_000);
    let harness = Harness::start(admin).await;
    let viewer = harness.token("vera", "viewer");
    let operator = harness.token("otto", "operator");
    let mut nodes = NodeServiceClient::new(harness.channel().await);
    let refused = nodes
        .list_nodes(bearer(
            ListNodesRequest {
                parent: TENANT.into(),
                filter: "x".repeat(5 * 1024 * 1024),
                ..Default::default()
            },
            &viewer,
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(
        detail_of(&refused).unwrap().reason(),
        ErrorReason::ErrorReasonTooLarge
    );
    assert!(!refused.message().contains("xxxx"), "no input is echoed");

    let r = reqwest::Client::new()
        .post(harness.url("/softwareReleases"))
        .bearer_auth(&operator)
        .body(format!(
            "{{\"version\":\"{}\"}}",
            "y".repeat(4 * 1024 * 1024 + 16)
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 413);
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(body["details"][0]["reason"], "ERROR_REASON_TOO_LARGE");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_writes_refuse_a_field_this_version_does_not_know() {
    let admin = Admin::new(store_over(&Tap::new()), fixed_clock()).with_quota(1_000, 1_000);
    let harness = Harness::start(admin).await;
    let operator = harness.token("otto", "operator");
    let http = reqwest::Client::new();
    for path in [
        "/softwareReleases",
        "/enrollmentTokens",
        "/jobs",
        "/groups",
        "/configFragments",
    ] {
        let r = http
            .post(harness.url(path))
            .bearer_auth(&operator)
            .json(&serde_json::json!({ "fieldFromTheFuture": 1 }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.status().as_u16(),
            400,
            "POST {path} accepted an unknown field"
        );
        let body: serde_json::Value = r.json().await.unwrap();
        assert_eq!(
            body["details"][0]["reason"], "ERROR_REASON_INVALID_ARGUMENT",
            "{path}"
        );
        assert!(
            !body.to_string().contains("fieldFromTheFuture"),
            "{path} echoed the field"
        );
    }
    // The same body without the unknown field is accepted (the refusal was about the field).
    let r = http
        .post(harness.url("/enrollmentTokens"))
        .bearer_auth(&operator)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_request_id_names_the_response_the_audit_entry_and_the_log_line() {
    let (logs, _) = observe();
    let admin = Admin::new(store_over(&Tap::new()), fixed_clock()).with_quota(1_000, 1_000);
    let harness = Harness::start(admin).await;
    let (operator, admin_token) = (
        harness.token("otto", "operator"),
        harness.token("ada", "admin"),
    );
    let http = reqwest::Client::new();
    let id = ulid::Ulid::new().to_string();
    let r = http
        .post(harness.url("/enrollmentTokens"))
        .bearer_auth(&operator)
        .header("x-request-id", &id)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200);
    assert_eq!(r.headers()["x-request-id"], id.as_str());

    let mut audit = AuditServiceClient::new(harness.channel().await);
    let entries = audit
        .list_audit_entries(bearer(
            ListAuditEntriesRequest {
                parent: TENANT.into(),
                ..Default::default()
            },
            &admin_token,
        ))
        .await
        .unwrap()
        .into_inner()
        .entries;
    assert!(
        entries
            .iter()
            .any(|e| e.request_id == id && e.caller == "otto"),
        "the audit entry carries the id: {entries:?}"
    );
    let logged = String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned();
    assert!(
        logged
            .lines()
            .any(|l| l.contains(&id) && l.contains("admin mutation")),
        "the log line carries the id"
    );

    // An id that is not a ULID is replaced, never trusted into the audit trail.
    let r = http
        .get(harness.url("/nodes"))
        .bearer_auth(&operator)
        .header("x-request-id", "not a ulid; drop table")
        .send()
        .await
        .unwrap();
    let echoed = r.headers()["x-request-id"].to_str().unwrap().to_owned();
    assert!(ulid::Ulid::from_string(&echoed).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_token_and_a_token_of_another_key_are_refused() {
    let admin = Admin::new(store_over(&Tap::new()), fixed_clock()).with_quota(1_000, 1_000);
    let harness = Harness::start(admin).await;
    let other_dir = tempfile::tempdir().unwrap();
    let other_key =
        plexspaces_grpc_middleware::JwtKeyPair::load_or_generate(&other_dir.path().join("k.pem"))
            .unwrap();
    let http = reqwest::Client::new();
    let status = |token: String| {
        let http = http.clone();
        let url = harness.url("/nodes");
        async move {
            http.get(url)
                .bearer_auth(token)
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }
    };
    let valid = harness.token("vera", "viewer");
    assert_eq!(status(valid.clone()).await, 200);
    assert_eq!(
        status(common::token_expiring(
            &harness.key,
            "vera",
            "viewer",
            1_700_000_100
        ))
        .await,
        401,
        "an expired token"
    );
    assert_eq!(
        status(common::token(&other_key, "vera", "viewer")).await,
        401,
        "a token signed by another key"
    );
    // A token whose payload was changed after signing (role raised) fails its signature.
    let mut parts: Vec<String> = valid.split('.').map(str::to_owned).collect();
    let operator = harness.token("vera", "operator");
    parts[1] = operator.split('.').nth(1).unwrap().to_owned();
    assert_eq!(status(parts.join(".")).await, 401, "a tampered payload");
}
