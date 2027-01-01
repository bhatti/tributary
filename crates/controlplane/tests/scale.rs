// SPDX-License-Identifier: AGPL-3.0-or-later
//! The Admin API against a fleet of 100,000 nodes and 100,000 jobs on a real node.
//!
//! The cost of a call is what it reads from the object store, so it is counted at the store
//! (objects handed out by listings, objects fetched), not timed: a page must cost the same at
//! 100,000 items as at 2,000, from the first page to the last, and a filtered list must read
//! nothing outside its own collection and tenant.

mod common;

use std::sync::Arc;

use futures::stream::{self, StreamExt};
use tonic::Code;
use tributary_controlplane::admin::Admin;
use tributary_controlplane::Store;
use tributary_proto::fleet::prv::NodeRecord;
use tributary_proto::fleet::v1::job::Spec;
use tributary_proto::fleet::v1::job_service_client::JobServiceClient;
use tributary_proto::fleet::v1::node_service_client::NodeServiceClient;
use tributary_proto::fleet::v1::{
    GetJobRequest, GetNodeRequest, Job, JobState, ListJobsRequest, ListNodesRequest, RestartSpec,
};

use common::{bearer, store_over, Harness, Tap, TENANT};

const BIG: usize = 100_000;
const SMALL: usize = 6_000;
const PAGE: i32 = 100;
/// The most names one call examines (documented in docs/api.md): a selective filter reads a
/// bounded slice per call and hands back a token to continue.
const SCAN_CAP: u64 = 1001;

fn node_id(i: usize) -> String {
    format!("n{i:06}")
}

fn job_id(i: usize) -> String {
    ulid::Ulid::from_parts(i as u64, 0).to_string()
}

async fn seed_nodes(store: &Store, range: std::ops::Range<usize>, revoked_every: usize) {
    stream::iter(range)
        .for_each_concurrent(64, |i| async move {
            let record = NodeRecord {
                node_id: node_id(i),
                secret_hash: "0".repeat(64),
                labels: [("role".to_string(), "edge".to_string())].into(),
                revoked: revoked_every != 0 && i % revoked_every == 0,
                ..Default::default()
            };
            store
                .create(&format!("nodes/{}", node_id(i)), 1, &record)
                .await
                .unwrap();
        })
        .await;
}

async fn seed_jobs(store: &Store, range: std::ops::Range<usize>) {
    stream::iter(range)
        .for_each_concurrent(64, |i| async move {
            let job = Job {
                name: format!("{TENANT}/jobs/{}", job_id(i)),
                state: if i % 1000 == 7 {
                    JobState::JobStateCancelled as i32
                } else {
                    JobState::JobStateRunning as i32
                },
                spec: Some(Spec::Restart(RestartSpec::default())),
                create_time: Some(prost_types::Timestamp {
                    seconds: 1_700_000_000,
                    nanos: 0,
                }),
                ..Default::default()
            };
            store
                .create(&format!("jobs/{}", job_id(i)), 1, &job)
                .await
                .unwrap();
        })
        .await;
}

fn admin(store: Store) -> Admin {
    // The scale tests are not about the quota: give them room.
    Admin::new(store, Arc::new(|| 1_700_000_000_000)).with_quota(1_000_000, 1_000_000)
}

fn nodes_request(size: i32, token: &str, filter: &str) -> ListNodesRequest {
    ListNodesRequest {
        parent: TENANT.into(),
        page_size: size,
        page_token: token.into(),
        filter: filter.into(),
        ..Default::default()
    }
}

/// The cost of the first page and of a page 50 pages in, with the names of the first.
struct Walk {
    first: (u64, u64),
    deep: (u64, u64),
    first_names: Vec<String>,
}

async fn walk_nodes(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    tap: &Tap,
    token: &str,
) -> Walk {
    let (mut page_token, mut pages) = (String::new(), 0);
    let (mut first, mut deep) = ((0, 0), (0, 0));
    let mut first_names = Vec::new();
    loop {
        tap.take_reads();
        let page = client
            .list_nodes(bearer(nodes_request(PAGE, &page_token, ""), token))
            .await
            .unwrap()
            .into_inner();
        let cost = tap.take_reads();
        if pages == 0 {
            first = cost;
            first_names = page.nodes.iter().map(|n| n.name.clone()).collect();
        }
        if pages == 50 {
            deep = cost;
        }
        pages += 1;
        if page.next_page_token.is_empty() || pages > 50 {
            assert!(pages > 50, "the corpus has at least 51 pages");
            return Walk {
                first,
                deep,
                first_names,
            };
        }
        page_token = page.next_page_token;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_of_nodes_costs_the_same_at_one_hundred_thousand_as_at_six_thousand() {
    let tap = Tap::new();
    let store = store_over(&tap);
    seed_nodes(&store, 0..SMALL, 0).await;
    let harness = Harness::start(admin(store.clone())).await;
    let token = harness.token("vera", "viewer");
    let mut client = NodeServiceClient::new(harness.channel().await);
    let small = walk_nodes(&mut client, &tap, &token).await;
    assert!(
        small.first.0 <= 4 * (PAGE as u64 + 1) && small.first.1 <= PAGE as u64 + 1,
        "a first page reads about a page: {:?}",
        small.first
    );

    seed_nodes(&store, SMALL..BIG, 0).await;
    let big = walk_nodes(&mut client, &tap, &token).await;
    assert_eq!(big.first, small.first, "first page: flat in N");
    assert_eq!(big.deep, small.deep, "page 50: flat in N");
    assert_eq!(big.first_names, small.first_names);

    // One node out of 100,000 is one listing entry and one fetch.
    tap.take_reads();
    client
        .get_node(bearer(
            GetNodeRequest {
                name: format!("{TENANT}/nodes/{}", node_id(BIG - 1)),
            },
            &token,
        ))
        .await
        .unwrap();
    let (listed, gets) = tap.take_reads();
    assert!(
        listed <= 2 && gets == 1,
        "get: listed {listed}, gets {gets}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_is_listed_once_in_name_order_and_thirty_calls_agree() {
    let tap = Tap::new();
    let store = store_over(&tap);
    seed_nodes(&store, 0..BIG, 0).await;
    let harness = Harness::start(admin(store)).await;
    let token = harness.token("vera", "viewer");
    let mut client = NodeServiceClient::new(harness.channel().await);

    // Thirty identical calls return the identical first page.
    let mut first: Option<Vec<String>> = None;
    for _ in 0..30 {
        let page = client
            .list_nodes(bearer(nodes_request(PAGE, "", ""), &token))
            .await
            .unwrap()
            .into_inner();
        let names: Vec<String> = page.nodes.into_iter().map(|n| n.name).collect();
        match &first {
            None => first = Some(names),
            Some(f) => assert_eq!(*f, names),
        }
    }
    // A full walk at the largest page size sees every node exactly once, in name order.
    let mut seen = Vec::with_capacity(BIG);
    let mut page_token = String::new();
    loop {
        let page = client
            .list_nodes(bearer(nodes_request(1000, &page_token, ""), &token))
            .await
            .unwrap()
            .into_inner();
        assert!(page.nodes.len() <= 1000);
        seen.extend(page.nodes.into_iter().map(|n| n.name));
        if page.next_page_token.is_empty() {
            break;
        }
        page_token = page.next_page_token;
    }
    let expected: Vec<String> = (0..BIG)
        .map(|i| format!("{TENANT}/nodes/{}", node_id(i)))
        .collect();
    assert_eq!(seen.len(), expected.len());
    assert!(seen == expected, "names are not in order, once each");
    assert_eq!(&seen[..PAGE as usize], &first.unwrap()[..]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_list_reads_a_bounded_slice_of_its_own_collection_only() {
    let tap = Tap::new();
    let acme = store_over(&tap);
    // Another tenant in the same bucket, with nodes of its own.
    let other = Store::new(tap.clone(), "tenants/other");
    seed_nodes(&other, 0..20_000, 0).await;
    // Every 10,000th node of this tenant is revoked: 10 matches among 100,000.
    seed_nodes(&acme, 0..BIG, 10_000).await;
    let harness = Harness::start(admin(acme)).await;
    let token = harness.token("vera", "viewer");
    let mut client = NodeServiceClient::new(harness.channel().await);
    tap.confine_reads_to("tenants/tributary/nodes");

    let (mut page_token, mut found, mut calls) = (String::new(), Vec::new(), 0u32);
    loop {
        tap.take_reads();
        let page = client
            .list_nodes(bearer(
                nodes_request(PAGE, &page_token, "revoked = \"true\""),
                &token,
            ))
            .await
            .unwrap()
            .into_inner();
        let (listed, gets) = tap.take_reads();
        assert!(
            listed <= 3 * SCAN_CAP + 64 && gets <= SCAN_CAP + 1,
            "one call examines a bounded slice: listed {listed}, gets {gets}"
        );
        calls += 1;
        found.extend(page.nodes.into_iter().map(|n| n.name));
        if page.next_page_token.is_empty() {
            break;
        }
        page_token = page.next_page_token;
    }
    assert_eq!(found.len(), 10, "every match, once");
    assert!(
        calls >= 99,
        "a selective filter walks the collection in slices: {calls}"
    );
    assert_eq!(
        tap.outside(),
        0,
        "nothing outside this tenant's nodes was read"
    );

    // Another tenant's name is refused before the store is touched.
    tap.take_reads();
    let refused = client
        .list_nodes(bearer(
            ListNodesRequest {
                parent: "tenants/other".into(),
                ..Default::default()
            },
            &token,
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::NotFound);
    assert_eq!(tap.take_reads(), (0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_of_jobs_costs_the_same_at_one_hundred_thousand_and_gets_stay_bounded() {
    let tap = Tap::new();
    let store = store_over(&tap);
    seed_jobs(&store, 0..SMALL).await;
    // Nodes for the unreached count of GetJob: more than it will read.
    seed_nodes(&store, 0..3_000, 0).await;
    let harness = Harness::start(admin(store.clone())).await;
    let token = harness.token("vera", "viewer");
    let mut client = JobServiceClient::new(harness.channel().await);
    let request = |size: i32, page_token: &str, filter: &str| ListJobsRequest {
        parent: TENANT.into(),
        page_size: size,
        page_token: page_token.into(),
        filter: filter.into(),
        ..Default::default()
    };
    let cost_of_pages = |client: &mut JobServiceClient<tonic::transport::Channel>,
                         tap: Arc<Tap>,
                         token: String| {
        let mut client = client.clone();
        async move {
            let (mut page_token, mut costs, mut names) = (String::new(), Vec::new(), Vec::new());
            for n in 0..51 {
                tap.take_reads();
                let page = client
                    .list_jobs(bearer(request(PAGE, &page_token, ""), &token))
                    .await
                    .unwrap()
                    .into_inner();
                costs.push(tap.take_reads());
                if n == 0 {
                    names = page.jobs.iter().map(|j| j.name.clone()).collect();
                }
                page_token = page.next_page_token;
            }
            (costs[0], costs[50], names)
        }
    };
    let small = cost_of_pages(&mut client, tap.clone(), token.clone()).await;
    seed_jobs(&store, SMALL..BIG).await;
    let big = cost_of_pages(&mut client, tap.clone(), token.clone()).await;
    assert_eq!(big.0, small.0, "first page: flat in N");
    assert_eq!(big.1, small.1, "page 50: flat in N");
    assert_eq!(big.2, small.2);

    // A filter keeps to the jobs collection and a bounded slice per call.
    tap.confine_reads_to("tenants/tributary/job");
    let page_token = String::new();
    tap.take_reads();
    let page = client
        .list_jobs(bearer(
            request(PAGE, &page_token, "state = \"CANCELLED\""),
            &token,
        ))
        .await
        .unwrap()
        .into_inner();
    let (listed, gets) = tap.take_reads();
    assert!(!page.jobs.is_empty());
    assert!(
        listed <= 4 * SCAN_CAP + 64 && gets <= 2 * SCAN_CAP + 2,
        "listed {listed}, gets {gets}"
    );
    assert_eq!(tap.outside(), 0);

    // GetJob counts the nodes the job has not reached over a bounded prefix of the fleet.
    tap.take_reads();
    let job = client
        .get_job(bearer(
            GetJobRequest {
                name: format!("{TENANT}/jobs/{}", job_id(1)),
            },
            &token,
        ))
        .await
        .unwrap()
        .into_inner();
    let (listed, gets) = tap.take_reads();
    assert_eq!(job.unreached, 1000, "capped at the first 1000 nodes");
    assert!(
        listed <= 4 * 1000 + 64 && gets <= 1000 + 8,
        "listed {listed}, gets {gets}"
    );
}
