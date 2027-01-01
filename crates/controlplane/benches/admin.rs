// SPDX-License-Identifier: AGPL-3.0-or-later

//! Admin API read cost: a page of `ListNodes` and a `GetNode` on an in-memory store.
//!
//! `cargo bench -p tributary-controlplane --bench admin` (`SIZES=100000,500000` by default)
//! enrolls that many nodes, then times sequential calls of the same service the REST routes and
//! the CLI use, without a network, and counts heap allocations per call with a counting global
//! allocator (a current-thread runtime keeps the counts to the call). The store layout is the
//! one `tests/scale.rs` meters: that test counts store reads and shows they do not grow with the
//! fleet; this bench adds the time.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use object_store::memory::InMemory;
use tonic::Request;
use tributary_controlplane::admin::Admin;
use tributary_controlplane::Store;
use tributary_proto::fleet::prv::NodeRecord;
use tributary_proto::fleet::v1::node_service_server::NodeService;
use tributary_proto::fleet::v1::{GetNodeRequest, ListNodesRequest};

const TENANT: &str = "tenants/acme";
const PAGE: i32 = 100;
const CALLS: usize = 300;
/// Pages walked before the "deep page" is measured.
const DEEP: usize = 50;

struct Counting;

static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

// SAFETY: forwards every call to the system allocator unchanged and only adds to counters.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract; it is passed through.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `alloc` above with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn node_id(i: usize) -> String {
    format!("n{i:07}")
}

async fn seed(store: &Store, n: usize) {
    stream::iter(0..n)
        .for_each_concurrent(64, |i| async move {
            let record = NodeRecord {
                node_id: node_id(i),
                secret_hash: "0".repeat(64),
                labels: [("role".to_string(), "edge".to_string())].into(),
                ..Default::default()
            };
            store
                .create(&format!("nodes/{}", node_id(i)), 1, &record)
                .await
                .unwrap();
        })
        .await;
}

fn list(token: &str) -> Request<ListNodesRequest> {
    Request::new(ListNodesRequest {
        parent: TENANT.into(),
        page_size: PAGE,
        page_token: token.into(),
        ..Default::default()
    })
}

struct Cost {
    p50_us: f64,
    p99_us: f64,
    allocs: f64,
    kib: f64,
}

/// Runs `call` `CALLS` times in sequence and reports its latency and allocations per call.
async fn measure<F, Fut>(mut call: F) -> Cost
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut lat: Vec<Duration> = Vec::with_capacity(CALLS);
    let (a0, b0) = (
        ALLOCS.load(Ordering::Relaxed),
        BYTES.load(Ordering::Relaxed),
    );
    for i in 0..CALLS {
        let t = Instant::now();
        call(i).await;
        lat.push(t.elapsed());
    }
    let (a1, b1) = (
        ALLOCS.load(Ordering::Relaxed),
        BYTES.load(Ordering::Relaxed),
    );
    lat.sort();
    let at = |q: f64| lat[((lat.len() as f64 * q) as usize).min(lat.len() - 1)].as_secs_f64() * 1e6;
    Cost {
        p50_us: at(0.5),
        p99_us: at(0.99),
        allocs: (a1 - a0) as f64 / CALLS as f64,
        kib: (b1 - b0) as f64 / CALLS as f64 / 1024.0,
    }
}

fn row(case: &str, n: usize, c: &Cost) {
    println!(
        "{case:12} nodes={n:7} p50={:>9.1}us  p99={:>9.1}us  {:>8.0} allocs/call  {:>8.1} KiB/call",
        c.p50_us, c.p99_us, c.allocs, c.kib
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let sizes: Vec<usize> = std::env::var("SIZES")
        .unwrap_or_else(|_| "100000,500000".into())
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    // The request check every Admin call runs first, alone: what part of `get` it is.
    let request = GetNodeRequest {
        name: format!("{TENANT}/nodes/{}", node_id(0)),
    };
    row(
        "validate",
        0,
        &measure(|_| async {
            tributary_config::first_violated_field("tributary.fleet.v1.GetNodeRequest", &request)
                .unwrap();
        })
        .await,
    );
    for n in sizes {
        let store = Store::new(Arc::new(InMemory::new()), TENANT);
        seed(&store, n).await;
        let admin = Admin::new(store, Arc::new(|| 1_700_000_000_000));

        row(
            "list first",
            n,
            &measure(|_| async {
                let page = admin.list_nodes(list("")).await.unwrap().into_inner();
                assert_eq!(page.nodes.len(), PAGE as usize);
            })
            .await,
        );

        let mut token = String::new();
        for _ in 0..DEEP {
            token = admin
                .list_nodes(list(&token))
                .await
                .unwrap()
                .into_inner()
                .next_page_token;
        }
        row(
            "list deep",
            n,
            &measure(|_| async {
                let page = admin.list_nodes(list(&token)).await.unwrap().into_inner();
                assert_eq!(page.nodes.len(), PAGE as usize);
            })
            .await,
        );

        row(
            "get",
            n,
            &measure(|i| {
                let admin = &admin;
                async move {
                    // Spread over the fleet so no call is a repeat of the last.
                    let id = node_id(i.wrapping_mul(7_919) % n);
                    let node = admin
                        .get_node(Request::new(GetNodeRequest {
                            name: format!("{TENANT}/nodes/{id}"),
                        }))
                        .await
                        .unwrap()
                        .into_inner();
                    assert!(node.name.ends_with(&id));
                }
            })
            .await,
        );
    }
}
