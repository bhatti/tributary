// SPDX-License-Identifier: AGPL-3.0-or-later

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use metrics_exporter_prometheus::PrometheusBuilder;
use object_store::memory::InMemory;
use object_store::ObjectStore;

use super::*;
use crate::catalog::touch;

/// Holds the listing of the jobs (the slowest part of a rebuild) at a gate.
struct Gate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

/// Sets a flag when dropped: shows that a held listing was cancelled.
struct Cancelled(Arc<AtomicBool>);

impl Drop for Cancelled {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// An in-memory store whose listing of `jobs` can be held at a gate or made to fail, and that
/// counts those listings (one per snapshot load).
#[derive(Default)]
struct Probe {
    inner: InMemory,
    gate: std::sync::Mutex<Option<Arc<Gate>>>,
    fail_jobs: AtomicBool,
    panic_jobs: AtomicBool,
    /// How long reading a job object takes.
    job_read: std::sync::Mutex<std::time::Duration>,
    job_listings: AtomicUsize,
    cancelled: Arc<AtomicBool>,
}

impl std::fmt::Debug for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Probe")
    }
}

impl std::fmt::Display for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Probe")
    }
}

#[tonic::async_trait]
impl ObjectStore for Probe {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let delay = *self.job_read.lock().unwrap();
        if location.as_ref().contains("/jobs/") {
            tokio::time::sleep(delay).await;
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        if prefix.is_some_and(|p| p.as_ref().ends_with("/jobs")) {
            self.job_listings.fetch_add(1, Ordering::SeqCst);
            let gate = self.gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _seen = Cancelled(self.cancelled.clone());
                gate.entered.notify_one();
                gate.release.acquire().await.unwrap().forget();
                self.cancelled.store(false, Ordering::SeqCst);
            }
            assert!(
                !self.panic_jobs.load(Ordering::SeqCst),
                "the listing panicked"
            );
            if self.fail_jobs.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "Probe",
                    source: "listing failed".into(),
                });
            }
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn catalog_over(probe: &Arc<Probe>) -> (Catalog, Store) {
    let store = Store::new(probe.clone(), "tenants/t");
    (Catalog::new(store.clone()), store)
}

fn hold(probe: &Probe) -> Arc<Gate> {
    let gate = Arc::new(Gate::default());
    *probe.gate.lock().unwrap() = Some(gate.clone());
    gate
}

fn open(probe: &Probe, gate: &Gate) {
    *probe.gate.lock().unwrap() = None;
    gate.release.add_permits(1_000);
}

/// Yields to the other tasks until `done`; a bounded wait on a condition, not on time.
async fn until(mut done: impl FnMut() -> bool) {
    for _ in 0..1_000_000 {
        if done() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the condition never held");
}

/// A snapshot that did not exist before the call, or the one served: its catalog generation.
async fn generation_at(catalog: &Catalog, now_ms: u64) -> u64 {
    // A hung heartbeat fails the test here instead of hanging it: paused time runs the bound out
    // as soon as every task is idle.
    tokio::time::timeout(std::time::Duration::from_secs(5), catalog.get(now_ms))
        .await
        .expect("a heartbeat waited for the rebuild")
        .unwrap()
        .generation
}

#[tokio::test(start_paused = true)]
async fn heartbeats_are_served_the_old_snapshot_while_one_rebuild_runs() {
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    touch(&store, "a change").await.unwrap();
    let gate = hold(&probe);
    let before = probe.job_listings.load(Ordering::SeqCst);
    // The first heartbeat past the refresh interval starts the rebuild and does not wait for it.
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    gate.entered.notified().await;
    // The rebuild is stuck in its listing; every other heartbeat is served at once, none starts
    // another.
    for _ in 0..100 {
        assert_eq!(generation_at(&catalog, REFRESH_MS + 1).await, 0);
    }
    // Let any rebuild a heartbeat started run to its listing before counting them.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(probe.job_listings.load(Ordering::SeqCst), before + 1);
    // Released, the rebuilt snapshot replaces the old one for later heartbeats.
    open(&probe, &gate);
    until(|| catalog.served_generation() == Some(1)).await;
    assert_eq!(generation_at(&catalog, REFRESH_MS + 2).await, 1);
}

#[tokio::test(start_paused = true)]
async fn the_first_load_waits_for_the_load_and_runs_once() {
    let probe = Arc::new(Probe::default());
    let gate = hold(&probe);
    let (catalog, _store) = catalog_over(&probe);
    let catalog = Arc::new(catalog);
    let callers: Vec<_> = (0..3)
        .map(|_| {
            let catalog = catalog.clone();
            tokio::spawn(async move { catalog.get(0).await.map(|s| s.generation) })
        })
        .collect();
    gate.entered.notified().await;
    // There is no previous snapshot to serve, so all three are still waiting.
    tokio::task::yield_now().await;
    assert!(callers.iter().all(|c| !c.is_finished()));
    open(&probe, &gate);
    for caller in callers {
        assert_eq!(caller.await.unwrap().unwrap(), 0);
    }
    assert_eq!(probe.job_listings.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_rebuild_outlives_the_heartbeat_that_started_it() {
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    let catalog = Arc::new(catalog);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    touch(&store, "a change").await.unwrap();
    let gate = hold(&probe);
    let request = {
        let catalog = catalog.clone();
        tokio::spawn(async move { catalog.get(REFRESH_MS).await })
    };
    gate.entered.notified().await;
    request.abort();
    // Aborted, or already answered from the old snapshot: either way the request is gone.
    if let Ok(answer) = request.await {
        answer.unwrap();
    }
    open(&probe, &gate);
    until(|| catalog.served_generation() == Some(1)).await;
}

#[tokio::test(start_paused = true)]
async fn dropping_the_catalog_stops_a_running_rebuild() {
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    touch(&store, "a change").await.unwrap();
    let gate = hold(&probe);
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    gate.entered.notified().await;
    assert!(!probe.cancelled.load(Ordering::SeqCst));
    drop(catalog);
    until(|| probe.cancelled.load(Ordering::SeqCst)).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_rebuild_keeps_the_old_snapshot_counts_and_retries_after_an_interval() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let ok = "tributary_catalog_refresh_total{result=\"ok\"}";
    let error = "tributary_catalog_refresh_total{result=\"error\"}";
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    // Both series exist before anything happened.
    assert!(metrics.render().contains(&format!("{ok} 0")));
    assert!(metrics.render().contains(&format!("{error} 0")));
    assert_eq!(generation_at(&catalog, 0).await, 0);
    assert!(metrics.render().contains(&format!("{ok} 1")));
    touch(&store, "a change").await.unwrap();
    probe.fail_jobs.store(true, Ordering::SeqCst);
    let listings = || probe.job_listings.load(Ordering::SeqCst);
    let before = listings();
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    until(|| metrics.render().contains(&format!("{error} 1"))).await;
    // The old snapshot is still served, and the failure is not retried by the next heartbeat.
    assert_eq!(generation_at(&catalog, REFRESH_MS + 1).await, 0);
    tokio::task::yield_now().await;
    assert_eq!(listings(), before + 1);
    // One interval later, with the store back, the rebuild succeeds.
    probe.fail_jobs.store(false, Ordering::SeqCst);
    assert_eq!(generation_at(&catalog, 2 * REFRESH_MS).await, 0);
    until(|| catalog.served_generation() == Some(1)).await;
    assert!(metrics.render().contains(&format!("{ok} 2")));
}

#[tokio::test(start_paused = true)]
async fn the_snapshot_is_trusted_for_a_refresh_interval_and_not_longer() {
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    touch(&store, "a change").await.unwrap();
    let listings = || probe.job_listings.load(Ordering::SeqCst);
    let loaded = listings();
    // Inside the interval nothing is read at all.
    assert_eq!(generation_at(&catalog, REFRESH_MS - 1).await, 0);
    tokio::task::yield_now().await;
    assert_eq!(listings(), loaded);
    // At the interval a rebuild starts, and its result is served from the next heartbeat on.
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    until(|| listings() == loaded + 1).await;
    until(|| catalog.served_generation() == Some(1)).await;
    assert_eq!(generation_at(&catalog, REFRESH_MS + 1).await, 1);
}

#[tokio::test(start_paused = true)]
async fn a_hung_listing_fails_the_rebuild_which_is_counted_and_replaced() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let error = "tributary_catalog_refresh_total{result=\"error\"}";
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    touch(&store, "a change").await.unwrap();
    // The listing of the jobs never answers.
    let gate = hold(&probe);
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    gate.entered.notified().await;
    // Paused time runs on when every task waits: the call timeout passes.
    tokio::time::sleep(crate::log::STORE_CALL_TIMEOUT + std::time::Duration::from_secs(1)).await;
    until(|| metrics.render().contains(&format!("{error} 1"))).await;
    // The single-flight handle is free again: the next interval's heartbeat starts a new rebuild.
    open(&probe, &gate);
    assert_eq!(generation_at(&catalog, 2 * REFRESH_MS).await, 0);
    until(|| catalog.served_generation() == Some(1)).await;
}

#[tokio::test(start_paused = true)]
async fn a_rebuild_of_many_slow_reads_is_cut_off_as_a_whole() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let error = "tributary_catalog_refresh_total{result=\"error\"}";
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    // Each job read is under the call timeout; together they are over the refresh timeout.
    let each = crate::log::STORE_CALL_TIMEOUT / 2;
    let jobs = (REFRESH_TIMEOUT.as_secs() / each.as_secs()) + 2;
    for n in 0..jobs {
        store
            .create(&crate::jobs::job_key(&format!("j{n}")), 1, &Job::default())
            .await
            .unwrap();
    }
    touch(&store, "jobs").await.unwrap();
    *probe.job_read.lock().unwrap() = each;
    let started = tokio::time::Instant::now();
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    tokio::time::sleep(REFRESH_TIMEOUT + std::time::Duration::from_secs(1)).await;
    until(|| metrics.render().contains(&format!("{error} 1"))).await;
    // Not served: the old snapshot stays.
    assert_eq!(catalog.served_generation(), Some(0));
    assert!(started.elapsed() >= REFRESH_TIMEOUT);
}

#[tokio::test(start_paused = true)]
async fn a_rebuild_that_panics_is_counted_and_does_not_block_the_next() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let error = "tributary_catalog_refresh_total{result=\"error\"}";
    let probe = Arc::new(Probe::default());
    let (catalog, store) = catalog_over(&probe);
    assert_eq!(generation_at(&catalog, 0).await, 0);
    touch(&store, "a change").await.unwrap();
    probe.panic_jobs.store(true, Ordering::SeqCst);
    assert_eq!(generation_at(&catalog, REFRESH_MS).await, 0);
    until(|| metrics.render().contains(&format!("{error} 1"))).await;
    probe.panic_jobs.store(false, Ordering::SeqCst);
    assert_eq!(generation_at(&catalog, 2 * REFRESH_MS).await, 0);
    until(|| catalog.served_generation() == Some(1)).await;
}
