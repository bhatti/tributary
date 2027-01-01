// SPDX-License-Identifier: AGPL-3.0-or-later

//! The catalog a heartbeat decides from, held in memory.
//!
//! Theory of operation. Groups, the fragment versions they pin, which groups' releases are
//! paused, and the live jobs change on an operator's schedule; heartbeats arrive many thousands
//! of times a second. So a replica keeps one immutable [`Snapshot`] and every heartbeat reads it
//! without touching the store. Every write that changes the catalog appends a marker
//! (`catalog::touch`), whose version is the catalog generation; at most once per
//! [`REFRESH_MS`] a replica reads the newest marker version (one small listing) and rebuilds
//! the snapshot only when it moved. Staleness is therefore bounded by `REFRESH_MS` on a replica
//! that did not take the write. The generation is read before the data, so a snapshot labelled
//! `g` holds at least what generation `g` made visible. The composed config of a node is cached
//! per class, because it depends only on the groups that select the node and its capabilities,
//! not on which node it is: a fleet of a million nodes has a handful of classes.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use tributary_config::{preview, to_yaml};
use tributary_kernel::{matches, NodeAttributes};
use tributary_proto::config::v1::Capability;
use tributary_proto::fleet::prv::DesiredConfig;
use tributary_proto::fleet::v1::{ConfigFragmentVersion, Group, Job, JobState};

use crate::catalog::{fragment_key, generation, get_software, groups_with_versions, short};
use crate::{sha256_hex, Store, StoreError};

/// How long a replica trusts its snapshot before asking whether the catalog moved.
pub(crate) const REFRESH_MS: u64 = 1_000;

/// The longest one refresh may take as a whole. Each store call has its own timeout; a refresh
/// makes one read per stored job, so this bounds the sum.
pub(crate) const REFRESH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// Why a node's config could not be composed.
#[derive(Debug)]
pub(crate) enum DesiredError {
    /// Selectors, fragments or software did not compose.
    Compose(String),
    /// The store failed.
    Store(StoreError),
}

impl From<StoreError> for DesiredError {
    fn from(e: StoreError) -> Self {
        DesiredError::Store(e)
    }
}

/// What decides a node's composed config: the groups that select it (in order) and its roles.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Class {
    groups: Vec<String>,
    capabilities: Vec<i32>,
}

/// An immutable view of the catalog at one generation.
pub(crate) struct Snapshot {
    generation: u64,
    groups: Vec<Group>,
    /// Each group's version in its log, by group name: orders a group's releases, which their
    /// etags (digests) cannot.
    revisions: HashMap<String, u64>,
    versions: Vec<ConfigFragmentVersion>,
    paused: HashSet<String>,
    jobs: Vec<Job>,
    classes: Mutex<HashMap<Class, Option<Arc<DesiredConfig>>>>,
}

impl Snapshot {
    async fn load(store: &Store, generation: u64) -> Result<Self, StoreError> {
        let found = groups_with_versions(store).await?;
        let revisions = found.iter().map(|(v, g)| (g.name.clone(), *v)).collect();
        let groups: Vec<Group> = found.into_iter().map(|(_, g)| g).collect();
        let mut versions: Vec<ConfigFragmentVersion> = Vec::new();
        for g in &groups {
            for r in &g.fragments {
                if versions.iter().any(|v| v.name == r.fragment_version) {
                    continue;
                }
                if let Some((_, v)) = store
                    .latest::<ConfigFragmentVersion>(&fragment_key(&r.fragment_version))
                    .await?
                {
                    versions.push(v);
                }
            }
        }
        let mut paused = HashSet::new();
        for g in &groups {
            if crate::release::paused(store, short(&g.name)).await? {
                paused.insert(short(&g.name).to_owned());
            }
        }
        let mut jobs = Vec::new();
        for id in store.children("jobs").await? {
            if let Some((_, op)) = store.latest::<Job>(&crate::jobs::job_key(&id)).await? {
                if op.state != JobState::JobStateCancelled as i32 {
                    jobs.push(op);
                }
            }
        }
        Ok(Self {
            generation,
            groups,
            revisions,
            versions,
            paused,
            jobs,
            classes: Mutex::new(HashMap::new()),
        })
    }

    /// The version of group `name` in its log, as this snapshot holds it (0 if it has none).
    pub(crate) fn revision(&self, name: &str) -> u64 {
        self.revisions.get(name).copied().unwrap_or(0)
    }

    /// Whether the release of group `name` is paused (the scheduler grants nothing then).
    pub(crate) fn is_paused(&self, name: &str) -> bool {
        self.paused.contains(short(name))
    }

    /// Jobs that have not been cancelled and have not expired at `now_ms`.
    pub(crate) fn active_jobs(&self, now_ms: u64) -> impl Iterator<Item = &Job> {
        self.jobs
            .iter()
            .filter(move |op| now_ms < crate::jobs::expires_ms(op))
    }

    /// The config a node with these attributes and roles should run, composed once per class.
    /// `None` when no group selects it.
    pub(crate) async fn desired(
        &self,
        store: &Store,
        attrs: &NodeAttributes,
        capabilities: &[Capability],
    ) -> Result<Option<Arc<DesiredConfig>>, DesiredError> {
        let mut selected = Vec::new();
        for g in &self.groups {
            let selector = g.selector.clone().unwrap_or_default();
            if matches(&selector, attrs).map_err(|e| DesiredError::Compose(e.to_string()))? {
                selected.push(g.name.clone());
            }
        }
        let mut caps: Vec<i32> = capabilities.iter().map(|c| *c as i32).collect();
        caps.sort_unstable();
        let class = Class {
            groups: selected,
            capabilities: caps,
        };
        if let Some(hit) = self
            .classes
            .lock()
            .map_err(|_| DesiredError::Compose("class cache poisoned".into()))?
            .get(&class)
        {
            return Ok(hit.clone());
        }
        let composed = self
            .compose(store, attrs, capabilities)
            .await?
            .map(Arc::new);
        self.classes
            .lock()
            .map_err(|_| DesiredError::Compose("class cache poisoned".into()))?
            .insert(class, composed.clone());
        Ok(composed)
    }

    async fn compose(
        &self,
        store: &Store,
        attrs: &NodeAttributes,
        capabilities: &[Capability],
    ) -> Result<Option<DesiredConfig>, DesiredError> {
        let p = preview(attrs, capabilities, &self.groups, &self.versions)
            .map_err(|e| DesiredError::Compose(e.to_string()))?;
        let Some(primary) = p.matched_groups.first() else {
            return Ok(None);
        };
        let fragment_versions = self
            .groups
            .iter()
            .filter(|g| p.matched_groups.contains(&g.name))
            .flat_map(|g| g.fragments.iter().map(|r| r.fragment_version.clone()))
            .collect();
        let group = self
            .groups
            .iter()
            .find(|g| &g.name == primary)
            .cloned()
            .ok_or_else(|| DesiredError::Compose("matched group vanished".into()))?;
        let config = p.config.unwrap_or_default();
        let yaml = to_yaml(&config);
        let sha256 = sha256_hex(yaml.as_bytes());
        let software = if group.desired_software_version.is_empty() {
            None
        } else {
            let version = &group.desired_software_version;
            Some(get_software(store, version).await?.ok_or_else(|| {
                DesiredError::Compose(format!("software version '{version}' is not registered"))
            })?)
        };
        Ok(Some(DesiredConfig {
            group: Some(group),
            yaml,
            sha256,
            config: Some(config),
            fragment_versions,
            software,
        }))
    }
}

/// The part of a [`Catalog`] a background rebuild shares with its callers.
struct Shared {
    store: Store,
    /// The newest snapshot and the time its catalog generation was last checked.
    current: RwLock<Option<(Arc<Snapshot>, u64)>>,
    /// Serializes the first load, which has no previous snapshot to serve meanwhile.
    first_load: tokio::sync::Mutex<()>,
}

impl Shared {
    fn fresh(&self, now_ms: u64) -> Option<Arc<Snapshot>> {
        let current = self.current.read().ok()?;
        let (snapshot, checked) = current.as_ref()?;
        (now_ms.saturating_sub(*checked) < REFRESH_MS).then(|| snapshot.clone())
    }

    fn previous(&self) -> Option<Arc<Snapshot>> {
        self.current
            .read()
            .ok()
            .and_then(|c| c.as_ref().map(|(s, _)| s.clone()))
    }

    fn publish(&self, snapshot: &Arc<Snapshot>, checked_ms: u64) {
        if let Ok(mut current) = self.current.write() {
            *current = Some((snapshot.clone(), checked_ms));
        }
    }

    /// Reads the catalog generation and rebuilds the snapshot only if it moved. Counted by result;
    /// a failure is logged and leaves whatever was published as it was.
    async fn refresh(&self, now_ms: u64) -> Result<Arc<Snapshot>, StoreError> {
        let refresh = async {
            let generation = generation(&self.store).await?;
            match self.previous().filter(|s| s.generation == generation) {
                Some(unchanged) => Ok(unchanged),
                None => Snapshot::load(&self.store, generation).await.map(Arc::new),
            }
        };
        let rebuilt = tokio::time::timeout(REFRESH_TIMEOUT, refresh)
            .await
            .unwrap_or_else(|_| {
                Err(StoreError::DeadlineExceeded {
                    key: "catalog".to_owned(),
                })
            });
        match &rebuilt {
            Ok(snapshot) => {
                self.publish(snapshot, now_ms);
                metrics::counter!(REFRESH_METRIC, "result" => RESULT_OK).increment(1);
            }
            Err(e) => {
                metrics::counter!(REFRESH_METRIC, "result" => RESULT_ERROR).increment(1);
                tracing::warn!(error = %e, "catalog refresh failed; serving the previous snapshot");
            }
        }
        rebuilt
    }

    /// A background refresh. When it fails the previous snapshot stays, and is checked again after
    /// one refresh interval rather than by the very next heartbeat.
    /// A panic in the rebuild is contained and counted like any other failure, so the task ends
    /// normally and the next interval's heartbeat starts a new one.
    async fn rebuild(&self, now_ms: u64) {
        use futures::FutureExt;
        let refresh = std::panic::AssertUnwindSafe(self.refresh(now_ms)).catch_unwind();
        let failed = match refresh.await {
            Ok(refreshed) => refreshed.is_err(),
            Err(_) => {
                metrics::counter!(REFRESH_METRIC, "result" => RESULT_ERROR).increment(1);
                tracing::error!("catalog rebuild panicked; serving the previous snapshot");
                true
            }
        };
        if failed {
            if let Some(previous) = self.previous() {
                self.publish(&previous, now_ms);
            }
        }
    }
}

const REFRESH_METRIC: &str = "tributary_catalog_refresh_total";
const RESULT_OK: &str = "ok";
const RESULT_ERROR: &str = "error";

/// A replica's current snapshot, and the one rebuild that may be running to replace it.
///
/// Theory of operation. Rebuilding reads every stored job, which at 100,000 jobs takes about
/// 175 ms; if the heartbeat that finds the snapshot stale did it while the others waited, every
/// heartbeat on the replica would stall that long once per catalog change. So only the very first
/// load blocks (there is nothing to serve). After that a stale snapshot is served as it is while
/// one spawned task, at most one at a time, checks the generation and rebuilds. The task is owned
/// here, not by the heartbeat that started it, so dropping that request does not cancel the
/// rebuild; dropping the catalog aborts it. No lock is held across the load. Staleness is
/// therefore at most [`REFRESH_MS`] plus one rebuild, or longer only while rebuilds fail, which
/// are counted in `tributary_catalog_refresh_total{result="error"}`: a store call that errors or
/// times out, a rebuild that takes longer than [`REFRESH_TIMEOUT`] as a whole, and one that
/// panics. A failed rebuild frees the single-flight slot, so the next interval starts another.
pub(crate) struct Catalog {
    shared: Arc<Shared>,
    rebuild: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Catalog {
    pub(crate) fn new(store: Store) -> Self {
        // A rate over the first interval is exact only if the counters exist from the start.
        for result in [RESULT_OK, RESULT_ERROR] {
            metrics::counter!(REFRESH_METRIC, "result" => result).increment(0);
        }
        Self {
            shared: Arc::new(Shared {
                store,
                current: RwLock::new(None),
                first_load: tokio::sync::Mutex::new(()),
            }),
            rebuild: Mutex::new(None),
        }
    }

    /// The snapshot: at most [`REFRESH_MS`] old, plus a rebuild in progress (see the type docs).
    pub(crate) async fn get(&self, now_ms: u64) -> Result<Arc<Snapshot>, StoreError> {
        if let Some(s) = self.shared.fresh(now_ms) {
            return Ok(s);
        }
        if let Some(previous) = self.shared.previous() {
            self.start_rebuild(now_ms);
            return Ok(previous);
        }
        let _first = self.shared.first_load.lock().await;
        if let Some(loaded) = self.shared.previous() {
            return Ok(loaded);
        }
        self.shared.refresh(now_ms).await
    }

    /// The catalog generation of the snapshot being served, if there is one.
    #[cfg(test)]
    pub(crate) fn served_generation(&self) -> Option<u64> {
        self.shared.previous().map(|s| s.generation)
    }

    /// Starts the background rebuild unless one is running.
    fn start_rebuild(&self, now_ms: u64) {
        let mut running = self.rebuild.lock().unwrap_or_else(PoisonError::into_inner);
        if running.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let shared = self.shared.clone();
        *running = Some(tokio::spawn(async move { shared.rebuild(now_ms).await }));
    }
}

impl Drop for Catalog {
    fn drop(&mut self) {
        let running = self
            .rebuild
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(task) = running.take() {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests;
