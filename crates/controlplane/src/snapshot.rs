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
use std::sync::{Arc, Mutex, RwLock};

use tributary_config::{preview, to_yaml};
use tributary_kernel::{matches, NodeAttributes};
use tributary_proto::config::v1::Capability;
use tributary_proto::fleet::prv::DesiredConfig;
use tributary_proto::fleet::v1::{ConfigFragmentVersion, Group, Job, JobState};

use crate::catalog::{fragment_key, generation, get_software, groups, short};
use crate::{sha256_hex, Store, StoreError};

/// How long a replica trusts its snapshot before asking whether the catalog moved.
pub(crate) const REFRESH_MS: u64 = 1_000;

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
    versions: Vec<ConfigFragmentVersion>,
    paused: HashSet<String>,
    jobs: Vec<Job>,
    classes: Mutex<HashMap<Class, Option<Arc<DesiredConfig>>>>,
}

impl Snapshot {
    async fn load(store: &Store, generation: u64) -> Result<Self, StoreError> {
        let groups = groups(store).await?;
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
            versions,
            paused,
            jobs,
            classes: Mutex::new(HashMap::new()),
        })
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

/// A replica's current snapshot and when it last asked whether the catalog moved.
pub(crate) struct Catalog {
    store: Store,
    current: RwLock<Option<(Arc<Snapshot>, u64)>>,
    /// One rebuild at a time: concurrent heartbeats wait for it instead of repeating it.
    refreshing: tokio::sync::Mutex<()>,
}

impl Catalog {
    pub(crate) fn new(store: Store) -> Self {
        Self {
            store,
            current: RwLock::new(None),
            refreshing: tokio::sync::Mutex::new(()),
        }
    }

    fn fresh(&self, now_ms: u64) -> Option<Arc<Snapshot>> {
        let current = self.current.read().ok()?;
        let (snapshot, checked) = current.as_ref()?;
        (now_ms.saturating_sub(*checked) < REFRESH_MS).then(|| snapshot.clone())
    }

    /// The snapshot, at most [`REFRESH_MS`] old.
    pub(crate) async fn get(&self, now_ms: u64) -> Result<Arc<Snapshot>, StoreError> {
        if let Some(s) = self.fresh(now_ms) {
            return Ok(s);
        }
        let _one_at_a_time = self.refreshing.lock().await;
        if let Some(s) = self.fresh(now_ms) {
            return Ok(s);
        }
        let generation = generation(&self.store).await?;
        let known = self
            .current
            .read()
            .ok()
            .and_then(|c| c.as_ref().map(|(s, _)| s.clone()))
            .filter(|s| s.generation == generation);
        let snapshot = match known {
            Some(s) => s,
            None => Arc::new(Snapshot::load(&self.store, generation).await?),
        };
        if let Ok(mut current) = self.current.write() {
            *current = Some((snapshot.clone(), now_ms));
        }
        Ok(snapshot)
    }
}
