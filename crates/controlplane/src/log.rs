// SPDX-License-Identifier: AGPL-3.0-or-later
//! Versioned create-only log over an object store (see the crate docs).
//!
//! Theory of operation. A log is a directory of objects `{version:020}.pb`; a writer appends by
//! creating version `n + 1` where `n` is the newest it read, and the store's create-only put
//! makes exactly one of several racing writers win. Readers only ever need the newest version,
//! so old ones are trimmed to keep the listing short. A create-only log cannot tell a deleted
//! version from a free one: a writer that read newest `n`, then stalled while others published
//! and trimmed past `n + 1`, would re-create `n + 1` and succeed, and its write would be lost
//! behind the newer versions. Trimming therefore deletes a version only when it is both outside
//! the newest `kept` and older than [`TRIM_SAFETY_AGE`] by the object's own `last_modified`.
//!
//! The invariant: a version `n + 1` that a writer's listing did not show was created after the
//! listing, so it is trimmed only after the listing is at least [`TRIM_SAFETY_AGE`] old; a write
//! based on that listing is wrong only if it lands later than that. The assumption is that no
//! writer holds a read of the newest version for [`TRIM_SAFETY_AGE`] before its create. What
//! bounds it: every store call is cut off after [`STORE_CALL_TIMEOUT`] (a streaming listing: each
//! wait for its next entry), and the one writer of the rollout state, which reads several
//! objects before it creates, also gives its whole attempt a deadline (`COMMIT_DEADLINE` in
//! `rollouts`) well under the age. The code between those calls does no waiting. The age is
//! measured by the store's clock against this replica's clock, so clock skew between them must
//! stay far below the age (minutes against seconds with a time service). The residual case is a
//! whole process suspended for longer than the age between the read and the create; the log does
//! not protect against that.
//!
//! The same reasoning bounds the newest-version hint a handle keeps (see [`Known`]): "version
//! `known + 1` is absent" proves nothing once others may have published and trimmed past it, so
//! a hint is trusted only until a listing is [`TRIM_INTERVAL`] old, far inside the age, and a
//! read that finds the hinted object gone drops the hint.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use prost::Message;

use crate::admin::Clock;
use crate::sorted::SortedListing;

/// Why a store operation failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// Another writer created that version first; re-read and retry.
    #[error("version {version} of '{key}' already exists")]
    Conflict {
        /// Log key.
        key: String,
        /// The version that was already taken.
        version: u64,
    },
    /// The backend failed.
    #[error("object store error for '{key}': {source}")]
    Backend {
        /// Log key.
        key: String,
        /// Underlying error.
        #[source]
        source: object_store::Error,
    },
    /// An operation made of several store calls did not finish within its deadline.
    #[error("deadline exceeded for '{key}'")]
    DeadlineExceeded {
        /// Log key.
        key: String,
    },
    /// A stored object did not decode as the expected message.
    #[error("corrupt object '{path}': {source}")]
    Corrupt {
        /// Object path.
        path: String,
        /// Decode error.
        #[source]
        source: prost::DecodeError,
    },
}

/// Handle on the control-plane state of one object store prefix.
#[derive(Clone)]
pub struct Store {
    inner: Arc<dyn ObjectStore>,
    root: Path,
    /// Unix milliseconds; compared with the objects' `last_modified` to age versions.
    clock: Clock,
    /// What this handle knows of the logs it trims, shared by its clones.
    known: Arc<Mutex<HashMap<String, Known>>>,
}

/// A trimmed log as last seen by this handle: its newest version, which only grows, when it was
/// last trimmed, and when a listing last confirmed the newest. Trimmed logs hold ten minutes of
/// versions, so listing all of them to find the newest would cost more with every write; while
/// the confirmation is younger than [`TRIM_INTERVAL`], asking whether the version after the known
/// newest exists costs one request, and listing from it (only when it does) the versions
/// published since. That question is sound only while no one can have trimmed that version, which
/// takes [`TRIM_SAFETY_AGE`]; an older confirmation is renewed by a full listing.
struct Known {
    newest: u64,
    trimmed_ms: u64,
    confirmed_ms: u64,
}

/// Logs a handle remembers; past it the least recently confirmed quarter is dropped (a hint is
/// an optimization only).
const KNOWN_CAPACITY: usize = 65_536;

/// Drops the `capacity / 4` least recently confirmed entries of a map that has reached
/// `capacity`, so a fleet with more logs than the map holds keeps most of its hints.
fn evict_oldest(known: &mut HashMap<String, Known>, capacity: usize) {
    if known.len() < capacity {
        return;
    }
    let mut by_age: Vec<(u64, String)> = known
        .iter()
        .map(|(key, k)| (k.confirmed_ms, key.clone()))
        .collect();
    let drop = (capacity / 4).max(1).min(by_age.len());
    by_age.select_nth_unstable(drop - 1);
    for (_, key) in by_age.into_iter().take(drop) {
        known.remove(&key);
    }
}

/// Re-listings allowed when a log is removed between the listing and the read.
const PRUNE_RETRIES: usize = 8;

/// How old a version must be before a trim may delete it (see the module comment).
pub(crate) const TRIM_SAFETY_AGE: Duration = Duration::from_secs(600);

/// How often a handle trims the same log: a tenth of the age, so a log holds at most the versions
/// of 1.1 safety ages and a trim is a listing per interval, not per write.
const TRIM_INTERVAL: Duration = Duration::from_secs(60);

/// The longest a read or create on the store may take before it fails as a transient error.
pub(crate) const STORE_CALL_TIMEOUT: Duration = Duration::from_secs(60);

fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    })
}

fn timed_out<T>() -> object_store::Result<T> {
    Err(object_store::Error::Generic {
        store: "Store",
        source: "store call timed out".into(),
    })
}

/// Runs one store call, failing it as a backend error if it takes longer than
/// [`STORE_CALL_TIMEOUT`].
async fn within<T>(call: impl Future<Output = object_store::Result<T>>) -> object_store::Result<T> {
    tokio::time::timeout(STORE_CALL_TIMEOUT, call)
        .await
        .unwrap_or_else(|_| timed_out())
}

/// The next entry of a listing, failing as a backend error if it takes longer than
/// [`STORE_CALL_TIMEOUT`]: a long listing is fine, a stalled one is not.
async fn next_within<S, T>(listing: &mut S) -> Option<object_store::Result<T>>
where
    S: futures::Stream<Item = object_store::Result<T>> + Unpin,
{
    tokio::time::timeout(STORE_CALL_TIMEOUT, listing.next())
        .await
        .unwrap_or_else(|_| Some(timed_out()))
}

impl Store {
    /// The root prefix (the tenant resource name, `tenants/{tenant}`).
    pub fn root(&self) -> &str {
        self.root.as_ref()
    }

    /// A store rooted at `root` inside `inner`.
    pub fn new(inner: Arc<dyn ObjectStore>, root: &str) -> Self {
        Self {
            inner,
            root: Path::from(root),
            clock: system_clock(),
            known: Arc::default(),
        }
    }

    /// The same store with `clock` (Unix milliseconds) deciding how old a version is.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Path of `key` under the root; `Path::from` splits on `/`, `join` would escape it.
    /// Opens the store named by `spec` (a directory, `file://`, `s3://`, `gs://`, `az://` or
    /// `memory://`) with state under `root`. Cloud credentials come from the environment.
    pub fn open(spec: &str, root: &str) -> Result<Self, StoreError> {
        let backend = |source: object_store::Error| StoreError::Backend {
            key: spec.to_owned(),
            source,
        };
        if !spec.contains("://") {
            std::fs::create_dir_all(spec).map_err(|e| {
                backend(object_store::Error::Generic {
                    store: "LocalFileSystem",
                    source: Box::new(e),
                })
            })?;
            let fs =
                object_store::local::LocalFileSystem::new_with_prefix(spec).map_err(backend)?;
            return Ok(Self::new(Arc::new(SortedListing::new(fs)), root));
        }
        let url = url::Url::parse(spec).map_err(|e| {
            backend(object_store::Error::Generic {
                store: "url",
                source: Box::new(e),
            })
        })?;
        let (store, prefix) =
            object_store::parse_url_opts(&url, std::env::vars()).map_err(backend)?;
        let root = format!("{prefix}/{root}");
        let store: Arc<dyn ObjectStore> = if url.scheme() == "file" {
            Arc::new(SortedListing::new(Arc::<dyn ObjectStore>::from(store)))
        } else {
            Arc::from(store)
        };
        Ok(Self::new(store, root.trim_start_matches('/')))
    }

    fn path(&self, key: &str) -> Path {
        Path::from(format!("{}/{key}", self.root))
    }

    fn object(&self, key: &str, version: u64) -> Path {
        Path::from(format!("{}/{key}/{version:020}.pb", self.root))
    }

    fn backend(key: &str, source: object_store::Error) -> StoreError {
        StoreError::Backend {
            key: key.to_owned(),
            source,
        }
    }

    /// Newest version of `key` and its value, or `None` when the log is empty.
    ///
    /// The newest versions are never trimmed, so a listed newest version is there to read unless
    /// the whole log was removed meanwhile; list again then (bounded).
    pub async fn latest<M: Message + Default>(
        &self,
        key: &str,
    ) -> Result<Option<(u64, M)>, StoreError> {
        let mut attempts = 0;
        loop {
            let Some(version) = self.newest_version(key).await? else {
                return Ok(None);
            };
            let path = self.object(key, version);
            let read = within(async {
                let got = self.inner.get(&path).await?;
                got.bytes().await
            })
            .await;
            let bytes: Bytes = match read {
                Err(object_store::Error::NotFound { .. }) if attempts < PRUNE_RETRIES => {
                    // The hinted newest is gone (the log was trimmed past it or removed): the
                    // hint is wrong, so the next round lists.
                    attempts += 1;
                    if let Some(known) = self.known().get_mut(key) {
                        known.confirmed_ms = 0;
                    }
                    continue;
                }
                other => other.map_err(|e| Self::backend(key, e))?,
            };
            let value = M::decode(bytes).map_err(|source| StoreError::Corrupt {
                path: path.to_string(),
                source,
            })?;
            return Ok(Some((version, value)));
        }
    }

    fn known(&self) -> std::sync::MutexGuard<'_, HashMap<String, Known>> {
        // The map holds plain numbers, so a panic elsewhere cannot leave it inconsistent.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The version number in the name of `location`, if it is a direct child of `key`.
    fn version_of(location: &Path) -> Option<u64> {
        location
            .filename()?
            .strip_suffix(".pb")?
            .parse::<u64>()
            .ok()
    }

    /// Newest version number of `key` without reading it: no object fetch. For a log this handle
    /// trims it first asks whether the version after the newest it knows exists, which costs one
    /// request however many versions the log holds; only when it does (another replica published)
    /// is the log listed, from the known version on. A hint that no listing has confirmed for
    /// [`TRIM_INTERVAL`] is not asked: the log is listed in full (see [`Known`]).
    pub async fn newest_version(&self, key: &str) -> Result<Option<u64>, StoreError> {
        let prefix = self.path(key);
        let now = (self.clock)();
        let interval = u64::try_from(TRIM_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        let hint = self
            .known()
            .get(key)
            .filter(|k| now.saturating_sub(k.confirmed_ms) < interval)
            .map(|k| k.newest);
        let listed = match hint {
            Some(newest) => self.versions_after(&prefix, key, newest).await,
            None => within(self.inner.list_with_delimiter(Some(&prefix)))
                .await
                .map(|l| l.objects.into_iter().map(|o| o.location).collect()),
        }
        .map_err(|e| Self::backend(key, e))?;
        let listed_newest = listed.iter().filter_map(Self::version_of).max();
        let newest = match hint {
            Some(hint) => Some(listed_newest.map_or(hint, |l| l.max(hint))),
            None => listed_newest,
        };
        let mut known = self.known();
        match (known.get_mut(key), newest) {
            // A listing is authoritative, and a hint that is too low corrects itself on the next
            // call while one that is too high would not, so it replaces the hint. The empty answer
            // to "is the next one there?" confirms nothing.
            (Some(entry), Some(newest)) => {
                entry.newest = if hint.is_some() {
                    entry.newest.max(newest)
                } else {
                    newest
                };
                if hint.is_none() || !listed.is_empty() {
                    entry.confirmed_ms = now;
                }
            }
            (Some(_), None) => {
                known.remove(key);
            }
            (None, _) => {}
        }
        Ok(newest)
    }

    /// The versions of `key` after `newest`, as paths: none when the next one is absent.
    async fn versions_after(
        &self,
        prefix: &Path,
        key: &str,
        newest: u64,
    ) -> object_store::Result<Vec<Path>> {
        match within(self.inner.head(&self.object(key, newest + 1))).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(Vec::new()),
            Err(e) => return Err(e),
            Ok(_) => {}
        }
        let depth = prefix.parts().count() + 1;
        let mut listing = self
            .inner
            .list_with_offset(Some(prefix), &self.object(key, newest));
        let mut found = Vec::new();
        while let Some(object) = next_within(&mut listing).await {
            let location = object?.location;
            if location.parts().count() == depth {
                found.push(location);
            }
        }
        Ok(found)
    }

    /// Deletes versions of `key` that are neither among the newest `kept` nor younger than
    /// [`TRIM_SAFETY_AGE`] (the module comment says why age matters), for logs read only through
    /// their newest version, which would otherwise list ever more objects. A handle trims a log at
    /// most once per [`TRIM_INTERVAL`]; the first trim registers the log with the handle.
    pub async fn trim(&self, key: &str, kept: usize) -> Result<(), StoreError> {
        let now = (self.clock)();
        let interval = u64::try_from(TRIM_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        if self
            .known()
            .get(key)
            .is_some_and(|k| now.saturating_sub(k.trimmed_ms) < interval)
        {
            return Ok(());
        }
        let listing = within(self.inner.list_with_delimiter(Some(&self.path(key))))
            .await
            .map_err(|e| Self::backend(key, e))?;
        let mut versions: Vec<(u64, object_store::ObjectMeta)> = listing
            .objects
            .into_iter()
            .filter_map(|o| Some((Self::version_of(&o.location)?, o)))
            .collect();
        versions.sort_unstable_by_key(|(v, _)| std::cmp::Reverse(*v));
        if let Some((newest, _)) = versions.first() {
            let mut known = self.known();
            if !known.contains_key(key) {
                evict_oldest(&mut known, KNOWN_CAPACITY);
            }
            let entry = known.entry(key.to_owned()).or_insert(Known {
                newest: *newest,
                trimmed_ms: now,
                confirmed_ms: now,
            });
            entry.newest = *newest;
            entry.trimmed_ms = now;
            entry.confirmed_ms = now;
        }
        let min_age = u64::try_from(TRIM_SAFETY_AGE.as_millis()).unwrap_or(u64::MAX);
        let old: Vec<Path> = versions
            .into_iter()
            .skip(kept)
            // A modification time in the future (clock skew) reads as age zero: kept.
            .filter(|(_, o)| {
                let modified =
                    u64::try_from(o.last_modified.timestamp_millis()).unwrap_or(u64::MAX);
                now.saturating_sub(modified) >= min_age
            })
            .map(|(_, o)| o.location)
            .collect();
        if old.is_empty() {
            return Ok(());
        }
        use futures::TryStreamExt;
        let deleted = self
            .inner
            .delete_stream(futures::stream::iter(old.into_iter().map(Ok)).boxed())
            .try_collect::<Vec<Path>>();
        match within(deleted).await {
            // Another replica trimmed it first.
            Ok(_) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(Self::backend(key, e)),
        }
    }

    /// The names directly under `prefix` that list after `after` (all when it is empty), at most
    /// `limit`, in listing order, which is ascending by path: a name sorts as `name/`, so `a-b`
    /// lists before `a`. It reads the listing from the cursor and stops after `limit` names, so its
    /// cost is `limit` (times the versions a name has), whatever the size of the prefix.
    pub async fn names_after(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<String>, StoreError> {
        let base = self.path(prefix);
        let mut listing = if after.is_empty() {
            self.inner.list(Some(&base))
        } else {
            // `/` is followed by `0` in byte order, so `{after}0` sorts after everything under
            // `{after}/` and before every other name (and, unlike `~`, is not percent-encoded).
            let offset = Path::from(format!("{base}/{after}0"));
            self.inner.list_with_offset(Some(&base), &offset)
        };
        let mut names: Vec<String> = Vec::new();
        while let Some(object) = next_within(&mut listing).await {
            let object = object.map_err(|e| Self::backend(prefix, e))?;
            let Some(name) = object
                .location
                .prefix_match(&base)
                .and_then(|mut parts| parts.next())
                .map(|p| p.as_ref().to_owned())
            else {
                continue;
            };
            if names.last() != Some(&name) {
                if names.len() == limit {
                    break;
                }
                names.push(name);
            }
        }
        Ok(names)
    }

    /// Names of the keys directly under `prefix` (one path segment each), sorted.
    pub async fn children(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let path = self.path(prefix);
        let listing = within(self.inner.list_with_delimiter(Some(&path)))
            .await
            .map_err(|e| Self::backend(prefix, e))?;
        let mut names: Vec<String> = listing
            .common_prefixes
            .iter()
            .filter_map(|p| p.filename().map(str::to_owned))
            .collect();
        names.sort();
        Ok(names)
    }

    /// Deletes every version of `key` and everything beneath it; returns how many objects went.
    /// Only retention (pruning finished records) uses it: live logs are never rewritten.
    pub async fn remove(&self, key: &str) -> Result<usize, StoreError> {
        // What this handle knew of the logs below `key` is no longer true.
        let below = format!("{key}/");
        self.known()
            .retain(|k, _| k != key && !k.starts_with(&below));
        let mut removed = 0;
        let mut pending = vec![self.path(key)];
        while let Some(prefix) = pending.pop() {
            let listing = within(self.inner.list_with_delimiter(Some(&prefix)))
                .await
                .map_err(|e| Self::backend(key, e))?;
            pending.extend(listing.common_prefixes);
            for object in listing.objects {
                within(self.inner.delete(&object.location))
                    .await
                    .map_err(|e| Self::backend(key, e))?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Writes `value` as `version`; fails with [`StoreError::Conflict`] if that version exists.
    pub async fn create<M: Message>(
        &self,
        key: &str,
        version: u64,
        value: &M,
    ) -> Result<(), StoreError> {
        let payload = PutPayload::from(value.encode_to_vec());
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match within(
            self.inner
                .put_opts(&self.object(key, version), payload, opts),
        )
        .await
        {
            Ok(_) => {
                // The version just created is the newest as of now.
                let now = (self.clock)();
                if let Some(known) = self.known().get_mut(key) {
                    if version > known.newest {
                        known.newest = version;
                        known.confirmed_ms = now;
                    }
                }
                Ok(())
            }
            Err(object_store::Error::AlreadyExists { .. }) => Err(StoreError::Conflict {
                key: key.to_owned(),
                version,
            }),
            Err(e) => Err(Self::backend(key, e)),
        }
    }

    /// Writes `value` at exactly `key` (a full object name, not a versioned log) unless an object
    /// is already there; `false` means it was, and it is left as it was. For content-addressed
    /// objects, where an existing one is the same data.
    pub async fn put_once<M: Message>(&self, key: &str, value: &M) -> Result<bool, StoreError> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match within(self.inner.put_opts(
            &self.path(key),
            PutPayload::from(value.encode_to_vec()),
            opts,
        ))
        .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(Self::backend(key, e)),
        }
    }

    /// Names of the objects directly under `prefix` (not of deeper levels), sorted.
    pub async fn object_names(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let listing = within(self.inner.list_with_delimiter(Some(&self.path(prefix))))
            .await
            .map_err(|e| Self::backend(prefix, e))?;
        let mut names: Vec<String> = listing
            .objects
            .iter()
            .filter_map(|o| o.location.filename().map(str::to_owned))
            .collect();
        names.sort();
        Ok(names)
    }

    /// The object at exactly `key` (see [`Store::put_once`]), or `None` if there is none.
    pub async fn read_object<M: Message + Default>(
        &self,
        key: &str,
    ) -> Result<Option<M>, StoreError> {
        let path = self.path(key);
        let read = within(async {
            let got = self.inner.get(&path).await?;
            got.bytes().await
        })
        .await;
        let bytes = match read {
            Ok(bytes) => bytes,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(Self::backend(key, e)),
        };
        M::decode(bytes)
            .map(Some)
            .map_err(|source| StoreError::Corrupt {
                path: path.to_string(),
                source,
            })
    }

    /// Appends `value` after the newest version and returns the new version number.
    pub async fn append<M: Message + Default>(
        &self,
        key: &str,
        expected: u64,
        value: &M,
    ) -> Result<u64, StoreError> {
        let next = expected + 1;
        self.create(key, next, value).await?;
        Ok(next)
    }
}

impl tributary_kernel::Classify for StoreError {
    fn class(&self) -> tributary_kernel::ErrorClass {
        use tributary_kernel::ErrorClass as C;
        match self {
            StoreError::Conflict { .. } => C::ErrorClassConflict,
            StoreError::Backend { .. } | StoreError::DeadlineExceeded { .. } => {
                C::ErrorClassTransient
            }
            StoreError::Corrupt { .. } => C::ErrorClassInternal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use tributary_proto::fleet::prv::RolloutState;

    fn state(version: &str) -> RolloutState {
        RolloutState {
            release: "r".into(),
            version: version.into(),
            ..Default::default()
        }
    }

    async fn stores() -> Vec<(Store, Option<tempfile::TempDir>)> {
        let dir = tempfile::tempdir().unwrap();
        let fs = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
        vec![
            (Store::new(Arc::new(InMemory::new()), "cp"), None),
            (Store::new(Arc::new(fs), "cp"), Some(dir)),
        ]
    }

    #[tokio::test]
    async fn an_empty_log_has_no_latest() {
        for (s, _keep) in stores().await {
            assert!(s
                .latest::<RolloutState>("rollouts/r1")
                .await
                .unwrap()
                .is_none());
        }
    }

    #[tokio::test]
    async fn append_then_latest_returns_the_newest_version() {
        for (s, _keep) in stores().await {
            let v1 = s.append("rollouts/r1", 0, &state("a")).await.unwrap();
            let v2 = s.append("rollouts/r1", v1, &state("b")).await.unwrap();
            let (v, value) = s
                .latest::<RolloutState>("rollouts/r1")
                .await
                .unwrap()
                .unwrap();
            assert_eq!((v, v2, value.version.as_str()), (2, 2, "b"));
        }
    }

    #[tokio::test]
    async fn only_one_of_two_writers_of_the_same_version_wins() {
        for (s, _keep) in stores().await {
            s.append("k", 0, &state("first")).await.unwrap();
            let loser = s.append("k", 0, &state("second")).await;
            assert!(matches!(
                loser,
                Err(StoreError::Conflict { version: 1, .. })
            ));
            let (_, value) = s.latest::<RolloutState>("k").await.unwrap().unwrap();
            assert_eq!(value.version, "first");
        }
    }

    #[tokio::test]
    async fn keys_do_not_see_each_other() {
        for (s, _keep) in stores().await {
            s.append("a", 0, &state("x")).await.unwrap();
            assert!(s.latest::<RolloutState>("b").await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn a_corrupt_object_is_an_error_not_a_default() {
        let inner = Arc::new(InMemory::new());
        let s = Store::new(inner.clone(), "cp");
        inner
            .put(
                &Path::from("cp/k/00000000000000000001.pb"),
                PutPayload::from(vec![0xff, 0xff, 0xff]),
            )
            .await
            .unwrap();
        assert!(matches!(
            s.latest::<RolloutState>("k").await,
            Err(StoreError::Corrupt { .. })
        ));
    }

    #[tokio::test]
    async fn the_newest_version_is_found_without_reading() {
        for (store, _dir) in stores().await {
            assert_eq!(store.newest_version("k").await.unwrap(), None);
            for v in 1..=5 {
                store.create("k", v, &state("x")).await.unwrap();
            }
            assert_eq!(store.newest_version("k").await.unwrap(), Some(5));
        }
    }

    #[tokio::test]
    async fn a_trim_deletes_only_versions_that_are_old_and_not_among_the_newest() {
        for (store, _dir) in stores().await {
            let (clock, now) = testing::wall_clock();
            let store = store.with_clock(clock);
            for v in 1..=8 {
                store.create("k", v, &state("x")).await.unwrap();
            }
            // Young versions stay however many there are.
            store.trim("k", 4).await.unwrap();
            assert_eq!(store.object_names("k").await.unwrap().len(), 8);
            // Old ones go, except the newest four.
            testing::advance(&now, TRIM_SAFETY_AGE + Duration::from_secs(1));
            store.trim("k", 4).await.unwrap();
            let kept: Vec<String> = (5..=8).map(|v| format!("{v:020}.pb")).collect();
            assert_eq!(store.object_names("k").await.unwrap(), kept);
            assert_eq!(store.newest_version("k").await.unwrap(), Some(8));
            // The newest are kept however old they are.
            testing::advance(&now, TRIM_SAFETY_AGE * 10);
            store.trim("k", 4).await.unwrap();
            assert_eq!(store.object_names("k").await.unwrap(), kept);
        }
    }

    /// The loss a count-only trim allowed: a writer reads the newest version, stalls while others
    /// publish more versions than are kept, then creates the version it believes is next.
    #[tokio::test]
    async fn a_writer_that_stalls_while_others_publish_is_refused_not_lost() {
        let (clock, now) = testing::wall_clock();
        let store = Store::new(Arc::new(InMemory::new()), "cp").with_clock(clock);
        let n = store.append("k", 0, &state("seen")).await.unwrap();
        // The stalled writer has read version `n` as the newest. Others publish eight more and
        // trim after each, a trim interval apart, which is eight minutes in all.
        let mut at = n;
        for i in 0..8 {
            at = store
                .append("k", at, &state(&format!("other-{i}")))
                .await
                .unwrap();
            testing::advance(&now, TRIM_INTERVAL + Duration::from_secs(1));
            store.trim("k", 4).await.unwrap();
        }
        assert!(TRIM_INTERVAL * 9 < TRIM_SAFETY_AGE);
        // It wakes within the safety age: its version `n + 1` exists, so it is refused.
        let refused = store.append("k", n, &state("late")).await;
        assert!(matches!(
            refused,
            Err(StoreError::Conflict { version: 2, .. })
        ));
        let (newest, value) = store.latest::<RolloutState>("k").await.unwrap().unwrap();
        assert_eq!((newest, value.version.as_str()), (9, "other-7"));
    }

    /// The assumption stated in the module comment, shown to be load-bearing: a writer that
    /// stalls longer than the safety age loses its write silently, as it did with a count-only
    /// trim. This is the residual case the store call timeout keeps unreachable.
    #[tokio::test]
    async fn a_writer_that_stalls_past_the_safety_age_is_the_residual_loss() {
        let (clock, now) = testing::wall_clock();
        let store = Store::new(Arc::new(InMemory::new()), "cp").with_clock(clock);
        let n = store.append("k", 0, &state("seen")).await.unwrap();
        let mut at = n;
        for i in 0..8 {
            at = store
                .append("k", at, &state(&format!("other-{i}")))
                .await
                .unwrap();
        }
        testing::advance(&now, TRIM_SAFETY_AGE + Duration::from_secs(1));
        store.trim("k", 4).await.unwrap();
        // Version `n + 1` was trimmed and reads as free: the stale write is accepted.
        assert!(store.append("k", n, &state("late")).await.is_ok());
    }

    #[tokio::test]
    async fn a_trimmed_log_finds_its_newest_version_after_the_one_it_knows() {
        let backend = Arc::new(InMemory::new());
        let (clock, now) = testing::wall_clock();
        let a = Store::new(backend.clone(), "cp").with_clock(clock.clone());
        let b = Store::new(backend, "cp").with_clock(clock);
        for v in 1..=6 {
            a.create("k", v, &state("x")).await.unwrap();
        }
        a.trim("k", 4).await.unwrap();
        // Nothing after the known newest: it is still the newest.
        assert_eq!(a.newest_version("k").await.unwrap(), Some(6));
        // Another replica publishes more; `a` sees them although it lists only after version 6.
        for v in 7..=12 {
            b.create("k", v, &state("y")).await.unwrap();
        }
        assert_eq!(a.newest_version("k").await.unwrap(), Some(12));
        // Even when the version `a` knew has been trimmed away by then.
        testing::advance(&now, TRIM_SAFETY_AGE + Duration::from_secs(1));
        b.trim("k", 4).await.unwrap();
        assert_eq!(a.object_names("k").await.unwrap().len(), 4);
        assert_eq!(a.newest_version("k").await.unwrap(), Some(12));
        a.create("k", 13, &state("z")).await.unwrap();
        assert_eq!(b.newest_version("k").await.unwrap(), Some(13));
        let (v, value) = a.latest::<RolloutState>("k").await.unwrap().unwrap();
        assert_eq!((v, value.version.as_str()), (13, "z"));
    }

    #[tokio::test]
    async fn a_handle_trims_the_same_log_once_per_interval() {
        let (clock, now) = testing::wall_clock();
        let store = Store::new(Arc::new(InMemory::new()), "cp").with_clock(clock);
        for v in 1..=8 {
            store.create("k", v, &state("x")).await.unwrap();
        }
        testing::advance(&now, TRIM_SAFETY_AGE - Duration::from_secs(30));
        store.trim("k", 4).await.unwrap();
        // Now old enough to go, but this handle trimmed 40 seconds ago.
        testing::advance(&now, Duration::from_secs(40));
        store.trim("k", 4).await.unwrap();
        assert_eq!(store.object_names("k").await.unwrap().len(), 8);
        testing::advance(&now, Duration::from_secs(30));
        store.trim("k", 4).await.unwrap();
        assert_eq!(store.object_names("k").await.unwrap().len(), 4);
    }

    /// The loss an idle replica's stale hint allowed: it knew version 3, others published seven
    /// more and trimmed (deleting 4, the version its hint checks), so "version 4 is absent" no
    /// longer meant "3 is the newest".
    #[tokio::test]
    async fn an_idle_handle_finds_the_true_newest_after_others_trimmed_past_its_hint() {
        let backend = Arc::new(InMemory::new());
        let (clock, now) = testing::wall_clock();
        let idle = Store::new(backend.clone(), "cp").with_clock(clock.clone());
        let busy = Store::new(backend, "cp").with_clock(clock);
        for v in 1..=3 {
            idle.create("k", v, &state("x")).await.unwrap();
        }
        idle.trim("k", 4).await.unwrap();
        for v in 4..=10 {
            busy.create("k", v, &state("y")).await.unwrap();
        }
        testing::advance(&now, TRIM_SAFETY_AGE + Duration::from_secs(1));
        busy.trim("k", 4).await.unwrap();
        assert!(busy.object_names("k").await.unwrap()[0].starts_with("00000000000000000007"));
        assert_eq!(idle.newest_version("k").await.unwrap(), Some(10));
        let (v, value) = idle.latest::<RolloutState>("k").await.unwrap().unwrap();
        assert_eq!((v, value.version.as_str()), (10, "y"));
        // An append lands after the newest instead of re-creating the trimmed version 4.
        assert_eq!(idle.append("k", v, &state("z")).await.unwrap(), 11);
        assert_eq!(busy.newest_version("k").await.unwrap(), Some(11));
    }

    /// Within the interval the hint answers alone (one request, not a listing); the listing that
    /// corrects it comes once the interval has passed on the handle's own clock.
    #[tokio::test]
    async fn a_hint_is_trusted_within_a_trim_interval_and_listed_again_after_it() {
        let backend = Arc::new(InMemory::new());
        let (busy_clock, busy_now) = testing::wall_clock();
        let (idle_clock, idle_now) = testing::wall_clock();
        let idle = Store::new(backend.clone(), "cp").with_clock(idle_clock);
        let busy = Store::new(backend, "cp").with_clock(busy_clock);
        for v in 1..=3 {
            idle.create("k", v, &state("x")).await.unwrap();
        }
        idle.trim("k", 4).await.unwrap();
        for v in 4..=10 {
            busy.create("k", v, &state("y")).await.unwrap();
        }
        testing::advance(&busy_now, TRIM_SAFETY_AGE + Duration::from_secs(1));
        busy.trim("k", 4).await.unwrap();
        testing::advance(&idle_now, TRIM_INTERVAL - Duration::from_secs(1));
        assert_eq!(idle.newest_version("k").await.unwrap(), Some(3));
        testing::advance(&idle_now, Duration::from_secs(2));
        assert_eq!(idle.newest_version("k").await.unwrap(), Some(10));
    }

    #[tokio::test]
    async fn a_log_removed_under_a_fresh_hint_reads_as_empty_not_as_an_error() {
        let backend = Arc::new(InMemory::new());
        let a = Store::new(backend.clone(), "cp");
        let b = Store::new(backend, "cp");
        for v in 1..=3 {
            a.create("k", v, &state("x")).await.unwrap();
        }
        a.trim("k", 4).await.unwrap();
        b.remove("k").await.unwrap();
        assert!(a.latest::<RolloutState>("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn removing_a_log_forgets_what_the_handle_knew_of_it() {
        let store = Store::new(Arc::new(InMemory::new()), "cp");
        for v in 1..=5 {
            store.create("k/a", v, &state("x")).await.unwrap();
        }
        store.trim("k/a", 4).await.unwrap();
        store.remove("k").await.unwrap();
        store.create("k/a", 1, &state("again")).await.unwrap();
        assert_eq!(store.newest_version("k/a").await.unwrap(), Some(1));
    }

    fn entry(newest: u64, confirmed_ms: u64) -> Known {
        Known {
            newest,
            trimmed_ms: confirmed_ms,
            confirmed_ms,
        }
    }

    #[test]
    fn a_full_hint_map_forgets_its_oldest_quarter_not_everything() {
        let mut known: HashMap<String, Known> = (0..8u64)
            .map(|n| (format!("k{n}"), entry(n, 100 - n)))
            .collect();
        evict_oldest(&mut known, 8);
        // k7 was confirmed longest ago (93), then k6 (94).
        let mut kept: Vec<&String> = known.keys().collect();
        kept.sort();
        assert_eq!(kept, ["k0", "k1", "k2", "k3", "k4", "k5"]);
        // Below the capacity nothing goes.
        evict_oldest(&mut known, 8);
        assert_eq!(known.len(), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn every_store_call_gives_up_after_the_call_timeout() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let slow = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let store = Store::new(slow.clone(), "cp");
        store.create("a/x", 1, &state("x")).await.unwrap();
        store.put_once("a/y", &state("y")).await.unwrap();
        let stall = STORE_CALL_TIMEOUT * 60;
        slow.config_mut(|c| {
            c.wait_get_per_call = stall;
            c.wait_list_with_delimiter_per_call = stall;
            c.wait_list_per_call = stall;
            c.wait_put_per_call = stall;
            c.wait_delete_per_call = stall;
        });
        let started = tokio::time::Instant::now();
        let mut calls = 0;
        macro_rules! times_out {
            ($call:expr) => {{
                assert!(
                    matches!($call.await, Err(StoreError::Backend { .. })),
                    "call {calls}"
                );
                calls += 1;
                assert_eq!(
                    started.elapsed(),
                    STORE_CALL_TIMEOUT * calls,
                    "call {calls}"
                );
            }};
        }
        times_out!(store.children("a"));
        times_out!(store.object_names("a"));
        times_out!(store.names_after("a", "", 10));
        times_out!(store.read_object::<RolloutState>("a/y"));
        times_out!(store.put_once("a/z", &state("z")));
        times_out!(store.remove("a"));
        // The listing works but the delete does not.
        slow.config_mut(|c| {
            c.wait_list_with_delimiter_per_call = Duration::ZERO;
            c.wait_list_per_call = Duration::ZERO;
        });
        times_out!(store.remove("a"));
    }

    /// A listing may take long overall; what is bounded is the wait for each entry.
    #[tokio::test(start_paused = true)]
    async fn a_streaming_listing_is_bounded_per_entry_not_as_a_whole() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let slow = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig::default(),
        ));
        let store = Store::new(slow.clone(), "cp");
        for name in ["a", "b", "c"] {
            store
                .put_once(&format!("p/{name}"), &state("x"))
                .await
                .unwrap();
        }
        let started = tokio::time::Instant::now();
        let each = STORE_CALL_TIMEOUT * 2 / 3;
        slow.config_mut(|c| c.wait_list_per_entry = each);
        let names = store.names_after("p", "", 10).await.unwrap();
        assert_eq!(names, ["a", "b", "c"]);
        assert!(started.elapsed() > STORE_CALL_TIMEOUT);
        slow.config_mut(|c| c.wait_list_per_entry = STORE_CALL_TIMEOUT * 2);
        assert!(matches!(
            store.names_after("p", "", 10).await,
            Err(StoreError::Backend { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_call_that_never_answers_fails_after_the_call_timeout() {
        let slow = object_store::throttle::ThrottledStore::new(
            InMemory::new(),
            object_store::throttle::ThrottleConfig {
                wait_put_per_call: STORE_CALL_TIMEOUT * 60,
                wait_list_with_delimiter_per_call: STORE_CALL_TIMEOUT * 60,
                ..Default::default()
            },
        );
        let store = Store::new(Arc::new(slow), "cp");
        let started = tokio::time::Instant::now();
        assert!(matches!(
            store.create("k", 1, &state("x")).await,
            Err(StoreError::Backend { .. })
        ));
        assert!(matches!(
            store.newest_version("k").await,
            Err(StoreError::Backend { .. })
        ));
        assert_eq!(started.elapsed(), STORE_CALL_TIMEOUT * 2);
    }
}

/// A clock for tests of anything that ages versions.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    /// A clock that starts at the real time (the in-memory store stamps objects with it) and moves
    /// only when [`advance`] is called.
    pub(crate) fn wall_clock() -> (Clock, Arc<AtomicU64>) {
        let now = Arc::new(AtomicU64::new(system_clock()()));
        let read = now.clone();
        (Arc::new(move || read.load(Ordering::SeqCst)), now)
    }

    pub(crate) fn advance(now: &AtomicU64, by: Duration) {
        now.fetch_add(u64::try_from(by.as_millis()).unwrap(), Ordering::SeqCst);
    }
}
