// SPDX-License-Identifier: AGPL-3.0-or-later
//! Versioned create-only log over an object store (see the crate docs).

use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use prost::Message;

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
        }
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
            return Ok(Self::new(Arc::new(fs), root));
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
        Ok(Self::new(Arc::from(store), root.trim_start_matches('/')))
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
    pub async fn latest<M: Message + Default>(
        &self,
        key: &str,
    ) -> Result<Option<(u64, M)>, StoreError> {
        let prefix = self.path(key);
        let listing = self
            .inner
            .list_with_delimiter(Some(&prefix))
            .await
            .map_err(|e| Self::backend(key, e))?;
        let newest = listing
            .objects
            .iter()
            .filter_map(|o| {
                let name = o.location.filename()?;
                let version = name.strip_suffix(".pb")?.parse::<u64>().ok()?;
                Some((version, o.location.clone()))
            })
            .max_by_key(|(v, _)| *v);
        let Some((version, path)) = newest else {
            return Ok(None);
        };
        let bytes: Bytes = self
            .inner
            .get(&path)
            .await
            .map_err(|e| Self::backend(key, e))?
            .bytes()
            .await
            .map_err(|e| Self::backend(key, e))?;
        let value = M::decode(bytes).map_err(|source| StoreError::Corrupt {
            path: path.to_string(),
            source,
        })?;
        Ok(Some((version, value)))
    }

    /// Newest version number of `key` without reading it: one listing, no object fetch.
    pub async fn newest_version(&self, key: &str) -> Result<Option<u64>, StoreError> {
        let listing = self
            .inner
            .list_with_delimiter(Some(&self.path(key)))
            .await
            .map_err(|e| Self::backend(key, e))?;
        Ok(listing
            .objects
            .iter()
            .filter_map(|o| {
                o.location
                    .filename()?
                    .strip_suffix(".pb")?
                    .parse::<u64>()
                    .ok()
            })
            .max())
    }

    /// Deletes versions of `key` older than `keep_from`. For logs read only through their newest
    /// version (the catalog marker), which would otherwise list ever more objects.
    pub async fn trim_before(&self, key: &str, keep_from: u64) -> Result<(), StoreError> {
        let listing = self
            .inner
            .list_with_delimiter(Some(&self.path(key)))
            .await
            .map_err(|e| Self::backend(key, e))?;
        for o in listing.objects {
            let old = o
                .location
                .filename()
                .and_then(|n| n.strip_suffix(".pb"))
                .and_then(|n| n.parse::<u64>().ok())
                .is_some_and(|v| v < keep_from);
            if old {
                self.inner
                    .delete(&o.location)
                    .await
                    .map_err(|e| Self::backend(key, e))?;
            }
        }
        Ok(())
    }

    /// Names of the keys directly under `prefix` (one path segment each), sorted.
    pub async fn children(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let path = self.path(prefix);
        let listing = self
            .inner
            .list_with_delimiter(Some(&path))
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
        let mut removed = 0;
        let mut pending = vec![self.path(key)];
        while let Some(prefix) = pending.pop() {
            let listing = self
                .inner
                .list_with_delimiter(Some(&prefix))
                .await
                .map_err(|e| Self::backend(key, e))?;
            pending.extend(listing.common_prefixes);
            for object in listing.objects {
                self.inner
                    .delete(&object.location)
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
        match self
            .inner
            .put_opts(&self.object(key, version), payload, opts)
            .await
        {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. }) => Err(StoreError::Conflict {
                key: key.to_owned(),
                version,
            }),
            Err(e) => Err(Self::backend(key, e)),
        }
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
            StoreError::Backend { .. } => C::ErrorClassTransient,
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
    async fn the_newest_version_is_found_without_reading_and_old_ones_can_be_trimmed() {
        for (store, _dir) in stores().await {
            assert_eq!(store.newest_version("k").await.unwrap(), None);
            for v in 1..=5 {
                store.create("k", v, &state("x")).await.unwrap();
            }
            assert_eq!(store.newest_version("k").await.unwrap(), Some(5));
            store.trim_before("k", 4).await.unwrap();
            assert_eq!(store.newest_version("k").await.unwrap(), Some(5));
            // Versions 1-3 are gone: creating one again succeeds, 4 still conflicts.
            store.create("k", 2, &state("y")).await.unwrap();
            assert!(matches!(
                store.create("k", 4, &state("y")).await,
                Err(StoreError::Conflict { .. })
            ));
        }
    }
}
