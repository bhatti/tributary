// SPDX-License-Identifier: AGPL-3.0-or-later
//! Gives a backend that lists in directory order the listing order of every cloud object store.
//!
//! Theory of operation: a page of a list API reads the listing from a cursor and stops after the
//! page, which is only right when the backend lists keys in ascending order, as S3, GCS, Azure and
//! the in-memory store do. The local file system lists in directory order, so a listing from a
//! cursor could skip keys. [`SortedListing`] sorts a listing before it is read; the cost is the
//! whole listing, which is acceptable for the single-machine store it is used for and is what
//! keeps one page implementation correct for every backend.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

/// `inner` with listings in ascending key order.
#[derive(Debug)]
pub(crate) struct SortedListing<T> {
    inner: Arc<T>,
}

impl<T> SortedListing<T> {
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }
}

impl<T: ObjectStore> fmt::Display for SortedListing<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SortedListing({})", self.inner)
    }
}

/// The objects of `listing`, ascending by key (an error is delivered first).
fn ascending(
    listing: BoxStream<'static, Result<ObjectMeta>>,
) -> BoxStream<'static, Result<ObjectMeta>> {
    stream::once(async move {
        let all: Result<Vec<ObjectMeta>> = listing.try_collect().await;
        all.map(|mut objects| {
            objects.sort_by(|a, b| a.location.cmp(&b.location));
            stream::iter(objects.into_iter().map(Ok))
        })
    })
    .try_flatten()
    .boxed()
}

#[tonic::async_trait]
#[deny(clippy::missing_trait_methods)]
impl<T: ObjectStore> ObjectStore for SortedListing<T> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        ascending(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        ascending(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use object_store::local::LocalFileSystem;
    use object_store::ObjectStoreExt;

    use super::*;

    #[tokio::test]
    async fn a_listing_is_ascending_whatever_order_the_backend_lists_in() {
        let dir = tempfile::tempdir().unwrap();
        let fs = SortedListing::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        for name in (0..60).map(|i| format!("n{}", (i * 37) % 61)).chain([
            "n-1".to_owned(),
            "n".to_owned(),
            "a.b".to_owned(),
            "a".to_owned(),
        ]) {
            fs.put(
                &Path::from(format!("nodes/{name}/1.pb")),
                PutPayload::from(vec![1]),
            )
            .await
            .unwrap();
        }
        let listed: Vec<Path> = fs
            .list(Some(&Path::from("nodes")))
            .map_ok(|o| o.location)
            .try_collect()
            .await
            .unwrap();
        let mut sorted = listed.clone();
        sorted.sort();
        assert_eq!(listed, sorted);
        assert_eq!(listed.len(), 64);
        let after: Vec<Path> = fs
            .list_with_offset(Some(&Path::from("nodes")), &Path::from("nodes/m/~"))
            .map_ok(|o| o.location)
            .try_collect()
            .await
            .unwrap();
        assert!(after.iter().all(|p| *p > Path::from("nodes/m/~")));
    }
}
