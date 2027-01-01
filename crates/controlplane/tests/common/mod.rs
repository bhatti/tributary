// SPDX-License-Identifier: AGPL-3.0-or-later
//! Shared pieces of the control-plane integration tests: an object store that counts and can
//! fail, and a real PlexSpaces node with authentication on that serves the Admin API.

#![allow(dead_code)]

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use plexspaces_grpc_middleware::jwt::{sign_jwt_with_keypair, JwtClaims};
use plexspaces_grpc_middleware::JwtKeyPair;
use plexspaces_node::NodeBuilder;
use plexspaces_proto::node::v1::SecurityConfig;
use plexspaces_proto::security::v1::JwtConfig;
use tributary_controlplane::admin::Admin;
use tributary_controlplane::{mount, Store};

pub const TENANT: &str = "tenants/tributary";

/// What the code under test read.
#[derive(Debug, Default)]
struct Counts {
    listed: AtomicU64,
    gets: AtomicU64,
    outside: AtomicU64,
    allowed: Mutex<String>,
}

impl Counts {
    fn note_read(&self, path: &Path) {
        let allowed = self.allowed.lock().unwrap();
        if !allowed.is_empty() && !path.as_ref().starts_with(allowed.as_str()) {
            self.outside.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// An in-memory store that counts what the code under test reads, can fail one read, and records
/// every write path.
#[derive(Debug, Default)]
pub struct Tap {
    inner: InMemory,
    counts: Arc<Counts>,
    fail_get: Mutex<Option<String>>,
    writes: Mutex<Vec<String>>,
}

impl Tap {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Reads of objects whose path does not start with `prefix` are counted as outside.
    pub fn confine_reads_to(&self, prefix: &str) {
        *self.counts.allowed.lock().unwrap() = prefix.to_owned();
    }

    /// Reads outside the confinement so far.
    pub fn outside(&self) -> u64 {
        self.counts.outside.load(Ordering::SeqCst)
    }

    /// The next fetch of an object whose path contains `part` fails with EIO, once.
    pub fn fail_next_get_of(&self, part: &str) {
        *self.fail_get.lock().unwrap() = Some(part.to_owned());
    }

    /// Items listed and objects fetched since the last call, reset.
    pub fn take_reads(&self) -> (u64, u64) {
        (
            self.counts.listed.swap(0, Ordering::SeqCst),
            self.counts.gets.swap(0, Ordering::SeqCst),
        )
    }

    pub fn take_writes(&self) -> Vec<String> {
        std::mem::take(&mut *self.writes.lock().unwrap())
    }

    fn tap(
        &self,
        listing: BoxStream<'static, Result<ObjectMeta>>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let counts = self.counts.clone();
        listing
            .map(move |o| {
                if let Ok(o) = &o {
                    counts.listed.fetch_add(1, Ordering::SeqCst);
                    counts.note_read(&o.location);
                }
                o
            })
            .boxed()
    }
}

impl fmt::Display for Tap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Tap")
    }
}

#[tonic::async_trait]
impl ObjectStore for Tap {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let r = self.inner.put_opts(location, payload, opts).await;
        if r.is_ok() {
            self.writes.lock().unwrap().push(location.to_string());
        }
        r
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.counts.gets.fetch_add(1, Ordering::SeqCst);
        self.counts.note_read(location);
        let hit = {
            let mut fail = self.fail_get.lock().unwrap();
            match fail.as_deref() {
                Some(part) if location.as_ref().contains(part) => fail.take().is_some(),
                _ => false,
            }
        };
        if hit {
            return Err(object_store::Error::Generic {
                store: "Tap",
                source: Box::new(std::io::Error::from_raw_os_error(5)),
            });
        }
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
        self.tap(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.tap(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let r = self.inner.list_with_delimiter(prefix).await?;
        self.counts.listed.fetch_add(
            (r.objects.len() + r.common_prefixes.len()) as u64,
            Ordering::SeqCst,
        );
        for o in &r.objects {
            self.counts.note_read(&o.location);
        }
        Ok(r)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// A signed bearer token for `sub` holding `role`.
pub fn token(key: &JwtKeyPair, sub: &str, role: &str) -> String {
    token_expiring(key, sub, role, 1_700_000_000 + 4_000_000_000)
}

/// As [`token`], with the given expiry (seconds since the epoch).
pub fn token_expiring(key: &JwtKeyPair, sub: &str, role: &str, exp: i64) -> String {
    let issued = 1_700_000_000;
    sign_jwt_with_keypair(
        key,
        &JwtClaims {
            sub: sub.into(),
            iat: issued,
            exp,
            iss: "plexspaces".into(),
            tenant_id: "tributary".into(),
            roles: vec![role.into()],
            is_admin: role == "admin",
            namespaces: vec!["*".into()],
            ..Default::default()
        },
    )
    .expect("a signing key signs")
}

pub fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

/// A running node serving `admin` with authentication on.
pub struct Harness {
    pub addr: String,
    pub key: JwtKeyPair,
    pub key_pem: String,
    pub dir: tempfile::TempDir,
    running: tokio::task::JoinHandle<()>,
}

impl Harness {
    pub async fn start(admin: Admin) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("jwt-es256.pem");
        let key = JwtKeyPair::load_or_generate(&key_path).unwrap();
        let key_pem = std::fs::read_to_string(&key_path).unwrap();
        let addr = free_addr();
        let node = Arc::new(
            mount::extend(admin)(
                NodeBuilder::new("control-e2e")
                    .with_external_metrics_recorder()
                    .with_shared_db_connection_string(format!("{}/node.db", dir.path().display())),
            )
            .with_listen_addr(addr.clone())
            .build()
            .await,
        );
        let security = SecurityConfig {
            disable_auth: false,
            jwt: Some(JwtConfig {
                private_key_file: key_path.to_string_lossy().to_string(),
                ..Default::default()
            }),
            allow_insecure_node_transport: true,
            ..Default::default()
        };
        let mut spec = node.get_release_spec().await.unwrap_or_default();
        spec.runtime.get_or_insert_with(Default::default).security = Some(security.clone());
        node.set_release_spec(spec).await;
        node.service_locator()
            .register_security_config(security)
            .await
            .expect("the security config is valid");
        let running = {
            let n = node.clone();
            tokio::spawn(async move {
                if let Err(e) = n.start().await {
                    eprintln!("the test node stopped: {e}");
                }
            })
        };
        node.wait_ready().await.expect("the node starts");
        Self {
            addr,
            key,
            key_pem,
            dir,
            running,
        }
    }

    pub fn token(&self, sub: &str, role: &str) -> String {
        token(&self.key, sub, role)
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}/v1/{TENANT}{path}", self.addr)
    }

    pub async fn channel(&self) -> tonic::transport::Channel {
        tonic::transport::Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect()
            .await
            .unwrap()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.running.abort();
    }
}

/// An authenticated request.
pub fn bearer<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut r = tonic::Request::new(message);
    r.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    r
}

/// A store over `tap`, as the leader opens one.
pub fn store_over(tap: &Arc<Tap>) -> Store {
    Store::new(tap.clone(), TENANT)
}
