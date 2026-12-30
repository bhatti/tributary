// SPDX-License-Identifier: AGPL-3.0-or-later
//! Software updates on the agent: fetch, verify, stage, switch, confirm or revert.
//!
//! Theory of operation: staged versions live in `<state>/software/<version>/tributary`; the
//! symlink `<state>/software/current` names the version the host supervisor must run (systemd,
//! Kubernetes or a launcher script executes `current/tributary` and restarts on exit code 75).
//! An update streams the artifact into a temporary file while hashing, checks the SHA-256 and
//! the Ed25519 signature over the digest's hex text against the operator-pinned key, and only
//! then moves it into place. Switching writes a `PendingUpdate` (version, previous version,
//! deadline) before flipping `current`. The restarted process must confirm itself (a healthy
//! heartbeat) before the deadline; a process that sees an expired deadline, or that finds the
//! previous version running again, flips `current` back and records the failure, which the next
//! heartbeat reports so the rollout halts instead of retrying forever. A binary that cannot
//! start at all is outside this process's reach: the supervisor's restart limit covers it.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use object_store::ObjectStoreExt;
use prost::Message;
use ring::digest::{Context, SHA256};
use ring::signature::{UnparsedPublicKey, ED25519};
use tokio::io::AsyncWriteExt;
use tokio_stream::StreamExt;
use tributary_proto::fleet::prv::{
    ApplyResult, ApplyStatus, PendingUpdate, SoftwareOffer, SoftwareState,
};

/// Largest artifact an agent downloads.
pub const MAX_ARTIFACT_BYTES: u64 = 1 << 30;
/// Exit code that asks the supervisor to start the process again (`EX_TEMPFAIL`).
pub const EXIT_RESTART: i32 = 75;

/// The software version this binary was built as; release builds stamp it with `TRIBUTARY_VERSION`.
pub const VERSION: &str = match option_env!("TRIBUTARY_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

/// Why an update was refused or failed.
#[derive(Debug, thiserror::Error)]
pub enum SoftwareError {
    /// No trusted public key is configured on this node.
    #[error("no software signing key is configured on this node")]
    NoKey,
    /// The version text is not usable as a directory name.
    #[error("invalid software version '{0}'")]
    Version(String),
    /// The artifact could not be downloaded.
    #[error("download failed: {0}")]
    Fetch(String),
    /// The artifact is larger than the limit.
    #[error("artifact exceeds {MAX_ARTIFACT_BYTES} bytes")]
    TooLarge,
    /// The digest of the download differs from the offer.
    #[error("artifact digest {got} does not match the offer {want}")]
    Digest {
        /// Digest of the downloaded bytes.
        got: String,
        /// Digest in the offer.
        want: String,
    },
    /// The signature does not verify against the trusted key.
    #[error("artifact signature does not verify")]
    Signature,
    /// The state directory could not be used.
    #[error("software directory: {0}")]
    Io(#[from] std::io::Error),
}

/// What a process learns about a pending update when it starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartOutcome {
    /// Nothing pending.
    Normal,
    /// The new version is running and must confirm before its deadline.
    Confirming,
    /// The update failed and `current` points to the previous version again; restart into it.
    Reverted,
}

/// Staged versions and the update state under one state directory.
#[derive(Debug, Clone)]
pub struct SoftwareStore {
    dir: PathBuf,
    state_file: PathBuf,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn timestamp(ms: u64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

fn millis(t: Option<&prost_types::Timestamp>) -> u64 {
    t.map_or(0, |t| {
        (t.seconds.max(0) as u64) * 1000 + (t.nanos.max(0) as u64) / 1_000_000
    })
}

/// Versions become directory names, so only a safe alphabet is accepted.
fn check_version(v: &str) -> Result<(), SoftwareError> {
    let ok = !v.is_empty()
        && v.len() <= 64
        && v.starts_with(|c: char| c.is_ascii_alphanumeric())
        && v.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '+' | '-'));
    if ok {
        Ok(())
    } else {
        Err(SoftwareError::Version(v.to_owned()))
    }
}

/// Cleanup of a temporary file or old stage; failing to remove it costs only disk space.
fn discard(r: std::io::Result<()>) {
    if let Err(e) = r {
        tracing::debug!(error = %e, "could not remove a temporary software file");
    }
}

#[cfg(unix)]
fn symlink(target: &str, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(target, link)
}

#[cfg(not(unix))]
fn symlink(_target: &str, _link: &Path) -> std::io::Result<()> {
    Err(std::io::Error::other("software updates need a unix host"))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Verifies an Ed25519 signature over the artifact digest's hex text.
pub fn verify_signature(
    key: &[u8],
    sha256_hex: &str,
    signature: &[u8],
) -> Result<(), SoftwareError> {
    UnparsedPublicKey::new(&ED25519, key)
        .verify(sha256_hex.as_bytes(), signature)
        .map_err(|_| SoftwareError::Signature)
}

/// A new Ed25519 signing key as (PKCS#8 bytes, public key bytes).
pub fn generate_signing_key() -> Result<(Vec<u8>, Vec<u8>), SoftwareError> {
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
        .map_err(|_| SoftwareError::Signature)?;
    let pair = Ed25519KeyPair::from_pkcs8(key.as_ref()).map_err(|_| SoftwareError::Signature)?;
    Ok((key.as_ref().to_vec(), pair.public_key().as_ref().to_vec()))
}

/// Signs the digest's hex text with a PKCS#8 Ed25519 key (what an agent verifies).
pub fn sign_digest(pkcs8: &[u8], sha256_hex: &str) -> Result<Vec<u8>, SoftwareError> {
    let pair =
        ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8).map_err(|_| SoftwareError::Signature)?;
    Ok(pair.sign(sha256_hex.as_bytes()).as_ref().to_vec())
}

/// SHA-256 (hex) of a file, read in chunks.
pub fn digest_file(path: &Path) -> std::io::Result<String> {
    use std::io::Read;
    let mut file = fs::File::open(path)?;
    let mut hash = Context::new(&SHA256);
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(hex(hash.finish().as_ref()))
}

/// Parses a hex string into bytes.
pub fn parse_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}

/// Hex text of bytes.
pub fn to_hex(bytes: &[u8]) -> String {
    hex(bytes)
}

impl SoftwareStore {
    /// A store under `state_dir`.
    pub fn new(state_dir: &Path) -> Self {
        Self {
            dir: state_dir.join("software"),
            state_file: state_dir.join("software-state.pb"),
        }
    }

    /// The path the host supervisor runs.
    pub fn current_binary(&self) -> PathBuf {
        self.dir.join("current").join("tributary")
    }

    /// The version `current` points to, if any.
    pub fn current(&self) -> Option<String> {
        fs::read_link(self.dir.join("current"))
            .ok()
            .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
    }

    /// The saved state; a missing or damaged file is an empty state (the damage is only a lost
    /// report, never a wrong switch, because `current` is the truth).
    pub fn load(&self) -> SoftwareState {
        fs::read(&self.state_file)
            .ok()
            .and_then(|b| SoftwareState::decode(b.as_slice()).ok())
            .unwrap_or_default()
    }

    fn save(&self, state: &SoftwareState) -> Result<(), SoftwareError> {
        let tmp = self.state_file.with_extension("tmp");
        fs::write(&tmp, state.encode_to_vec())?;
        fs::rename(&tmp, &self.state_file)?;
        Ok(())
    }

    /// Downloads, verifies and stages `offer` as `<dir>/<version>/tributary`.
    pub async fn stage(
        &self,
        offer: &SoftwareOffer,
        key: Option<&[u8]>,
    ) -> Result<(), SoftwareError> {
        let key = key.ok_or(SoftwareError::NoKey)?;
        check_version(&offer.version)?;
        verify_signature(key, &offer.sha256, &offer.signature)?;
        fs::create_dir_all(&self.dir)?;
        let tmp = self.dir.join(format!(".download-{}", ulid::Ulid::new()));
        let outcome = self.download(&offer.artifact_uri, &tmp).await;
        let digest = match outcome {
            Ok(d) => d,
            Err(e) => {
                discard(fs::remove_file(&tmp));
                return Err(e);
            }
        };
        if digest != offer.sha256 {
            discard(fs::remove_file(&tmp));
            return Err(SoftwareError::Digest {
                got: digest,
                want: offer.sha256.clone(),
            });
        }
        let target = self.dir.join(&offer.version);
        fs::create_dir_all(&target)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755))?;
        }
        fs::rename(&tmp, target.join("tributary"))?;
        Ok(())
    }

    /// Streams the artifact into `tmp`, returning its SHA-256 (hex).
    async fn download(&self, uri: &str, tmp: &Path) -> Result<String, SoftwareError> {
        let fetch = |e: String| SoftwareError::Fetch(e);
        let url = url::Url::parse(uri).map_err(|e| fetch(e.to_string()))?;
        let (store, path) = object_store::parse_url_opts(
            &url,
            std::env::vars_os().filter_map(|(k, v)| {
                Some((k.into_string().ok()?.to_lowercase(), v.into_string().ok()?))
            }),
        )
        .map_err(|e| fetch(e.to_string()))?;
        let got = store.get(&path).await.map_err(|e| fetch(e.to_string()))?;
        if got.meta.size > MAX_ARTIFACT_BYTES {
            return Err(SoftwareError::TooLarge);
        }
        let mut stream = got.into_stream();
        let mut file = tokio::fs::File::create(tmp).await?;
        let mut hash = Context::new(&SHA256);
        let mut total = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| fetch(e.to_string()))?;
            total += chunk.len() as u64;
            if total > MAX_ARTIFACT_BYTES {
                return Err(SoftwareError::TooLarge);
            }
            hash.update(&chunk);
            file.write_all(&chunk).await?;
        }
        file.sync_all().await?;
        Ok(hex(hash.finish().as_ref()))
    }

    /// Points `current` at `version` (atomic: a new link replaces the old one by rename).
    fn activate(&self, version: &str) -> Result<(), SoftwareError> {
        check_version(version)?;
        let link = self.dir.join("current");
        let tmp = self.dir.join(format!(".current-{}", ulid::Ulid::new()));
        symlink(version, &tmp)?;
        fs::rename(&tmp, &link)?;
        Ok(())
    }

    /// Switches to a staged version: records the pending update, then flips `current`.
    pub fn switch(
        &self,
        version: &str,
        running: &str,
        deadline: Duration,
    ) -> Result<(), SoftwareError> {
        check_version(version)?;
        let mut state = self.load();
        state.pending = Some(PendingUpdate {
            version: version.to_owned(),
            previous_version: running.to_owned(),
            deadline: Some(timestamp(now_ms() + deadline.as_millis() as u64)),
        });
        self.save(&state)?;
        // The previous version must stay runnable: make `current` explicit before leaving it.
        if self.current().is_none() && self.dir.join(running).join("tributary").exists() {
            self.activate(running)?;
        }
        self.activate(version)
    }

    fn finish(
        &self,
        status: ApplyStatus,
        version: &str,
        detail: &str,
    ) -> Result<(), SoftwareError> {
        let mut state = self.load();
        state.pending = None;
        state.last_result = Some(ApplyResult {
            version: version.to_owned(),
            status: status as i32,
            detail: detail.to_owned(),
            time: Some(timestamp(now_ms())),
        });
        self.save(&state)
    }

    /// Records an update that was refused or failed before the switch, so the next heartbeat
    /// reports it and the rollout stops instead of offering the same release again.
    pub fn record_failure(&self, version: &str, detail: &str) -> Result<(), SoftwareError> {
        self.finish(ApplyStatus::ApplyStatusRejected, version, detail)
    }

    fn revert(&self, pending: &PendingUpdate, detail: &str) -> Result<(), SoftwareError> {
        if self
            .dir
            .join(&pending.previous_version)
            .join("tributary")
            .exists()
        {
            self.activate(&pending.previous_version)?;
        }
        self.finish(ApplyStatus::ApplyStatusRolledBack, &pending.version, detail)
    }

    /// Gives up a pending update from outside the node (the supervisor saw the new version crash
    /// or hang before it confirmed): `current` goes back and the failure is recorded. False when
    /// nothing was pending.
    pub fn abandon_pending(&self, detail: &str) -> Result<bool, SoftwareError> {
        match self.load().pending {
            Some(p) => {
                self.revert(&p, detail)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Called once when a process starts, with the version it is running.
    pub fn on_start(&self, running: &str) -> Result<StartOutcome, SoftwareError> {
        let Some(pending) = self.load().pending else {
            return Ok(StartOutcome::Normal);
        };
        if pending.version == running {
            if now_ms() > millis(pending.deadline.as_ref()) {
                self.revert(&pending, "the new version did not confirm in time")?;
                return Ok(StartOutcome::Reverted);
            }
            return Ok(StartOutcome::Confirming);
        }
        if pending.previous_version == running {
            // The supervisor started the old version again: the switch did not hold.
            self.revert(&pending, "the previous version is running again")?;
        }
        Ok(StartOutcome::Normal)
    }

    /// Called while confirming; true when the deadline passed and the node reverted.
    pub fn check_deadline(&self) -> Result<bool, SoftwareError> {
        let Some(pending) = self.load().pending else {
            return Ok(false);
        };
        if now_ms() > millis(pending.deadline.as_ref()) {
            self.revert(&pending, "the new version did not confirm in time")?;
            return Ok(true);
        }
        Ok(false)
    }

    /// The new version is healthy: keep it, forget the pending update, drop older stages.
    pub fn confirm(&self) -> Result<(), SoftwareError> {
        let Some(pending) = self.load().pending else {
            return Ok(());
        };
        self.finish(ApplyStatus::ApplyStatusApplied, &pending.version, "")?;
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let keep = name == "current"
                    || name == pending.version
                    || name == pending.previous_version
                    || name.starts_with('.');
                if !keep && e.path().is_dir() {
                    discard(fs::remove_dir_all(e.path()));
                }
            }
        }
        Ok(())
    }

    /// True while an update waits for confirmation.
    pub fn pending(&self) -> bool {
        self.load().pending.is_some()
    }

    /// True when `running` is the version waiting for confirmation (an old process that has not
    /// exited yet must not confirm the version it is being replaced by).
    pub fn confirming(&self, running: &str) -> bool {
        self.load().pending.is_some_and(|p| p.version == running)
    }

    /// A failed update's result, if the last one failed (reported until the next attempt).
    pub fn failure(&self) -> Option<ApplyResult> {
        self.load()
            .last_result
            .filter(|r| r.status != ApplyStatus::ApplyStatusApplied as i32)
    }
}

#[cfg(test)]
mod tests {
    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    use super::*;

    struct Fixture {
        _dir: tempfile::TempDir,
        state: PathBuf,
        artifact: PathBuf,
        pair: Ed25519KeyPair,
        store: SoftwareStore,
    }

    fn fixture(content: &[u8]) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        fs::create_dir_all(&state).unwrap();
        let artifact = dir.path().join("artifact");
        fs::write(&artifact, content).unwrap();
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let store = SoftwareStore::new(&state);
        Fixture {
            _dir: dir,
            state,
            artifact,
            pair,
            store,
        }
    }

    fn digest(bytes: &[u8]) -> String {
        let mut c = Context::new(&SHA256);
        c.update(bytes);
        hex(c.finish().as_ref())
    }

    fn offer(f: &Fixture, version: &str, sha: &str) -> SoftwareOffer {
        SoftwareOffer {
            version: version.into(),
            artifact_uri: format!("file://{}", f.artifact.display()),
            sha256: sha.into(),
            signature: f.pair.sign(sha.as_bytes()).as_ref().to_vec().into(),
            health_deadline: None,
        }
    }

    #[test]
    fn keys_sign_and_hex_round_trips() {
        let (pkcs8, public) = generate_signing_key().unwrap();
        let sig = sign_digest(&pkcs8, &"ab".repeat(32)).unwrap();
        verify_signature(&public, &"ab".repeat(32), &sig).unwrap();
        assert!(verify_signature(&public, &"cd".repeat(32), &sig).is_err());
        assert_eq!(parse_hex(&to_hex(&public)).unwrap(), public);
        assert_eq!(parse_hex("zz"), None);
        assert_eq!(parse_hex("abc"), None);
    }

    #[test]
    fn a_file_digest_matches_the_stream_digest() {
        let f = fixture(b"hello");
        assert_eq!(digest_file(&f.artifact).unwrap(), digest(b"hello"));
    }

    #[tokio::test]
    async fn a_signed_artifact_is_staged_as_an_executable() {
        let f = fixture(b"binary-v2");
        let o = offer(&f, "2.0.0", &digest(b"binary-v2"));
        f.store
            .stage(&o, Some(f.pair.public_key().as_ref()))
            .await
            .unwrap();
        let staged = f.state.join("software/2.0.0/tributary");
        assert_eq!(fs::read(&staged).unwrap(), b"binary-v2");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&staged).unwrap().permissions().mode() & 0o111,
                0o111
            );
        }
    }

    #[tokio::test]
    async fn an_artifact_that_is_not_what_was_signed_is_refused_and_not_kept() {
        let f = fixture(b"tampered");
        let o = offer(&f, "2.0.0", &digest(b"binary-v2"));
        let err = f
            .store
            .stage(&o, Some(f.pair.public_key().as_ref()))
            .await
            .unwrap_err();
        assert!(matches!(err, SoftwareError::Digest { .. }), "{err}");
        assert!(!f.state.join("software/2.0.0").exists());
        let leftovers = fs::read_dir(f.state.join("software")).unwrap().count();
        assert_eq!(leftovers, 0, "the temporary download is removed");
    }

    #[tokio::test]
    async fn a_signature_from_another_key_or_no_key_is_refused() {
        let f = fixture(b"binary-v2");
        let o = offer(&f, "2.0.0", &digest(b"binary-v2"));
        let other = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let other = Ed25519KeyPair::from_pkcs8(other.as_ref()).unwrap();
        assert!(matches!(
            f.store
                .stage(&o, Some(other.public_key().as_ref()))
                .await
                .unwrap_err(),
            SoftwareError::Signature
        ));
        assert!(matches!(
            f.store.stage(&o, None).await.unwrap_err(),
            SoftwareError::NoKey
        ));
    }

    #[tokio::test]
    async fn a_version_that_is_not_a_plain_name_is_refused() {
        let f = fixture(b"x");
        for bad in ["../evil", "a/b", "", ".hidden", "v 1"] {
            let o = offer(&f, bad, &digest(b"x"));
            assert!(
                matches!(
                    f.store.stage(&o, Some(f.pair.public_key().as_ref())).await,
                    Err(SoftwareError::Version(_))
                ),
                "{bad}"
            );
        }
    }

    /// Stages `previous` and `next` directly and switches from the former to the latter.
    fn switched(f: &Fixture) {
        for v in ["1.0.0", "2.0.0"] {
            fs::create_dir_all(f.state.join("software").join(v)).unwrap();
            fs::write(f.state.join("software").join(v).join("tributary"), v).unwrap();
        }
        f.store
            .switch("2.0.0", "1.0.0", Duration::from_secs(60))
            .unwrap();
    }

    #[test]
    fn a_new_version_that_confirms_keeps_the_update() {
        let f = fixture(b"x");
        switched(&f);
        assert_eq!(f.store.current().as_deref(), Some("2.0.0"));
        assert_eq!(f.store.on_start("2.0.0").unwrap(), StartOutcome::Confirming);
        assert!(f.store.pending());
        f.store.confirm().unwrap();
        assert!(!f.store.pending());
        assert!(f.store.failure().is_none());
        assert_eq!(f.store.current().as_deref(), Some("2.0.0"));
        assert_eq!(
            f.store.load().last_result.unwrap().status,
            ApplyStatus::ApplyStatusApplied as i32
        );
    }

    #[test]
    fn a_new_version_past_its_deadline_reverts_and_reports_the_failure() {
        let f = fixture(b"x");
        switched(&f);
        let mut state = f.store.load();
        state.pending.as_mut().unwrap().deadline = Some(timestamp(1));
        f.store.save(&state).unwrap();
        assert_eq!(f.store.on_start("2.0.0").unwrap(), StartOutcome::Reverted);
        assert_eq!(f.store.current().as_deref(), Some("1.0.0"));
        let failure = f.store.failure().unwrap();
        assert_eq!(failure.version, "2.0.0");
        assert_eq!(failure.status, ApplyStatus::ApplyStatusRolledBack as i32);
        assert!(!f.store.pending());
    }

    #[test]
    fn the_supervisor_can_abandon_a_version_that_never_started() {
        let f = fixture(b"x");
        assert!(!f.store.abandon_pending("crashed").unwrap());
        switched(&f);
        assert!(f.store.abandon_pending("crashed on start").unwrap());
        assert_eq!(f.store.current().as_deref(), Some("1.0.0"));
        let failure = f.store.failure().unwrap();
        assert_eq!(failure.version, "2.0.0");
        assert_eq!(failure.detail, "crashed on start");
    }

    #[test]
    fn a_deadline_that_passes_while_running_reverts_too() {
        let f = fixture(b"x");
        switched(&f);
        assert!(!f.store.check_deadline().unwrap());
        let mut state = f.store.load();
        state.pending.as_mut().unwrap().deadline = Some(timestamp(1));
        f.store.save(&state).unwrap();
        assert!(f.store.check_deadline().unwrap());
        assert_eq!(f.store.current().as_deref(), Some("1.0.0"));
    }

    #[test]
    fn the_old_version_running_again_counts_as_a_failed_update() {
        let f = fixture(b"x");
        switched(&f);
        assert_eq!(f.store.on_start("1.0.0").unwrap(), StartOutcome::Normal);
        assert!(!f.store.pending());
        assert_eq!(f.store.current().as_deref(), Some("1.0.0"));
        assert_eq!(
            f.store.failure().unwrap().status,
            ApplyStatus::ApplyStatusRolledBack as i32
        );
    }

    #[test]
    fn a_refused_update_is_reported_until_the_next_attempt_succeeds() {
        let f = fixture(b"x");
        f.store.record_failure("2.0.0", "signature").unwrap();
        let failure = f.store.failure().unwrap();
        assert_eq!(failure.status, ApplyStatus::ApplyStatusRejected as i32);
        assert_eq!(failure.detail, "signature");
        switched(&f);
        f.store.confirm().unwrap();
        assert!(f.store.failure().is_none());
    }

    #[test]
    fn a_damaged_state_file_is_an_empty_state() {
        let f = fixture(b"x");
        fs::write(f.state.join("software-state.pb"), b"\xff\xff garbage").unwrap();
        assert_eq!(f.store.on_start("1.0.0").unwrap(), StartOutcome::Normal);
        assert!(f.store.failure().is_none());
    }
}
