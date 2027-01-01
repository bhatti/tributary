// SPDX-License-Identifier: AGPL-3.0-or-later
//! Node identity: one-time enrollment tokens and per-node secrets.
//!
//! Theory of operation: an operator creates a token (`<id>.<secret>`) that carries the labels the
//! node will get. The node redeems it once and receives a random secret of its own; the control
//! plane stores only SHA-256 hashes, so a leaked store cannot be replayed, and no key exists that
//! could mint credentials for other nodes. Labels come from the enrollment record, never from the
//! node. A token is used by writing the next version of its log entry, which only one of several
//! racing replicas can do, so a token enrolls at most `max_uses` distinct nodes (one unless the
//! operator says otherwise, as for pods created from one manifest) and a racing loser re-reads and
//! tries again. A node record is created once, so
//! an id cannot be taken over; to enroll again under the same id an operator revokes the old
//! record and removes it first (not built yet; use a new node id).
//!
//! Every refusal of a token (unknown, expired, used, wrong secret, node id taken) is the same
//! [`IdentityError::Refused`], so callers cannot probe which tokens exist.

use std::collections::BTreeMap;

use prost_types::Timestamp;
use tributary_proto::fleet::prv::{EnrollmentToken, NodeRecord};

use crate::{sha256_hex, Store, StoreError};

/// Why an identity operation failed.
#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    /// The token or credentials were not accepted (deliberately unspecific).
    #[error("credentials refused")]
    Refused,
    /// The object store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The operating system could not provide random bytes.
    #[error("no secure random source: {0}")]
    Random(String),
}

/// A lost create-only race means someone else got there first: the credential is refused.
fn lost_race(e: StoreError) -> IdentityError {
    match e {
        StoreError::Conflict { .. } => IdentityError::Refused,
        StoreError::Backend { .. }
        | StoreError::DeadlineExceeded { .. }
        | StoreError::Corrupt { .. } => IdentityError::Store(e),
    }
}

/// How often a redeemer re-reads a token after losing the race for its next version.
const CLAIM_ATTEMPTS: usize = 16;

fn token_key(id: &str) -> String {
    format!("tokens/{id}")
}

fn node_key(node_id: &str) -> String {
    format!("nodes/{node_id}")
}

/// 32 random bytes from the operating system as lowercase hex.
fn random_secret() -> Result<String, IdentityError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| IdentityError::Random(e.to_string()))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn at(ms: u64) -> Timestamp {
    Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

fn millis(t: Option<&Timestamp>) -> u64 {
    t.map_or(0, |t| t.seconds as u64 * 1000 + t.nanos as u64 / 1_000_000)
}

/// Creates an enrollment token for nodes that will get `labels`; returns `<id>.<secret>`, shown
/// once. It stops working `ttl_ms` after `now_ms`, or after `max_uses` nodes enrolled (0 is one).
pub async fn create_token(
    store: &Store,
    labels: BTreeMap<String, String>,
    now_ms: u64,
    ttl_ms: u64,
    max_uses: u32,
) -> Result<String, IdentityError> {
    create_token_as(
        store,
        ulid::Ulid::new().to_string(),
        labels,
        now_ms,
        ttl_ms,
        max_uses,
    )
    .await
}

/// Like [`create_token`] with a caller-chosen id (a ULID), which makes a retried request an
/// exact duplicate: creating the same id twice conflicts, and the secret was shown only once.
pub async fn create_token_as(
    store: &Store,
    id: String,
    labels: BTreeMap<String, String>,
    now_ms: u64,
    ttl_ms: u64,
    max_uses: u32,
) -> Result<String, IdentityError> {
    let secret = random_secret()?;
    let record = EnrollmentToken {
        id: id.clone(),
        secret_hash: sha256_hex(secret.as_bytes()),
        labels: labels.into_iter().collect(),
        expires: Some(at(now_ms + ttl_ms)),
        used_by: Vec::new(),
        max_uses,
    };
    store.create(&token_key(&id), 1, &record).await?;
    Ok(format!("{id}.{secret}"))
}

/// Whether `id` can name a node: letters, digits, `.`, `_` and `-`, starting alphanumeric (the
/// pattern of the node resource name), so a node id can never address another key (`a/b`, `..`),
/// be spelled two ways, or carry text an error would have to echo.
fn valid_node_id(id: &str) -> bool {
    let mut chars = id.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && id.len() <= 256
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Redeems `token` for `node_id`; returns the node's new secret (shown once).
pub async fn enroll(
    store: &Store,
    token: &str,
    node_id: &str,
    now_ms: u64,
) -> Result<String, IdentityError> {
    if !valid_node_id(node_id) {
        return Err(IdentityError::Refused);
    }
    let (id, secret) = token.split_once('.').ok_or(IdentityError::Refused)?;
    let mut claimed = None;
    for _ in 0..CLAIM_ATTEMPTS {
        let (version, record) = store
            .latest::<EnrollmentToken>(&token_key(id))
            .await?
            .ok_or(IdentityError::Refused)?;
        if record.used_by.len() >= record.max_uses.max(1) as usize
            || millis(record.expires.as_ref()) <= now_ms
            || sha256_hex(secret.as_bytes()) != record.secret_hash
            || store
                .latest::<NodeRecord>(&node_key(node_id))
                .await?
                .is_some()
        {
            return Err(IdentityError::Refused);
        }
        // Claim a use first: only one writer can create the next version; the others re-read.
        let mut used = record.clone();
        used.used_by.push(node_id.to_owned());
        match store.append(&token_key(id), version, &used).await {
            Ok(_) => {
                claimed = Some(record.labels);
                break;
            }
            Err(StoreError::Conflict { .. }) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    let labels = claimed.ok_or(IdentityError::Refused)?;
    let node_secret = random_secret()?;
    let node = NodeRecord {
        node_id: node_id.to_owned(),
        secret_hash: sha256_hex(node_secret.as_bytes()),
        labels,
        enrolled: Some(at(now_ms)),
        revoked: false,
    };
    store
        .create(&node_key(node_id), 1, &node)
        .await
        .map_err(lost_race)?;
    Ok(node_secret)
}

/// The record of an enrolled, unrevoked node whose secret is `secret`.
pub async fn authenticate(
    store: &Store,
    node_id: &str,
    secret: &str,
) -> Result<NodeRecord, IdentityError> {
    let (_, record) = store
        .latest::<NodeRecord>(&node_key(node_id))
        .await?
        .ok_or(IdentityError::Refused)?;
    if record.revoked || sha256_hex(secret.as_bytes()) != record.secret_hash {
        return Err(IdentityError::Refused);
    }
    Ok(record)
}

/// Marks a node revoked; its requests are refused from then on.
pub async fn revoke(store: &Store, node_id: &str) -> Result<(), IdentityError> {
    let (version, mut record) = store
        .latest::<NodeRecord>(&node_key(node_id))
        .await?
        .ok_or(IdentityError::Refused)?;
    record.revoked = true;
    store.append(&node_key(node_id), version, &record).await?;
    Ok(())
}

/// The record of one node.
pub async fn get(store: &Store, node_id: &str) -> Result<Option<NodeRecord>, StoreError> {
    Ok(store
        .latest::<NodeRecord>(&node_key(node_id))
        .await?
        .map(|(_, r)| r))
}

/// Every enrolled node, sorted by id. Reads the whole collection: for background work (a fleet
/// preview), never for an API page.
pub async fn nodes(store: &Store) -> Result<Vec<NodeRecord>, IdentityError> {
    let mut out = Vec::new();
    for id in store.children("nodes").await? {
        if let Some((_, r)) = store.latest::<NodeRecord>(&node_key(&id)).await? {
            out.push(r);
        }
    }
    Ok(out)
}

impl tributary_kernel::Classify for IdentityError {
    fn class(&self) -> tributary_kernel::ErrorClass {
        use tributary_kernel::ErrorClass as C;
        match self {
            IdentityError::Refused => C::ErrorClassUnauthorized,
            IdentityError::Store(e) => e.class(),
            IdentityError::Random(_) => C::ErrorClassInternal,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;

    fn store() -> Store {
        Store::new(Arc::new(InMemory::new()), "t")
    }

    fn labels() -> BTreeMap<String, String> {
        [("role".to_string(), "edge".to_string())].into()
    }

    #[tokio::test]
    async fn a_node_id_that_could_address_another_key_is_refused_and_spends_no_token() {
        let s = store();
        let token = create_token(&s, labels(), 1_000, 60_000, 1).await.unwrap();
        for id in ["", "a/b", "..", "a b", "n1/", "-lead", "n\u{e9}", "a%2Fb"] {
            assert!(
                matches!(
                    enroll(&s, &token, id, 2_000).await,
                    Err(IdentityError::Refused)
                ),
                "{id:?} was accepted"
            );
        }
        // The single-use token survived every refusal.
        enroll(&s, &token, "edge_1.eu-west", 3_000).await.unwrap();
    }

    #[tokio::test]
    async fn a_token_enrolls_one_node_with_the_labels_of_the_token() {
        let s = store();
        let token = create_token(&s, labels(), 1_000, 60_000, 0).await.unwrap();
        let secret = enroll(&s, &token, "n1", 2_000).await.unwrap();
        let record = authenticate(&s, "n1", &secret).await.unwrap();
        assert_eq!(record.labels.get("role").map(String::as_str), Some("edge"));
        // The same token cannot enroll a second node.
        assert!(matches!(
            enroll(&s, &token, "n2", 3_000).await,
            Err(IdentityError::Refused)
        ));
    }

    #[tokio::test]
    async fn expired_malformed_and_wrong_secret_tokens_are_refused_alike() {
        let s = store();
        let token = create_token(&s, labels(), 1_000, 1_000, 0).await.unwrap();
        assert!(matches!(
            enroll(&s, &token, "n1", 2_000).await,
            Err(IdentityError::Refused)
        ));
        assert!(matches!(
            enroll(&s, "garbage", "n1", 0).await,
            Err(IdentityError::Refused)
        ));
        let (id, _) = token.split_once('.').unwrap();
        let forged = format!("{id}.{}", "0".repeat(64));
        assert!(matches!(
            enroll(&s, &forged, "n1", 1_500).await,
            Err(IdentityError::Refused)
        ));
        // None of those burned the real token.
        assert!(enroll(&s, &token, "n1", 1_500).await.is_ok());
    }

    #[tokio::test]
    async fn a_taken_node_id_cannot_be_enrolled_again() {
        let s = store();
        let t1 = create_token(&s, labels(), 0, 60_000, 0).await.unwrap();
        let t2 = create_token(&s, labels(), 0, 60_000, 0).await.unwrap();
        enroll(&s, &t1, "n1", 1).await.unwrap();
        assert!(matches!(
            enroll(&s, &t2, "n1", 2).await,
            Err(IdentityError::Refused)
        ));
        // The refusal did not burn the second token.
        assert!(enroll(&s, &t2, "n2", 3).await.is_ok());
    }

    #[tokio::test]
    async fn a_wrong_secret_or_a_revoked_node_is_refused() {
        let s = store();
        let token = create_token(&s, labels(), 0, 60_000, 0).await.unwrap();
        let secret = enroll(&s, &token, "n1", 1).await.unwrap();
        assert!(matches!(
            authenticate(&s, "n1", "nope").await,
            Err(IdentityError::Refused)
        ));
        assert!(matches!(
            authenticate(&s, "ghost", &secret).await,
            Err(IdentityError::Refused)
        ));
        revoke(&s, "n1").await.unwrap();
        assert!(matches!(
            authenticate(&s, "n1", &secret).await,
            Err(IdentityError::Refused)
        ));
        assert_eq!(nodes(&s).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn racing_enrollments_with_one_token_produce_one_node() {
        let s = store();
        let token = create_token(&s, labels(), 0, 60_000, 0).await.unwrap();
        let (a, b, c) = tokio::join!(
            enroll(&s, &token, "a", 1),
            enroll(&s, &token, "b", 1),
            enroll(&s, &token, "c", 1)
        );
        assert_eq!([a, b, c].iter().filter(|r| r.is_ok()).count(), 1);
    }

    #[test]
    fn secrets_are_long_and_do_not_repeat() {
        let (a, b) = (random_secret().unwrap(), random_secret().unwrap());
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
    }

    #[tokio::test]
    async fn a_multi_use_token_enrolls_that_many_distinct_nodes_and_no_more() {
        let s = store();
        let token = create_token(&s, labels(), 0, 60_000, 2).await.unwrap();
        let first = enroll(&s, &token, "pod-0", 1).await.unwrap();
        let second = enroll(&s, &token, "pod-1", 2).await.unwrap();
        assert_ne!(first, second, "each node gets its own secret");
        assert!(matches!(
            enroll(&s, &token, "pod-2", 3).await,
            Err(IdentityError::Refused)
        ));
        // A node id cannot enroll twice, and each node's secret opens only its own record.
        assert!(matches!(
            enroll(&s, &token, "pod-0", 4).await,
            Err(IdentityError::Refused)
        ));
        assert!(authenticate(&s, "pod-0", &first).await.is_ok());
        assert!(authenticate(&s, "pod-0", &second).await.is_err());
    }

    #[tokio::test]
    async fn pods_that_start_together_all_get_in_even_when_they_race_for_the_token() {
        let s = store();
        let token = create_token(&s, labels(), 0, 60_000, 8).await.unwrap();
        let mut joins = Vec::new();
        for i in 0..8 {
            let (s, token) = (s.clone(), token.clone());
            joins.push(tokio::spawn(async move {
                enroll(&s, &token, &format!("pod-{i}"), 1).await
            }));
        }
        for j in joins {
            j.await.unwrap().unwrap();
        }
        assert_eq!(nodes(&s).await.unwrap().len(), 8);
    }
}
