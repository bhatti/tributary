// SPDX-License-Identifier: AGPL-3.0-or-later
//! The audit trail of the admin API: create-only entries named by ULID, so they sort by time and
//! cannot be rewritten. Who may call is decided before a method runs (PlexSpaces access
//! declarations in the protos), so an entry records the verified caller of a mutation (a refused call never reaches us).

use prost_types::Timestamp;
use tributary_proto::fleet::v1::AuditEntry;

use crate::{Store, StoreError};

fn at(ms: u64) -> Timestamp {
    Timestamp {
        seconds: (ms / 1000) as i64,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

/// Appends an audit entry for a call. `request_id` is the id the logs and the response carry.
pub async fn audit(
    store: &Store,
    caller: &str,
    method: &str,
    resource: &str,
    request_id: &str,
    now_ms: u64,
) -> Result<(), StoreError> {
    // The id carries the call's time, so entries list in the order the calls were made.
    let id = ulid::Ulid::from_parts(now_ms, ulid::Ulid::new().random()).to_string();
    let entry = AuditEntry {
        id: id.clone(),
        time: Some(at(now_ms)),
        caller: caller.to_owned(),
        method: method.to_owned(),
        resource: resource.to_owned(),
        request_id: request_id.to_owned(),
    };
    store.create(&audit_key(&id), 1, &entry).await
}

pub(crate) const PREFIX: &str = "audit";

fn audit_key(id: &str) -> String {
    format!("{PREFIX}/{id}")
}

/// The entry `id`.
pub(crate) async fn get(store: &Store, id: &str) -> Result<Option<AuditEntry>, StoreError> {
    Ok(store
        .latest::<AuditEntry>(&audit_key(id))
        .await?
        .map(|(_, e)| e))
}

#[cfg(test)]
pub(crate) async fn all(store: &Store) -> Vec<AuditEntry> {
    let mut out = Vec::new();
    for id in store.children(PREFIX).await.unwrap() {
        out.extend(get(store, &id).await.unwrap());
    }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn audit_entries_are_kept_in_order_with_their_request_id() {
        let s = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        let (r1, r2) = ("01JABCDEFGHJKMNPQRSTVWXYZ0", "01JABCDEFGHJKMNPQRSTVWXYZ1");
        audit(&s, "u1", "/m/A", "tenants/acme/nodes/n1", r1, 1)
            .await
            .unwrap();
        audit(&s, "u2", "/m/B", "", r2, 2).await.unwrap();
        let all = all(&s).await;
        assert_eq!(all.len(), 2);
        assert_eq!(
            (
                all[0].method.as_str(),
                all[0].caller.as_str(),
                all[0].request_id.as_str()
            ),
            ("/m/A", "u1", r1)
        );
        assert_eq!(all[1].request_id, r2);
    }
}
