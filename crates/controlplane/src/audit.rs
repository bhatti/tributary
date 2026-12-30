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

fn millis(t: Option<&Timestamp>) -> u64 {
    t.map_or(0, |t| t.seconds as u64 * 1000 + t.nanos as u64 / 1_000_000)
}

/// Appends an audit entry for a call.
pub async fn audit(
    store: &Store,
    caller: &str,
    method: &str,
    resource: &str,
    now_ms: u64,
) -> Result<(), StoreError> {
    let id = ulid::Ulid::new().to_string();
    let entry = AuditEntry {
        id: id.clone(),
        time: Some(at(now_ms)),
        caller: caller.to_owned(),
        method: method.to_owned(),
        resource: resource.to_owned(),
    };
    store.create(&format!("audit/{id}"), 1, &entry).await
}

/// All audit entries, oldest first (by time, then id).
pub async fn audit_entries(store: &Store) -> Result<Vec<AuditEntry>, StoreError> {
    let mut out = Vec::new();
    for id in store.children("audit").await? {
        if let Some((_, e)) = store.latest::<AuditEntry>(&format!("audit/{id}")).await? {
            out.push(e);
        }
    }
    out.sort_by(|a, b| (millis(a.time.as_ref()), &a.id).cmp(&(millis(b.time.as_ref()), &b.id)));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn audit_entries_are_kept_in_order() {
        let s = Store::new(Arc::new(InMemory::new()), "tenants/acme");
        audit(&s, "u1", "/m/A", "tenants/acme/nodes/n1", 1)
            .await
            .unwrap();
        audit(&s, "u2", "/m/B", "", 2).await.unwrap();
        let all = audit_entries(&s).await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(
            (all[0].method.as_str(), all[0].caller.as_str()),
            ("/m/A", "u1")
        );
        assert_eq!(all[1].caller, "u2");
    }
}
