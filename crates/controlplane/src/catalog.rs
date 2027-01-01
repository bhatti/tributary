// SPDX-License-Identifier: AGPL-3.0-or-later
//! Where groups and config fragment versions live in the store.
//!
//! Keys use the last segment of the resource name (`tenants/{t}/groups/{g}` is stored as
//! `groups/{g}`); the tenant is the store root, so tenants never share keys.

use prost::Message;
use tributary_proto::config::v1::NodeConfig;
use tributary_proto::fleet::prv::{CatalogMarker, SoftwareOffer};
use tributary_proto::fleet::v1::{ConfigFragment, ConfigFragmentVersion, Group, ResolvedConfig};

use crate::{sha256_hex, Store, StoreError};

/// Last path segment of a resource name.
pub(crate) fn short(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

pub(crate) fn group_key(id: &str) -> String {
    format!("groups/{id}")
}

/// The key of a fragment version, `fragment-versions/{fragment}/{ulid}`: the versions of one
/// fragment are one collection, so listing them reads no other fragment's.
pub(crate) fn fragment_key(name: &str) -> String {
    let mut parts = name.rsplit('/');
    let ulid = parts.next().unwrap_or(name);
    let fragment = parts.nth(1).unwrap_or_default();
    format!("fragment-versions/{fragment}/{ulid}")
}

/// The collection of the versions of the fragment named `name`.
pub(crate) fn fragment_versions_prefix(fragment: &str) -> String {
    format!("fragment-versions/{}", short(fragment))
}

pub(crate) fn software_key(version: &str) -> String {
    format!("software/{version}")
}

pub(crate) fn rollout_key(group_name: &str) -> String {
    format!("rollouts/{}", short(group_name))
}

/// One shard of a group's rollout: the node records whose ids hash to it.
pub(crate) fn rollout_shard_key(group_name: &str, shard: u32) -> String {
    format!("rollout-shards/{}/{shard}", short(group_name))
}

const MARKER: &str = "catalog/marker";

/// Newest marker versions always kept; older ones are deleted once past the store's safety age
/// (`Store::trim`) so reading the newest stays a short listing. Only the number of the newest
/// version is read, and a stalled `touch` that re-creates a trimmed number leaves it unmoved, but
/// whatever it announced was stored before it began, so a later touch (which moved it) covers it.
const MARKER_KEPT: usize = 4;

/// Records that something a heartbeat depends on changed, after the change itself is stored (a
/// replica that sees the new generation therefore sees the change). Other replicas notice within
/// their snapshot's refresh interval.
pub async fn touch(store: &Store, changed: &str) -> Result<(), StoreError> {
    let marker = CatalogMarker {
        changed: changed.chars().take(256).collect(),
    };
    for _ in 0..8 {
        let next = generation(store).await? + 1;
        match store.create(MARKER, next, &marker).await {
            Ok(()) => return store.trim(MARKER, MARKER_KEPT).await,
            Err(StoreError::Conflict { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(StoreError::Conflict {
        key: MARKER.to_owned(),
        version: 0,
    })
}

/// The catalog generation: how many changes have been recorded (0 for a store with none).
pub async fn generation(store: &Store) -> Result<u64, StoreError> {
    Ok(store.newest_version(MARKER).await?.unwrap_or(0))
}

/// Stores a new revision of a group (the next version of its log). The etag is set to the digest
/// of the group's content, so every content change starts a new rollout and an identical
/// resubmission only restarts one that finds every node already up to date.
pub async fn put_group(store: &Store, group: &Group) -> Result<(), StoreError> {
    let key = group_key(short(&group.name));
    let latest = store.latest::<Group>(&key).await?;
    let mut revision = group.clone();
    revision.etag.clear();
    revision.etag = sha256_hex(&revision.encode_to_vec());
    // The release comes first: a failure leaves the old group in force, never a group without one.
    let prior = latest.as_ref().map(|(_, g)| g.etag.as_str());
    crate::release::record(store, &revision, prior).await?;
    store
        .append(&key, latest.as_ref().map_or(0, |(v, _)| *v), &revision)
        .await?;
    touch(store, &format!("group {}", short(&group.name))).await
}

/// The newest revision of a group.
pub async fn get_group(store: &Store, id: &str) -> Result<Option<Group>, StoreError> {
    Ok(store.latest::<Group>(&group_key(id)).await?.map(|(_, g)| g))
}

/// The newest revision of every group, sorted by id.
pub async fn groups(store: &Store) -> Result<Vec<Group>, StoreError> {
    Ok(groups_with_versions(store)
        .await?
        .into_iter()
        .map(|(_, g)| g)
        .collect())
}

/// The newest revision of every group with its version in the group's log (which only grows),
/// sorted by id.
pub(crate) async fn groups_with_versions(store: &Store) -> Result<Vec<(u64, Group)>, StoreError> {
    let mut out = Vec::new();
    for id in store.children("groups").await? {
        if let Some(found) = store.latest::<Group>(&group_key(&id)).await? {
            out.push(found);
        }
    }
    Ok(out)
}

/// Creates a config fragment (the named container of versions); a second create conflicts.
pub async fn put_fragment(store: &Store, fragment: &ConfigFragment) -> Result<(), StoreError> {
    store
        .create(&format!("fragments/{}", short(&fragment.name)), 1, fragment)
        .await
}

/// The config fragment `id`.
pub async fn get_fragment(store: &Store, id: &str) -> Result<Option<ConfigFragment>, StoreError> {
    Ok(store
        .latest::<ConfigFragment>(&format!("fragments/{id}"))
        .await?
        .map(|(_, f)| f))
}

/// Every config fragment, sorted by id.
pub async fn fragments(store: &Store) -> Result<Vec<ConfigFragment>, StoreError> {
    let mut out = Vec::new();
    for id in store.children("fragments").await? {
        if let Some(f) = get_fragment(store, &id).await? {
            out.push(f);
        }
    }
    Ok(out)
}

/// One version of a config fragment, by its resource name.
pub async fn get_fragment_version(
    store: &Store,
    name: &str,
) -> Result<Option<ConfigFragmentVersion>, StoreError> {
    Ok(store
        .latest::<ConfigFragmentVersion>(&fragment_key(name))
        .await?
        .map(|(_, v)| v))
}

/// The fragment versions the groups pin, as stored (a pin whose stored name differs is skipped).
pub async fn pinned_versions(
    store: &Store,
    groups: &[Group],
) -> Result<Vec<ConfigFragmentVersion>, StoreError> {
    let mut versions = Vec::new();
    for g in groups {
        for r in &g.fragments {
            match get_fragment_version(store, &r.fragment_version).await? {
                Some(v) if v.name == r.fragment_version => versions.push(v),
                Some(_) | None => {}
            }
        }
    }
    Ok(versions)
}

/// Stores a config fragment version; versions are immutable, so a second write conflicts.
pub async fn put_fragment_version(
    store: &Store,
    version: &ConfigFragmentVersion,
) -> Result<(), StoreError> {
    store
        .create(&fragment_key(&version.name), 1, version)
        .await?;
    touch(store, &format!("fragment version {}", version.name)).await
}

/// The rollout header of every group that has one, as `(group id, header)`, sorted by id.
pub async fn rollouts(
    store: &Store,
) -> Result<Vec<(String, tributary_proto::fleet::prv::RolloutHeader)>, StoreError> {
    let mut out = Vec::new();
    for id in store.children("rollouts").await? {
        if let Some((_, state)) = store
            .latest::<tributary_proto::fleet::prv::RolloutHeader>(&format!("rollouts/{id}"))
            .await?
        {
            out.push((id, state));
        }
    }
    Ok(out)
}

/// Registers a software release (version, artifact location, digest, signature). Releases are
/// immutable: registering a version twice conflicts.
pub async fn put_software(store: &Store, offer: &SoftwareOffer) -> Result<(), StoreError> {
    store
        .create(&software_key(&offer.version), 1, offer)
        .await?;
    touch(store, &format!("software {}", offer.version)).await
}

/// The registered release for `version`.
pub async fn get_software(
    store: &Store,
    version: &str,
) -> Result<Option<SoftwareOffer>, StoreError> {
    Ok(store
        .latest::<SoftwareOffer>(&software_key(version))
        .await?
        .map(|(_, o)| o))
}

/// Every registered software release, sorted by version.
pub async fn software_versions(store: &Store) -> Result<Vec<SoftwareOffer>, StoreError> {
    let mut out = Vec::new();
    for v in store.children("software").await? {
        if let Some(o) = get_software(store, &v).await? {
            out.push(o);
        }
    }
    Ok(out)
}

/// Keeps the composed config with digest `sha256` as an immutable resolved config, once: the first
/// call writes `config-versions/<ULID>` and an index entry by digest, later calls return the name.
pub async fn ensure_resolved(
    store: &Store,
    sha256: &str,
    config: &NodeConfig,
    fragment_versions: Vec<String>,
) -> Result<String, StoreError> {
    let index = format!("config-index/{sha256}");
    if let Some((_, r)) = store.latest::<ResolvedConfig>(&index).await? {
        return Ok(r.name);
    }
    let ulid = ulid::Ulid::new().to_string();
    let name = format!("{}/configVersions/{ulid}", store.root());
    let resolved = ResolvedConfig {
        name: name.clone(),
        config: Some(config.clone()),
        sha256: sha256.to_owned(),
        fragment_versions,
    };
    store
        .create(&format!("config-versions/{ulid}"), 1, &resolved)
        .await?;
    // Two replicas may race to index the same digest; the winner's record is the one used.
    let pointer = ResolvedConfig {
        name: name.clone(),
        sha256: sha256.to_owned(),
        ..Default::default()
    };
    match store.create(&index, 1, &pointer).await {
        Ok(()) => Ok(name),
        Err(StoreError::Conflict { .. }) => Ok(store
            .latest::<ResolvedConfig>(&index)
            .await?
            .map_or(name, |(_, r)| r.name)),
        Err(e) => Err(e),
    }
}

/// The resolved config with this resource name.
pub async fn get_resolved(store: &Store, name: &str) -> Result<Option<ResolvedConfig>, StoreError> {
    Ok(store
        .latest::<ResolvedConfig>(&format!("config-versions/{}", short(name)))
        .await?
        .map(|(_, r)| r))
}
