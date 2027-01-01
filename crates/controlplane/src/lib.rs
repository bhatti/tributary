// SPDX-License-Identifier: AGPL-3.0-or-later
//! Control-plane state on an object store.
//!
//! Theory of operation: every piece of shared state (a release's rollout state) is a *versioned log* of immutable objects `<key>/<version:020>.pb`. A writer who read
//! version N writes N+1 with a create-only put; exactly one concurrent writer wins and the others
//! get [`StoreError::Conflict`] and re-read. Create-only put works on every backend (S3, GCS,
//! Azure, local files), needs no ETag support, and keeps history for audit and restore. Because
//! the store is the only shared state, any number of control-plane replicas can run at once: each
//! serves any agent, and concurrent writers are serialized by the create-only put.
//!
//! Reads list the key's prefix, so cost grows with the number of versions; compaction (delete
//! all but the newest few) is a maintenance step, not part of the write path.

mod access;
pub mod admin;
pub mod apierr;
mod audit;
pub mod catalog;
mod digest;
pub mod identity;
pub mod jobs;
mod leader;
pub mod leader_jobs;
mod listing;
mod log;
pub mod mount;
mod pacer;
pub mod quota;
pub mod release;
pub mod rest;
mod rollouts;
mod snapshot;
mod sorted;
pub mod usage;

pub use digest::sha256_hex;
pub use leader::{Leader, LeaderError, LeaderOptions};

pub use log::{Store, StoreError};
