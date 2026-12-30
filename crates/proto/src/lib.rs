// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Generated types for every `.proto` in `proto/tributary` (`v1` public, `prv` internal). The data model lives in
//! proto first (design rule 5); this crate only exposes it.
//!
//! # Architecture Context
//! Regenerate with `buf generate`. Domain crates depend on this crate for data types and
//! define behaviour as Rust traits.

#![allow(
    missing_docs,
    clippy::all,
    clippy::wildcard_enum_match_arm,
    clippy::let_underscore_must_use
)]

/// Shared ids and error classes.
pub mod common {
    /// Version 1.
    pub mod v1 {
        include!("generated/tributary/common/v1/tributary.common.v1.rs");
    }
}
/// Events and batches.
pub mod event {
    /// Version 1.
    pub mod v1 {
        include!("generated/tributary/event/v1/tributary.event.v1.rs");
    }
}
/// Node configuration.
pub mod config {
    /// Version 1.
    pub mod v1 {
        include!("generated/tributary/config/v1/tributary.config.v1.rs");
    }
}
/// Fleet groups, config versions and node sync messages.
pub mod fleet {
    /// Version 1.
    pub mod v1 {
        include!("generated/tributary/fleet/v1/tributary.fleet.v1.rs");
    }
    /// Internal messages: node sync protocol and stored state. Not part of the public API.
    pub mod prv {
        include!("generated/tributary/fleet/prv/tributary.fleet.prv.rs");
    }
}

/// Node runtime reports.
pub mod runtime {
    /// Internal messages.
    pub mod prv {
        include!("generated/tributary/runtime/prv/tributary.runtime.prv.rs");
    }
}

/// Standard Google API types we serve (generated from the googleapis proto in our buf deps).
pub mod google {
    /// `google.rpc.Status`.
    pub mod rpc {
        include!("generated/google/rpc/google.rpc.rs");
    }
    /// AIP-151 long-running operations.
    pub mod longrunning {
        include!("generated/google/longrunning/google.longrunning.rs");
    }
}

/// The compiled descriptor set of every proto (with imports), for reflection-based
/// parsing and validation of config.
pub const DESCRIPTOR_SET: &[u8] = include_bytes!("generated/descriptor.binpb");
