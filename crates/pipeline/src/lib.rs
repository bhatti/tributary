// SPDX-License-Identifier: AGPL-3.0-or-later

//! # Purpose
//! Runs a configured chain of VRL programs over events and reports a [`TransformResult`] for each:
//! passed (maybe modified), or dropped with a named reason. Never panics on bad data and never
//! discards silently.
//!
//! # Architecture Context
//! Pure CPU work, no I/O and no actors; the runtime port calls [`Pipeline::run`] from a stage
//! actor. VRL is compiled once at config load (`tributary-config` checks it) and again here to
//! build the executable stage.
//!
//! # Examples
//! ```
//! use tributary_pipeline::Pipeline;
//! use tributary_proto::config::v1::{transform, Transform, VrlTransform};
//! use tributary_proto::event::v1::Event;
//! let vrl = Transform { kind: Some(transform::Kind::Vrl(VrlTransform {
//!     source: r#".attributes.env = "prod""#.into(),
//! })) };
//! let mut p = Pipeline::build(&[vrl], &|_| Err("no files".into())).unwrap();
//! let out = p.run(Event::default());
//! assert_eq!(out.out_count(), 1);
//! ```

mod breaker;
mod convert;
mod native;
mod stage;

pub use breaker::{rfc3339_nanos, Breaker, BreakerError, Broken, Taken};
pub use stage::{
    check_aggregate, compile_program, CompileError, FilterError, Pipeline, RouteFilter,
};
