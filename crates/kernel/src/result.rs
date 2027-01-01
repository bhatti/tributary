// SPDX-License-Identifier: AGPL-3.0-or-later

//! The result of running one function on one event, and the clock effect.

use tributary_proto::event::v1::{DropReason, Event};

/// Source of time. Domain code never reads the system clock directly.
pub trait Clock {
    /// Milliseconds since an arbitrary fixed epoch; must never go backwards.
    fn now_millis(&self) -> u64;
}

/// Stable lowercase label of a drop reason, used in metrics and logs.
pub fn drop_label(r: DropReason) -> &'static str {
    match r {
        DropReason::DropReasonUnspecified => "unspecified",
        DropReason::DropReasonFiltered => "filtered",
        DropReason::DropReasonInvalid => "invalid",
        DropReason::DropReasonOverflow => "overflow",
        DropReason::DropReasonSinkFailed => "sink_failed",
        DropReason::DropReasonShutdown => "shutdown",
        DropReason::DropReasonAggregated => "aggregated",
    }
}

/// Every reason an event can be dropped for (all but the never-recorded `Unspecified`): the closed
/// set of the `reason` label, so counters can start at zero.
pub const DROP_REASONS: [DropReason; 6] = [
    DropReason::DropReasonFiltered,
    DropReason::DropReasonInvalid,
    DropReason::DropReasonOverflow,
    DropReason::DropReasonSinkFailed,
    DropReason::DropReasonShutdown,
    DropReason::DropReasonAggregated,
];

/// What a function did with an event. There is no "nothing" case: dropping is explicit.
///
/// # Examples
/// ```
/// use tributary_kernel::{DropReason, TransformResult};
/// use tributary_proto::event::v1::Event;
/// let r = TransformResult::Pass(Event::default());
/// assert_eq!(r.out_count(), 1);
/// let d = TransformResult::Drop(DropReason::DropReasonFiltered);
/// assert_eq!(d.out_count(), 0);
/// ```
// Boxing `Pass` would add an allocation per event on the hot path; the result is moved, not stored.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum TransformResult {
    /// One event continues (possibly modified).
    Pass(Event),
    /// The event became several events (possibly none; an empty split is a bug, see [`TransformResult::split`]).
    Split(Vec<Event>),
    /// The event was discarded, for the stated reason.
    Drop(DropReason),
}

impl TransformResult {
    /// Builds a split; an empty list is a counted drop, not a silent loss.
    pub fn split(events: Vec<Event>) -> Self {
        if events.is_empty() {
            TransformResult::Drop(DropReason::DropReasonFiltered)
        } else {
            TransformResult::Split(events)
        }
    }

    /// Number of events that continue downstream.
    pub fn out_count(&self) -> usize {
        match self {
            TransformResult::Pass(_) => 1,
            TransformResult::Split(v) => v.len(),
            TransformResult::Drop(_) => 0,
        }
    }

    /// The drop reason, if the event was discarded.
    pub fn dropped(&self) -> Option<DropReason> {
        match self {
            TransformResult::Drop(r) => Some(*r),
            TransformResult::Pass(_) | TransformResult::Split(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reason added to the proto without joining the closed set would start without its zero.
    #[test]
    fn the_closed_set_holds_every_recordable_reason_once() {
        let known: Vec<DropReason> = (1..64)
            .filter_map(|n| DropReason::try_from(n).ok())
            .collect();
        assert_eq!(known.len(), DROP_REASONS.len());
        for r in known {
            assert_eq!(DROP_REASONS.iter().filter(|d| **d == r).count(), 1, "{r:?}");
        }
        assert!(!DROP_REASONS.contains(&DropReason::DropReasonUnspecified));
    }

    #[test]
    fn empty_split_is_a_counted_drop() {
        assert_eq!(
            TransformResult::split(vec![]).dropped(),
            Some(DropReason::DropReasonFiltered)
        );
    }

    #[test]
    fn split_of_three_has_three_outputs_and_no_drop() {
        let r = TransformResult::split(vec![Event::default(); 3]);
        assert_eq!((r.out_count(), r.dropped()), (3, None));
    }

    #[test]
    fn every_variant_either_outputs_or_names_a_reason() {
        for r in [
            TransformResult::Pass(Event::default()),
            TransformResult::split(vec![]),
            TransformResult::Drop(DropReason::DropReasonInvalid),
        ] {
            assert!(r.out_count() > 0 || r.dropped().is_some());
        }
    }
}
