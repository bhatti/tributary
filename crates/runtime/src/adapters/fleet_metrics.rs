// SPDX-License-Identifier: AGPL-3.0-or-later

//! Metric labels of the fleet adapter and the zero emission of its series. Every label value of
//! `tributary_fleet_*` comes from a closed set defined here (a protobuf enum or an exhaustive
//! `match`), and the same sets create the series at zero, so a rate over the first interval is
//! exact and a new enum value cannot appear in a scrape without its zero series.

use tributary_proto::fleet::prv::{ApplyStatus, FleetErrorCode, TaskKind, TaskOutcome};

use super::fleet::{AgentError, StepReport};

/// The value of the `code` label of `tributary_fleet_refused_total`.
pub(super) fn code_label(code: FleetErrorCode) -> &'static str {
    match code {
        FleetErrorCode::FleetErrorCodeUnspecified => "Unspecified",
        FleetErrorCode::FleetErrorCodeNotGranted => "NotGranted",
        FleetErrorCode::FleetErrorCodeInvalid => "Invalid",
        FleetErrorCode::FleetErrorCodeUnavailable => "Unavailable",
        FleetErrorCode::FleetErrorCodeUnauthenticated => "Unauthenticated",
        FleetErrorCode::FleetErrorCodeThrottled => "Throttled",
        FleetErrorCode::FleetErrorCodeTooLarge => "TooLarge",
    }
}

/// Every value of a protobuf enum, unspecified first. Label sets are built from these, so a new
/// enum value gets its zero series without a second list to keep in step.
fn variants<E: TryFrom<i32>>() -> impl Iterator<Item = E> {
    (0..).map_while(|n| E::try_from(n).ok())
}

/// Creates the leader's fleet series at zero, so a rate over the first interval is exact.
pub(crate) fn zero_control_series() {
    for code in variants::<FleetErrorCode>() {
        metrics::counter!("tributary_fleet_refused_total", "code" => code_label(code)).increment(0);
    }
    for outcome in variants::<TaskOutcome>() {
        metrics::counter!("tributary_fleet_task_results_total", "outcome" => format!("{outcome:?}"))
            .increment(0);
    }
}

/// How a heartbeat round ended: the `result` label of `tributary_fleet_heartbeats_total`.
#[derive(Clone, Copy)]
pub(super) enum RoundResult {
    Ok,
    Unreachable,
    Refused,
    Throttled,
    NotEnrolled,
    Error,
}

impl RoundResult {
    const ALL: [RoundResult; 6] = [
        RoundResult::Ok,
        RoundResult::Unreachable,
        RoundResult::Refused,
        RoundResult::Throttled,
        RoundResult::NotEnrolled,
        RoundResult::Error,
    ];

    pub(super) fn label(self) -> &'static str {
        match self {
            RoundResult::Ok => "ok",
            RoundResult::Unreachable => "unreachable",
            RoundResult::Refused => "refused",
            RoundResult::Throttled => "throttled",
            RoundResult::NotEnrolled => "not_enrolled",
            RoundResult::Error => "error",
        }
    }

    pub(super) fn of(result: &Result<StepReport, AgentError>) -> Self {
        match result {
            Ok(_) => RoundResult::Ok,
            Err(AgentError::Unreachable(_)) => RoundResult::Unreachable,
            Err(AgentError::BadReply(_)) => RoundResult::Refused,
            Err(AgentError::Throttled { .. }) => RoundResult::Throttled,
            Err(AgentError::NotEnrolled) => RoundResult::NotEnrolled,
            Err(AgentError::State(_)) | Err(AgentError::Id(_)) | Err(AgentError::Software(_)) => {
                RoundResult::Error
            }
        }
    }
}

/// The `result` label of `tributary_fleet_tasks_total`.
pub(super) fn task_result_label(completed: bool) -> &'static str {
    if completed {
        "completed"
    } else {
        "failed"
    }
}

/// The `result` label of `tributary_fleet_software_updates_total`.
pub(super) fn software_result_label(staged: bool) -> &'static str {
    if staged {
        "staged"
    } else {
        "refused"
    }
}

/// Creates the agent's fleet series at zero, so a rate over the first interval is exact.
pub(super) fn zero_agent_series() {
    for result in RoundResult::ALL {
        metrics::counter!("tributary_fleet_heartbeats_total", "result" => result.label())
            .increment(0);
    }
    for kind in variants::<TaskKind>() {
        for completed in [true, false] {
            metrics::counter!("tributary_fleet_tasks_total", "kind" => format!("{kind:?}"), "result" => task_result_label(completed))
                .increment(0);
        }
    }
    for status in variants::<ApplyStatus>() {
        metrics::counter!("tributary_fleet_config_apply_total", "status" => format!("{status:?}"))
            .increment(0);
    }
    for staged in [true, false] {
        metrics::counter!("tributary_fleet_software_updates_total", "result" => software_result_label(staged))
            .increment(0);
    }
    metrics::counter!("tributary_fleet_cache_rejected_total").increment(0);
    metrics::counter!("tributary_fleet_cache_write_errors_total").increment(0);
}
