//! Pure projection classifiers mapping T3 thread/run JSON snapshots into
//! rex-wave [`Activity`], [`Observation`], and [`TerminalTurnState`] values.

use super::*;

pub(super) fn is_already_archived(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("already archived") || lower.contains("not found")
}

pub(super) fn is_benign_stop_rejection(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("no active run")
        || lower.contains("not running")
        || lower.contains("already stopped")
        || lower.contains("not found")
}

pub(super) fn classify_t3_missing_or_archived(msg: &str) -> Option<Observation> {
    let lower = msg.to_ascii_lowercase();
    // T3 HTTP errors include the request path (`GET /api/orchestration/threads/t3%3A<wave>%3A<role>... returned HTTP <status>: <body>`).
    // Inspect only the status+body suffix after `returned http ` when present so wave/role names
    // containing `archived` or `404` cannot false-match on a 401/403/400 response.
    let body = lower
        .find("returned http ")
        .map(|idx| &lower[idx..])
        .unwrap_or(lower.as_str());
    if body.contains("returned http 404")
        || body.contains("not found")
        || body.contains("unknown thread")
        || body.contains("no such thread")
        || body.contains("does not exist")
        || body.contains("thread deleted")
        || body.contains("thread_not_found")
    {
        Some(Observation::activity(Activity::Errored {
            error: format!("host thread missing after restart ({msg})"),
        }))
    } else if body.contains("returned http 410")
        || body.contains("already archived")
        || body.contains("thread archived")
        || body.contains("is archived")
    {
        Some(Observation::archived())
    } else {
        None
    }
}

pub(super) fn projection_advanced_past_failure(proj: &Value) -> bool {
    if projection_turn_slot_count(proj) < 2 {
        return false;
    }
    if classify_projection_terminal_state(proj) == TerminalTurnState::Suppressed {
        return false;
    }
    if proj
        .get("runs")
        .and_then(|v| v.as_array())
        .is_some_and(|a| !a.is_empty())
    {
        return true;
    }
    if active_pending_interaction(proj).is_some() {
        return true;
    }
    matches!(
        proj.get("thread")
            .and_then(|t| derive_shell_observation(t, None)),
        Some(
            ShellObservation::Working
                | ShellObservation::Blocked { .. }
                | ShellObservation::Idle {
                    mirror_candidate: true,
                }
        )
    )
}

pub(super) fn classify_projection_terminal_state(proj: &Value) -> TerminalTurnState {
    if active_pending_interaction(proj).is_some() {
        return TerminalTurnState::InProgress;
    }
    let thread_obs = proj
        .get("thread")
        .and_then(|t| derive_shell_observation(t, None));
    if let Some(runs) = proj
        .get("runs")
        .and_then(|v| v.as_array())
        .filter(|a| !a.is_empty())
        && let Some((_, latest)) = runs.iter().enumerate().max_by_key(|(idx, r)| {
            (
                r.get("ordinal")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(*idx as u64),
                *idx,
            )
        })
        && let Some(status) = latest.get("status").and_then(|v| v.as_str())
    {
        return match status {
            "preparing" | "queued" | "starting" | "running" | "waiting" => {
                TerminalTurnState::InProgress
            }
            "failed" | "interrupted" | "cancelled" | "rolled_back" => TerminalTurnState::Suppressed,
            other if rex_wave_api::wave::is_refusal_stop_reason(other) => {
                TerminalTurnState::Suppressed
            }
            "idle" | "completed" => {
                if extract_explicit_stop_refusal(latest).is_some()
                    || matches!(
                        thread_obs,
                        Some(
                            ShellObservation::Refused(_)
                                | ShellObservation::Errored(_)
                                | ShellObservation::Idle {
                                    mirror_candidate: false,
                                }
                        )
                    )
                {
                    TerminalTurnState::Suppressed
                } else {
                    TerminalTurnState::Completed
                }
            }
            _ => TerminalTurnState::InProgress,
        };
    }
    match thread_obs {
        Some(ShellObservation::Working | ShellObservation::Blocked { .. }) => {
            TerminalTurnState::InProgress
        }
        Some(
            ShellObservation::Refused(_)
            | ShellObservation::Errored(_)
            | ShellObservation::Idle {
                mirror_candidate: false,
            }
            | ShellObservation::Archived,
        ) => TerminalTurnState::Suppressed,
        Some(ShellObservation::Idle {
            mirror_candidate: true,
        })
        | None => TerminalTurnState::Completed,
    }
}

pub(super) fn derive_activity_from_projection(proj: &Value) -> Option<Activity> {
    let thread_obs = proj
        .get("thread")
        .and_then(|t| derive_shell_observation(t, None));
    if let Some(runs) = proj.get("runs").and_then(|v| v.as_array())
        && let Some((_, latest)) = runs.iter().enumerate().max_by_key(|(idx, r)| {
            (
                r.get("ordinal")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(*idx as u64),
                *idx,
            )
        })
        && let Some(status) = latest.get("status").and_then(|v| v.as_str())
    {
        return match status {
            "preparing" | "queued" | "starting" | "running" | "waiting" => Some(Activity::Working),
            "failed" => {
                if let Some(reason) = extract_refusal_reason(latest) {
                    return Some(Activity::Refused { reason });
                }
                let err = latest
                    .get("error")
                    .or_else(|| latest.get("lastError"))
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("T3 run failed")
                    .to_owned();
                Some(Activity::Errored { error: err })
            }
            "idle" | "completed" => {
                if let Some(reason) = extract_explicit_stop_refusal(latest) {
                    return Some(Activity::Refused { reason });
                }
                match thread_obs {
                    Some(ShellObservation::Refused(reason)) => Some(Activity::Refused { reason }),
                    Some(ShellObservation::Errored(error)) => Some(Activity::Errored { error }),
                    _ => Some(Activity::Idle),
                }
            }
            "interrupted" | "cancelled" | "rolled_back" => Some(Activity::Idle),
            other if rex_wave_api::wave::is_refusal_stop_reason(other) => Some(Activity::Refused {
                reason: extract_refusal_reason(latest).unwrap_or_else(|| other.to_owned()),
            }),
            _ => None,
        };
    }
    match thread_obs {
        Some(ShellObservation::Working) => Some(Activity::Working),
        Some(ShellObservation::Refused(reason)) => Some(Activity::Refused { reason }),
        Some(ShellObservation::Errored(error)) => Some(Activity::Errored { error }),
        Some(ShellObservation::Idle { .. }) => Some(Activity::Idle),
        _ => None,
    }
}
