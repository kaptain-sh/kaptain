// Copyright 2026 The Kaptain Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Count starts within each rolling window, including work still in progress.

use std::collections::HashSet;

use chrono::DateTime;
use chrono_tz::Tz;
use croner::Cron;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::{DisruptionReason, DisruptionRecord, DisruptionRule};
use kube::ResourceExt;
use thiserror::Error;

use super::{Candidate, Snapshot, duration, elapsed, history};

#[derive(Debug, Error)]
pub(super) enum RuleError {
    #[error("invalid timeZone: {0}")]
    TimeZone(#[from] chrono_tz::ParseError),
    #[error("invalid schedule: {0}")]
    Schedule(#[from] croner::CronError),
    #[error("invalid {0}")]
    Invalid(&'static str),
}

fn active(rule: &DisruptionRule, now: Timestamp) -> Result<bool, RuleError> {
    match (&rule.schedule, &rule.duration) {
        (None, None) => Ok(true),
        (Some(schedule), Some(length)) => {
            let tz = rule.time_zone.parse::<Tz>()?;
            let local = DateTime::from_timestamp(now.as_second(), 0)
                .ok_or(RuleError::Invalid("current time"))?
                .with_timezone(&tz);
            let cron = schedule.parse::<Cron>()?;
            let start = cron.find_previous_occurrence(&local, true)?;
            let start = Timestamp::from_second(start.timestamp())
                .map_err(|_| RuleError::Invalid("scheduled time"))?;
            let length = duration(length).ok_or(RuleError::Invalid("duration"))?;
            Ok(!elapsed(start, now, length))
        }
        _ => Err(RuleError::Invalid("schedule and duration pair")),
    }
}

/// Prune completed history only after all applicable rules have been validated.
/// Inactive rules still need their history when their schedule opens again.
pub(super) fn remaining(
    reason: &DisruptionReason,
    rules: &[DisruptionRule],
    records: &mut Vec<DisruptionRecord>,
    in_progress: impl Fn(&str) -> bool,
    now: Timestamp,
) -> Result<usize, (usize, RuleError)> {
    let mut windows = Vec::with_capacity(rules.len());
    let mut remaining = None;
    for (index, rule) in rules.iter().enumerate() {
        let window = duration(&rule.window).ok_or((index, RuleError::Invalid("window")))?;
        windows.push((rule, window));
        if !rule.reasons.contains(reason) || !active(rule, now).map_err(|error| (index, error))? {
            continue;
        }
        let used = records
            .iter()
            .filter(|r| {
                rule.reasons.contains(&r.reason)
                    && (!elapsed(r.started_at.0, now, window) || in_progress(&r.provider_id))
            })
            .count();
        let available = (rule.node_budget as usize).saturating_sub(used);
        remaining = Some(available.min(remaining.unwrap_or(available)));
    }
    records.retain(|r| {
        in_progress(&r.provider_id)
            || windows.iter().any(|(rule, window)| {
                rule.reasons.contains(&r.reason) && !elapsed(r.started_at.0, now, *window)
            })
    });
    Ok(remaining.unwrap_or(0))
}

// Check before loading PDBs. Planning checks again after simulation because
// a schedule can close while the controller waits for live cluster data.
pub(super) fn available(
    pool: &NodePool,
    reason: DisruptionReason,
    snapshot: &Snapshot<'_>,
    current: Option<&DisruptionRecord>,
) -> bool {
    let mut records = history(pool).to_vec();
    // A rotation being resumed already owns its slot.
    if let Some(current) = current {
        records.retain(|record| record != current);
    }
    slots(pool, &reason, &mut records, snapshot, Timestamp::now()) > 0
}

fn slots(
    pool: &NodePool,
    reason: &DisruptionReason,
    records: &mut Vec<DisruptionRecord>,
    snapshot: &Snapshot<'_>,
    now: Timestamp,
) -> usize {
    let rules = &pool.spec.disruption_rules;
    let live = |id: &str| snapshot.instances.contains_key(id);
    match remaining(reason, rules, records, live, now) {
        Ok(slots) => slots,
        Err((index, error)) => {
            tracing::warn!(
                pool = pool.name_any(),
                rule_index = index,
                rule = ?rules[index],
                %error,
                "Invalid disruption rule, skipping new reservations"
            );
            0
        }
    }
}

pub(super) struct Batch<'a> {
    pub records: Vec<DisruptionRecord>,
    pub candidates: Vec<Candidate<'a>>,
    pub started_at: Timestamp,
}

pub(super) fn plan<'a>(
    pool: &NodePool,
    reason: DisruptionReason,
    mut records: Vec<DisruptionRecord>,
    mut candidates: Vec<Candidate<'a>>,
    snapshot: &Snapshot<'_>,
) -> Batch<'a> {
    let now = Timestamp::now();
    let slots = slots(pool, &reason, &mut records, snapshot, now);
    if slots > 0 && !candidates.is_empty() {
        // Never reuse a reservation recovered from this same snapshot.
        let reserved: HashSet<_> = history(pool)
            .iter()
            .map(|r| r.provider_id.as_str())
            .collect();
        candidates.retain(|c| !reserved.contains(c.id));
        candidates.sort_unstable_by_key(|c| (c.idle, c.ni.metadata.name.as_deref()));
    }
    candidates.truncate(slots);
    // Kubernetes Time serializes to whole seconds.
    let started_at = Timestamp::from_second(now.as_second()).expect("valid whole seconds");
    records.extend(candidates.iter().map(|candidate| DisruptionRecord {
        provider_id: candidate.id.into(),
        reason: reason.clone(),
        started_at: Time(started_at),
    }));
    Batch {
        records,
        candidates,
        started_at,
    }
}
