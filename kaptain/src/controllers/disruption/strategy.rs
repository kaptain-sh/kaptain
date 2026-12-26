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

//! Evaluate disruption reasons in priority order and configure each policy once per pool.

mod cheaper;
mod drifted;
mod empty;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::{DisruptionReason, PoolLifecycle};
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::Api;

pub(super) use self::cheaper::MultiCursors;
use super::budget;
use super::candidate::ByPool;
use super::planner::{Plan, Planner, Plans};
use super::workload::EvictionLimits;
use super::{Candidate, Controller, Snapshot, duration, elapsed};
use crate::controllers::conditions::{READY, STATUS_TRUE, condition_status};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::providers::drift::{DRIFTED, DriftProvider};

const MAX_CHEAPER_SIMULATIONS: usize = 8;

pub(super) const ORDER: [DisruptionReason; 3] = [
    DisruptionReason::Drifted,
    DisruptionReason::Empty,
    DisruptionReason::Cheaper,
];

pub(super) fn marker(reason: DisruptionReason) -> &'static str {
    match reason {
        DisruptionReason::Drifted => DRIFTED,
        DisruptionReason::Empty => "Empty",
        DisruptionReason::Cheaper => "Cheaper",
    }
}

pub(super) fn independent(reason: DisruptionReason) -> bool {
    reason == DisruptionReason::Empty
}

fn pool_ready(pool: &NodePool) -> bool {
    pool.status.as_ref().is_some_and(|status| {
        condition_status(&status.conditions, READY, pool.metadata.generation) == STATUS_TRUE
    })
}

pub(super) enum Strategy {
    Drifted,
    Empty(Duration),
    Cheaper(Duration),
}

impl Strategy {
    pub(super) fn active(reason: DisruptionReason, pool: &NodePool) -> Option<Self> {
        let spec = &pool.spec;
        if pool.metadata.deletion_timestamp.is_some()
            || !matches!(spec.lifecycle, PoolLifecycle::Active)
            || spec.coordinated_disruption
            || !duration(&spec.reuse_ttl)?.is_zero()
            || !spec
                .disruption_rules
                .iter()
                .any(|rule| rule.applies_to(reason))
        {
            return None;
        }
        match reason {
            DisruptionReason::Drifted => pool_ready(pool).then_some(Self::Drifted),
            DisruptionReason::Empty => Some(Self::Empty(duration(&spec.consolidate_after)?)),
            DisruptionReason::Cheaper => {
                pool_ready(pool).then_some(Self::Cheaper(duration(&spec.consolidate_after)?))
            }
        }
    }

    pub(super) fn reason(&self) -> DisruptionReason {
        match self {
            Self::Drifted => DisruptionReason::Drifted,
            Self::Empty(_) => DisruptionReason::Empty,
            Self::Cheaper(_) => DisruptionReason::Cheaper,
        }
    }

    pub(super) fn still_eligible(&self, ni: &NodeInstance) -> bool {
        match self {
            Self::Drifted => drifted::eligible(ni),
            Self::Empty(_) | Self::Cheaper(_) => true,
        }
    }

    pub(super) fn should_disrupt(&self, candidate: &Candidate<'_>, now: Timestamp) -> bool {
        match self {
            Self::Drifted => self.still_eligible(candidate.ni),
            Self::Empty(delay) => !candidate.busy && elapsed(candidate.last_activity, now, *delay),
            Self::Cheaper(delay) => elapsed(candidate.last_activity, now, *delay),
        }
    }
}

pub(super) async fn plan<'a>(
    reason: DisruptionReason,
    planner: &mut Planner<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
    controller: &Controller,
    pools: &'a [Arc<NodePool>],
    snapshot: &Snapshot<'_>,
    candidates: ByPool<'a>,
) -> Result<Plans<'a>, kube::Error> {
    match reason {
        DisruptionReason::Empty => Ok(empty::plan(pools, candidates)),
        DisruptionReason::Drifted | DisruptionReason::Cheaper => {
            plan_single(planner, controller, pools, snapshot, candidates, reason).await
        }
    }
}

async fn plan_single<'a>(
    planner: &mut Planner<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
    controller: &Controller,
    pools: &'a [Arc<NodePool>],
    snapshot: &Snapshot<'_>,
    mut candidates: ByPool<'a>,
    reason: DisruptionReason,
) -> Result<Plans<'a>, kube::Error> {
    let limit = if reason == DisruptionReason::Cheaper {
        MAX_CHEAPER_SIMULATIONS
    } else {
        1
    };
    let mut eligible = Vec::new();
    let mut pool_slots = HashMap::new();
    for pool in pools {
        if let Some(name) = pool.metadata.name.as_deref()
            && let Some(nodes) = candidates.remove(name)
        {
            let slots = budget::available_slots(pool, reason, snapshot, &[]);
            if slots > 0 {
                pool_slots.insert(name, slots);
                eligible.extend(nodes.into_iter().map(|node| (pool.as_ref(), node)));
            }
        }
    }
    let limits = if eligible.iter().any(|(_, c)| c.busy) {
        let limits = EvictionLimits::load(&planner.budgets).await?;
        limits.filter_candidates(&mut eligible, snapshot.pods);
        Some(limits)
    } else {
        None
    };
    let cursor = planner.cursors.entry(reason).or_default().as_str();
    eligible.sort_unstable_by_key(|(_, c)| (c.id <= cursor, c.id));
    // Advance even when a workload fails simulation, so other sources get a turn.
    for &(pool, remove) in eligible.iter().take(limit) {
        planner.cursors.insert(reason, remove.id.into());
        if controller.activity.quiet_since(remove.node_name) > remove.validating_since {
            continue;
        }
        let Some(create) = planner
            .simulate(
                controller,
                pool,
                snapshot,
                reason,
                &[(remove.ni, remove.node)],
                limits.as_ref(),
            )
            .await?
        else {
            continue;
        };
        return Ok(vec![(
            pool,
            Plan {
                reason,
                remove: vec![remove],
                create,
            },
        )]);
    }
    if reason == DisruptionReason::Cheaper {
        return cheaper::plan_multi(
            planner,
            controller,
            pools,
            snapshot,
            eligible,
            &pool_slots,
            limits.as_ref(),
        )
        .await;
    }
    Ok(Vec::new())
}

pub(super) async fn recheck<P: DriftProvider<Template: NodeTemplate>>(
    reason: DisruptionReason,
    provider: &P,
    templates: &Api<P::Template>,
    pool: &NodePool,
    sources: &[(&NodeInstance, &Node)],
) -> Result<bool, kube::Error> {
    match reason {
        DisruptionReason::Empty => Ok(false),
        DisruptionReason::Cheaper => Ok(true),
        DisruptionReason::Drifted => drifted::recheck(provider, templates, pool, sources).await,
    }
}

#[cfg(test)]
mod tests;
