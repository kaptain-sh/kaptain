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

mod drifted;
mod empty;

use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::{DisruptionReason, PoolLifecycle};
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::Api;

use super::candidate::ByPool;
use super::planner::{Planner, Plans};
use super::{Candidate, Controller, Snapshot, duration, elapsed};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::providers::drift::{DRIFTED, DriftProvider};

pub(super) const ORDER: [DisruptionReason; 2] =
    [DisruptionReason::Drifted, DisruptionReason::Empty];

pub(super) fn marker(reason: DisruptionReason) -> Option<&'static str> {
    match reason {
        DisruptionReason::Drifted => Some(DRIFTED),
        DisruptionReason::Empty => Some("Empty"),
        DisruptionReason::Cheaper => None,
    }
}

pub(super) fn independent(reason: DisruptionReason) -> bool {
    reason == DisruptionReason::Empty
}

pub(super) enum Strategy {
    Drifted,
    Empty(Duration),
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
                .any(|rule| rule.reasons.contains(&reason))
        {
            return None;
        }
        match reason {
            DisruptionReason::Drifted => drifted::active(pool).then_some(Self::Drifted),
            DisruptionReason::Empty => Some(Self::Empty(duration(&spec.consolidate_after)?)),
            DisruptionReason::Cheaper => None,
        }
    }

    pub(super) fn reason(&self) -> DisruptionReason {
        match self {
            Self::Drifted => DisruptionReason::Drifted,
            Self::Empty(_) => DisruptionReason::Empty,
        }
    }

    pub(super) fn still_eligible(&self, ni: &NodeInstance) -> bool {
        match self {
            Self::Drifted => drifted::eligible(ni),
            Self::Empty(_) => true,
        }
    }

    pub(super) fn should_disrupt(&self, candidate: &Candidate<'_>, now: Timestamp) -> bool {
        match self {
            Self::Drifted => self.still_eligible(candidate.ni),
            Self::Empty(delay) => !candidate.busy && elapsed(candidate.last_activity, now, *delay),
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
        DisruptionReason::Drifted => {
            drifted::plan(planner, controller, pools, snapshot, candidates).await
        }
        DisruptionReason::Cheaper => Ok(Vec::new()),
    }
}

pub(super) async fn recheck<P: DriftProvider<Template: NodeTemplate>>(
    reason: DisruptionReason,
    provider: &P,
    templates: &Api<P::Template>,
    pool: &NodePool,
    sources: &[(&NodeInstance, &Node)],
) -> Result<bool, kube::Error> {
    match reason {
        DisruptionReason::Drifted => drifted::recheck(provider, templates, pool, sources).await,
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests;
