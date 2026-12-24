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

//! Select drifted instances and recheck the drift against the current template.

use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::{Api, Resource};

use super::super::budget;
use super::super::candidate::ByPool;
use super::super::planner::{Plan, Planner, Plans};
use super::super::workload::EvictionLimits;
use super::{Controller, Snapshot};
use crate::controllers::conditions::{READY, STATUS_TRUE, condition_status, has_condition};
use crate::controllers::node_instance::still_drifted;
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::providers::drift::{DRIFTED, DriftProvider};

pub(super) fn eligible(ni: &NodeInstance) -> bool {
    has_condition(ni, DRIFTED)
}

pub(super) fn active(pool: &NodePool) -> bool {
    pool.status.as_ref().is_some_and(|status| {
        condition_status(&status.conditions, READY, pool.metadata.generation) == STATUS_TRUE
    })
}

pub(super) async fn recheck<P: DriftProvider<Template: NodeTemplate>>(
    provider: &P,
    templates: &Api<P::Template>,
    pool: &NodePool,
    sources: &[(&NodeInstance, &Node)],
) -> Result<bool, kube::Error> {
    let Some(template) = templates.get_opt(&pool.spec.template_ref.name).await? else {
        return Ok(false);
    };
    if template.meta().deletion_timestamp.is_some()
        || condition_status(template.conditions(), READY, template.meta().generation) != STATUS_TRUE
    {
        return Ok(false);
    }
    for &(ni, node) in sources {
        if !still_drifted(provider, ni, node, pool, &template).await {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) async fn plan<'a>(
    planner: &mut Planner<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
    controller: &Controller,
    pools: &'a [Arc<NodePool>],
    snapshot: &Snapshot<'_>,
    mut candidates: ByPool<'a>,
) -> Result<Plans<'a>, kube::Error> {
    let mut eligible = Vec::new();
    for pool in pools {
        if let Some(name) = pool.metadata.name.as_deref()
            && let Some(nodes) = candidates.remove(name)
            && budget::available(pool, DisruptionReason::Drifted, snapshot, &[])
        {
            eligible.extend(nodes.into_iter().map(|node| (pool.as_ref(), node)));
        }
    }
    let limits = if eligible.iter().any(|(_, c)| c.busy) {
        let limits = EvictionLimits::load(&planner.budgets).await?;
        limits.filter_candidates(&mut eligible, snapshot.pods);
        Some(limits)
    } else {
        None
    };
    // Advance even when a workload fails simulation, so other sources get a turn.
    let next = eligible
        .into_iter()
        .min_by_key(|(_, c)| (c.id <= planner.cursor.as_str(), c.id));
    let Some((pool, remove)) = next else {
        return Ok(Vec::new());
    };
    planner.cursor = remove.id.into();
    if controller.activity.quiet_since(remove.node_name) > remove.validating_since {
        return Ok(Vec::new());
    }
    let Some(create) = planner
        .simulate(
            controller,
            pool,
            snapshot,
            DisruptionReason::Drifted,
            &[(remove.ni, remove.node)],
            limits,
        )
        .await?
    else {
        return Ok(Vec::new());
    };
    Ok(vec![(
        pool,
        Plan {
            reason: DisruptionReason::Drifted,
            remove: vec![remove],
            create,
        },
    )])
}
