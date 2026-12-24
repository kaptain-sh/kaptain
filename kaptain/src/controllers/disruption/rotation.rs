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

//! Choose one drifted source per scan and simulate placement without mutating cluster resources.

use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::{Api, Client, ResourceExt};

use super::candidate::ByPool;
use super::drifted::Drifted;
use super::workload::{self, EvictionLimits};
use super::{Controller, DisruptionPlan, Snapshot, Strategy, activity, budget};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::providers::drift::DriftProvider;

pub(super) struct Rotation<P: DriftProvider, S> {
    cursor: String,
    provider: Arc<P>,
    templates: Api<P::Template>,
    budgets: Api<PodDisruptionBudget>,
    pub(super) scheduler: S,
}

impl<P: DriftProvider<Template: NodeTemplate>, S: Simulator> Rotation<P, S> {
    pub(super) fn new(
        client: Client,
        templates: Api<P::Template>,
        provider: Arc<P>,
        scheduler: S,
    ) -> Self {
        Self {
            cursor: String::new(),
            provider,
            templates,
            budgets: Api::all(client),
            scheduler,
        }
    }

    pub(super) async fn plan<'a>(
        &mut self,
        controller: &Controller,
        pools: &'a [Arc<NodePool>],
        snapshot: &Snapshot<'_>,
        mut candidates: ByPool<'a>,
    ) -> Result<Option<(&'a NodePool, DisruptionPlan<'a>)>, kube::Error> {
        let mut eligible = Vec::new();
        for pool in pools {
            if let Some(name) = pool.metadata.name.as_deref()
                && let Some(nodes) = candidates.remove(name)
                && budget::available(pool, Drifted::REASON, snapshot, None)
            {
                eligible.extend(nodes.into_iter().map(|node| (pool.as_ref(), node)));
            }
        }
        let limits = if eligible.iter().any(|(_, c)| c.busy) {
            let limits = EvictionLimits::load(&self.budgets).await?;
            limits.filter_candidates(&mut eligible, snapshot.pods);
            Some(limits)
        } else {
            None
        };
        // Advance even when a workload fails simulation, so other sources get a turn.
        let next = eligible
            .into_iter()
            .min_by_key(|(_, c)| (c.id <= self.cursor.as_str(), c.id));
        let Some((pool, remove)) = next else {
            return Ok(None);
        };
        self.cursor = remove.id.into();
        if controller.activity.quiet_since(&remove.node.name_any()) > remove.validating_since {
            return Ok(None);
        }
        let Some(create) = self
            .simulate(controller, pool, snapshot, remove.ni, remove.node, limits)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some((pool, DisruptionPlan::Drifted { remove, create })))
    }

    pub(super) async fn simulate(
        &mut self,
        controller: &Controller,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        ni: &NodeInstance,
        node: &Node,
        limits: Option<EvictionLimits>,
    ) -> Result<Option<Vec<NodeInstance>>, kube::Error> {
        let name = node.name_any();
        if snapshot
            .pods
            .iter()
            .any(|pod| activity::nominated(pod) == Some(name.as_str()))
        {
            return Ok(None);
        }
        let (drifted, pods) = tokio::try_join!(
            Drifted::recheck(self.provider.as_ref(), &self.templates, pool, ni, node),
            workload::load_movable(&controller.pod_api, &name, &self.budgets, limits),
        )?;
        let (true, Some(pods)) = (drifted, pods) else {
            return Ok(None);
        };
        Ok(self.scheduler.simulate(&name, pods).await)
    }
}

#[cfg(test)]
mod tests;
