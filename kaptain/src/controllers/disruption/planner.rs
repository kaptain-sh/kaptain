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

//! Describe the sources and replacements together, before any cluster writes.

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::{Api, Client};

use super::workload::{self, EvictionLimits};
use super::{Candidate, Controller, Snapshot, activity, strategy};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::providers::drift::DriftProvider;

pub(super) struct Plan<'a> {
    pub reason: DisruptionReason,
    pub remove: Vec<Candidate<'a>>,
    pub create: Vec<NodeInstance>,
}

pub(super) type Plans<'a> = Vec<(&'a NodePool, Plan<'a>)>;

pub(super) struct Planner<P: DriftProvider, S> {
    pub(super) cursors: HashMap<DisruptionReason, String>,
    pub(super) multi_cheaper: strategy::MultiCursors,
    pub(super) provider: Arc<P>,
    pub(super) templates: Api<P::Template>,
    pub(super) budgets: Api<PodDisruptionBudget>,
    pub(super) scheduler: S,
}

impl<P: DriftProvider<Template: NodeTemplate>, S: Simulator> Planner<P, S> {
    pub(super) fn new(
        client: Client,
        templates: Api<P::Template>,
        provider: Arc<P>,
        scheduler: S,
    ) -> Self {
        Self {
            cursors: HashMap::new(),
            multi_cheaper: strategy::MultiCursors::default(),
            provider,
            templates,
            budgets: Api::all(client),
            scheduler,
        }
    }

    pub(super) async fn simulate(
        &mut self,
        controller: &Controller,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        reason: DisruptionReason,
        sources: &[(&NodeInstance, &Node)],
        limits: Option<&EvictionLimits>,
    ) -> Result<Option<Vec<NodeInstance>>, kube::Error> {
        let pairs: Vec<_> = sources
            .iter()
            .filter_map(|&(ni, node)| Some((ni, node.metadata.name.as_deref()?)))
            .collect();
        let names: Vec<_> = pairs.iter().map(|&(_, name)| name).collect();
        if names.is_empty()
            || names.len() != sources.len()
            || snapshot
                .pods
                .iter()
                .filter_map(|pod| activity::nominated(pod))
                .any(|name| names.contains(&name))
        {
            return Ok(None);
        }
        let (valid, pods) = tokio::try_join!(
            strategy::recheck(
                reason,
                self.provider.as_ref(),
                &self.templates,
                pool,
                sources
            ),
            workload::load_movable(&controller.pod_api, &names, &self.budgets, limits),
        )?;
        let (true, Some(pods)) = (valid, pods) else {
            return Ok(None);
        };
        Ok(match reason {
            DisruptionReason::Cheaper => self.scheduler.simulate_cheaper(&pairs, pods).await,
            _ => self.scheduler.simulate(&names, pods).await,
        })
    }
}
