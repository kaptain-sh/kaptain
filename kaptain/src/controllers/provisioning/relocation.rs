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

//! Simulate moving workloads off one or more nodes without changing the live Pods.

use std::collections::HashSet;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::ResourceExt;

use super::{Capacity, PlacementMode, PodRequests, Provisioner, plan_nodes, selection, submission};
use crate::controllers::instance_type::{CandidateResolver, InstanceCatalog};
use crate::model::pod::bound;

pub(in crate::controllers) trait Simulator: Send + 'static {
    /// Return all required NodeInstances, an empty list if the Pods fit on Ready nodes,
    /// or None if a complete placement cannot be proven.
    fn simulate(
        &mut self,
        sources: &[&str],
        workloads: Vec<Pod>,
    ) -> impl Future<Output = Option<Vec<NodeInstance>>> + Send;
}

pub(in crate::controllers) trait ReplacementWriter {
    /// Recheck pool limits and nominations after the caller persists the plan.
    fn submit_replacements(
        &mut self,
        sources: &[&str],
        replacements: Vec<NodeInstance>,
    ) -> impl Future<Output = bool> + Send;
}

pub(super) struct Scheduler<C: InstanceCatalog> {
    pub(super) resolver: CandidateResolver<C>,
    pub(super) provisioner: Arc<Provisioner>,
}

impl<C: InstanceCatalog> Simulator for Scheduler<C> {
    async fn simulate(
        &mut self,
        sources: &[&str],
        mut workloads: Vec<Pod>,
    ) -> Option<Vec<NodeInstance>> {
        if sources.is_empty() {
            return None;
        }
        if workloads.is_empty() {
            return Some(Vec::new());
        }
        for pod in &mut workloads {
            // A bound Pod carries the scheduler's decision, not a constraint on its successor.
            pod.spec.as_mut()?.node_name = None;
        }
        let provisioner = &self.provisioner;
        let instances = provisioner.instances().await?;
        let now = Timestamp::now();
        let mut selection = selection::reservations(&instances, now);
        // A partially submitted earlier rotation can still be launching for these Pods.
        if workloads.iter().any(|pod| selection.has_nomination(pod)) {
            return None;
        }
        let pods = provisioner.pods.ready().await.ok()?.state();
        selection.mode = PlacementMode::Relocate { sources };
        selection.pods = &pods;
        selection.pending = workloads.iter().collect();
        let (capacity, daemon_sets, placement) = provisioner
            .schedule(&selection, &instances, now, &mut PodRequests::default())
            .await?;
        if placement.deferred != 0 || placement.invalid_requests != 0 {
            return None;
        }
        if placement.unplaced.is_empty() {
            provisioner.activity.nominate(placement.ready_nodes);
            return Some(Vec::new());
        }
        let resolved = self
            .resolver
            .resolve(&provisioner.pools, &capacity.pools, daemon_sets)
            .await?;
        let pools: Vec<_> = resolved.pools.values().map(|pool| pool.view()).collect();
        let plan = plan_nodes(placement.unplaced, &pools, &capacity).await;
        if plan.rejected != 0 || plan.deferred != 0 {
            return None;
        }
        let existing: HashSet<_> = instances
            .iter()
            .filter_map(|ni| ni.metadata.name.as_deref())
            .collect();
        let mut replacements = Vec::new();
        for node in &plan.nodes {
            let mut names = Vec::new();
            for pod in &node.pods {
                names.push(format!("{}/{}", pod.namespace()?, pod.name_any()));
            }
            names.sort_unstable();
            replacements.push(submission::build(node, &pools, names.join(","), |name| {
                existing.contains(name)
            }));
        }
        Some(replacements)
    }
}

impl<C: InstanceCatalog> ReplacementWriter for Scheduler<C> {
    async fn submit_replacements(
        &mut self,
        sources: &[&str],
        replacements: Vec<NodeInstance>,
    ) -> bool {
        self.provisioner
            .submit_replacements::<C::Template>(sources, replacements)
            .await
    }
}

impl Capacity {
    // Earlier drains have first claim on Ready nodes. A partial placement
    // cannot establish that there is spare capacity for another rotation.
    pub(super) async fn reserve_draining(
        &mut self,
        nodes: &[Arc<Node>],
        pods: &[Arc<Pod>],
    ) -> Option<HashSet<String>> {
        if self.draining.is_empty() {
            return Some(HashSet::new());
        }
        for name in &self.draining {
            self.nodes.remove(name);
        }
        let moving: Vec<_> = pods
            .iter()
            .filter_map(|pod| {
                if !self.draining.contains(bound(pod)?) {
                    return None;
                }
                let mut workload = pod.as_ref().clone();
                workload.spec.as_mut()?.node_name = None;
                Some(workload)
            })
            .collect();
        let pods: Vec<_> = moving.iter().collect();
        let placed = self.place(&pods, nodes, &[]).await;
        (placed.ready == pods.len()).then_some(placed.ready_nodes)
    }
}
