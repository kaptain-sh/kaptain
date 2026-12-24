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

//! Simulate moving a node's workloads without changing the live Pods.

use std::collections::HashSet;
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;

use super::{Capacity, PlacementMode, PodRequests, Provisioner, selection};
use crate::model::pod::bound;

pub(in crate::controllers) trait Simulator: Send + 'static {
    /// True only if all workloads can move to other Ready nodes.
    fn simulate(&mut self, source: &str, workloads: Vec<Pod>) -> impl Future<Output = bool> + Send;
}

impl Simulator for Arc<Provisioner> {
    async fn simulate(&mut self, source: &str, mut workloads: Vec<Pod>) -> bool {
        for pod in &mut workloads {
            // The bound node is the old scheduler decision, not a placement constraint.
            let Some(spec) = &mut pod.spec else {
                return false;
            };
            spec.node_name = None;
        }
        let Some(instances) = self.instances().await else {
            return false;
        };
        let now = Timestamp::now();
        let mut selection = selection::reservations(&instances, now);
        if workloads.iter().any(|pod| selection.has_nomination(pod)) {
            return false;
        }
        let Ok(store) = self.pods.ready().await else {
            return false;
        };
        let pods = store.state();
        selection.mode = PlacementMode::Relocate { source };
        selection.pods = &pods;
        selection.pending = workloads.iter().collect();
        let Some((_, _, placement)) = self
            .schedule(&selection, &instances, now, &mut PodRequests::default())
            .await
        else {
            return false;
        };
        if placement.ready != workloads.len() {
            return false;
        }
        self.activity.nominate(placement.ready_nodes);
        true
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
