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

//! Match pending pods against existing capacity and new-node offerings.

mod batch;
mod constraints;
mod daemonset;
mod index;
mod packing;
mod placement;

use k8s_openapi::api::core::v1::{PodAffinityTerm, PodSpec, TopologySpreadConstraint};
use kaptain_api::core::v1alpha1::NodePool;
use tokio::sync::OnceCell;

pub(crate) use self::batch::BatchMatches;
pub(crate) use self::constraints::VolumeTopology;
pub(crate) use self::daemonset::{DaemonOverhead, DaemonPod};
pub(crate) use self::index::OfferingIndex;
pub(crate) use self::packing::{Plan, PlannedNode, PoolBudget};
pub(crate) use self::placement::{AntiAffinity, Demand, Placement, PlacementBatch, PodHosts};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_HOSTNAME, LABEL_NODE_POOL, LABEL_ZONE};
use crate::model::Eligibility;
use crate::model::instance_type::{InstanceType, Offering};

const CHECKS_PER_YIELD: usize = 1_024;
const DO_NOT_SCHEDULE: &str = "DoNotSchedule";

/// Borrow one pool's filtered snapshot. The order of the index pairs defines its offering IDs.
#[derive(Clone, Copy)]
pub(crate) struct PoolView<'a> {
    pub(crate) pool: &'a NodePool,
    pub(crate) budget: PoolBudget,
    pub(crate) types: &'a [InstanceType],
    pub(crate) index: &'a OnceCell<OfferingIndex>,
    pub(crate) overhead: Option<&'a DaemonOverhead>,
    pub(crate) indices: &'a [(usize, usize)],
}

impl<'a> PoolView<'a> {
    /// Pool filtering has already excluded offerings that conflict with explicit node labels.
    fn pool_label(self, key: &str) -> Option<&'a str> {
        if key == LABEL_NODE_POOL {
            return self.pool.metadata.name.as_deref();
        }
        self.pool
            .spec
            .node
            .as_ref()?
            .labels
            .get(key)
            .map(String::as_str)
    }

    fn offering(self, id: usize) -> (&'a InstanceType, &'a Offering) {
        let (machine, offering) = self.indices[id];
        let machine = &self.types[machine];
        (machine, &machine.offerings[offering])
    }

    fn label(self, id: usize, key: &str) -> Option<&'a str> {
        let (machine, offering) = self.offering(id);
        match key {
            LABEL_NODE_POOL => self.pool.metadata.name.as_deref(),
            LABEL_ZONE => Some(&offering.zone),
            LABEL_CAPACITY_TYPE => Some(offering.capacity_type.as_str()),
            _ => machine
                .labels
                .get(key)
                .or_else(|| self.pool.spec.node.as_ref()?.labels.get(key))
                .map(String::as_str),
        }
    }

    pub(crate) fn offerings(
        self,
    ) -> impl ExactSizeIterator<Item = (&'a InstanceType, &'a Offering)> {
        (0..self.indices.len()).map(move |id| self.offering(id))
    }
}

impl Eligibility {
    fn for_pod(self, deferred: bool) -> Self {
        if self == Self::Matched && deferred {
            Self::Deferred
        } else {
            self
        }
    }
}

fn needs_cluster_state(spec: &PodSpec) -> bool {
    needs_hostname(spec) || needs_workload_state(spec, false, false)
}

fn needs_hostname(spec: &PodSpec) -> bool {
    spec.node_selector
        .as_ref()
        .is_some_and(|s| s.contains_key(LABEL_HOSTNAME))
}

fn required_anti_affinity(spec: &PodSpec) -> &[PodAffinityTerm] {
    spec.affinity
        .as_ref()
        .and_then(|a| a.pod_anti_affinity.as_ref())
        .and_then(|a| {
            a.required_during_scheduling_ignored_during_execution
                .as_deref()
        })
        .unwrap_or_default()
}

fn hard_spread(spec: &PodSpec) -> impl Iterator<Item = &TopologySpreadConstraint> {
    spec.topology_spread_constraints
        .iter()
        .flatten()
        .filter(|rule| rule.when_unsatisfiable == DO_NOT_SCHEDULE)
}

pub(crate) fn needs_topology(spec: &PodSpec) -> bool {
    !required_anti_affinity(spec).is_empty() || hard_spread(spec).next().is_some()
}

fn needs_workload_state(spec: &PodSpec, volumes_resolved: bool, topology_resolved: bool) -> bool {
    let affinity = spec.affinity.as_ref();
    let required = affinity
        .and_then(|a| a.pod_affinity.as_ref())
        .and_then(|a| {
            a.required_during_scheduling_ignored_during_execution
                .as_ref()
        });
    required.is_some_and(|terms| !terms.is_empty())
        || (!topology_resolved && needs_topology(spec))
        || spec.volumes.iter().flatten().any(|v| {
            v.ephemeral.is_some() || (!volumes_resolved && v.persistent_volume_claim.is_some())
        })
        || spec
            .resource_claims
            .as_ref()
            .is_some_and(|claims| !claims.is_empty())
}

#[cfg(test)]
mod tests;
