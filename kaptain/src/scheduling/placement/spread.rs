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

//! Resolve hard topology constraints once for existing capacity and new-node packing.

mod assignment;
mod domains;

use k8s_openapi::api::core::v1::Pod;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::SnapshotMismatch;

use self::assignment::Assignment;
pub(in crate::scheduling) use self::domains::Launch;
use self::domains::{Domains, Host};
use super::{Placement, PlacementBatch, PodHosts, Target, Targets, VolumeTopology};
use crate::model::instance_type::HourlyPrice;
use crate::scheduling::packing::Packer;
use crate::scheduling::{BatchMatches, Plan, PoolView};

impl PlacementBatch<'_, '_> {
    pub(crate) async fn place_with_topology<'a, 'p>(
        self,
        pods: impl Iterator<Item = (&'a Pod, Option<&'a VolumeTopology>)>,
        residents: impl Iterator<Item = (&'p Pod, Option<&'p NodeInstance>)> + Clone,
        pools: &[PoolView<'_>],
        budget: usize,
        cheaper_than: Option<HourlyPrice>,
        sources: &[&str],
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        let mut domains = Domains::default();
        let mut result = Placement::default();
        let mut items = Vec::new();
        let snapshot = self.hosts;
        let reserved = self.reserved;
        let targets = Targets::new(self, budget);
        let nodes = snapshot.nodes.iter().map(|n| Target::Ready(n));
        // Registered instances already contribute their Node's labels above.
        let launching = targets
            .ordered
            .iter()
            .filter_map(|&(_, target)| match target {
                Target::InFlight(_, None) => Some(target),
                _ => None,
            });
        let offerings = pools
            .iter()
            .flat_map(|&pool| (0..pool.indices.len()).map(move |id| Host::Offering(pool, id)));
        let hosts = nodes.chain(launching).map(Host::Existing).chain(offerings);
        for (i, (pod, volumes)) in pods.enumerate() {
            tokio::task::consume_budget().await;
            let Some(item) = result.prepare(pod, volumes, true, targets.anti_affinity) else {
                if i < reserved {
                    return Ok(None);
                }
                continue;
            };
            let Some(rules) = domains
                .rules(pod, item.spec, hosts.clone(), sources)
                .await?
            else {
                if i < reserved {
                    return Ok(None);
                }
                result.deferred += 1;
                continue;
            };
            items.push((item, rules));
        }
        domains.index_hosts(&targets.ordered, pools).await;
        Assignment {
            targets,
            batch: BatchMatches::new(pools, budget),
            packer: Packer::new(pools),
            result,
            cheaper_than,
        }
        .assign(items, &mut domains, residents, snapshot, reserved)
        .await
    }
}

#[cfg(test)]
mod tests;
