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

//! Plan and submit NodeInstances for batches of unschedulable pods.

mod batcher;
mod capacity;
mod pod;
mod relocation;
mod selection;
mod submission;

use std::sync::Arc;
use std::time::Instant;

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client};
use tokio::sync::{Mutex, mpsc};

use self::capacity::{Capacity, PodRequests};
use self::relocation::Scheduler;
pub(super) use self::relocation::{ReplacementWriter, Simulator};
use self::selection::PlacementMode;
use self::submission::Writer;
use super::disruption::Activity;
use super::instance_type::{CandidateResolver, InstanceCatalog};
use crate::runtime::{Manager, SharedStore};
use crate::scheduling::{BatchMatches, Demand, Placement, Plan, PoolView};

const TRIGGER_BUFFER: usize = 128;
const MATCH_CACHE_BYTES: usize = 16 * 1024 * 1024;

struct Provisioner {
    pods: SharedStore<Pod>,
    nodes: SharedStore<Node>,
    daemon_sets: SharedStore<DaemonSet>,
    pools: SharedStore<NodePool>,
    instances: SharedStore<NodeInstance>,
    activity: Activity,
    // Serialize the quota check and POSTs, leaving scheduling outside the lock.
    writer: Mutex<Writer>,
}

pub(super) fn register<C: InstanceCatalog>(
    manager: &mut Manager,
    kube_client: Client,
    catalog: Arc<C>,
    templates: SharedStore<C::Template>,
    activity: Activity,
) -> impl Simulator + ReplacementWriter {
    let (tx, rx) = mpsc::channel(TRIGGER_BUFFER);
    let api = Api::all(kube_client.clone());
    let provisioner = Arc::new(Provisioner {
        pods: pod::register(manager, kube_client.clone(), tx),
        nodes: manager.store(&Api::all(kube_client.clone())),
        daemon_sets: manager.store(&Api::all(kube_client.clone())),
        pools: manager.store(&Api::all(kube_client)),
        instances: manager.store(&api),
        activity,
        writer: Mutex::new(Writer::new(api)),
    });
    let candidates = CandidateResolver::new(catalog.clone(), templates.clone());
    manager.add(run(rx, provisioner.clone(), candidates));
    Scheduler {
        resolver: CandidateResolver::new(catalog, templates),
        provisioner,
    }
}

impl Provisioner {
    async fn schedule<'a>(
        &self,
        selection: &selection::Selection<'a>,
        instances: &[Arc<NodeInstance>],
        now: Timestamp,
        requests: &mut PodRequests,
    ) -> Option<(Capacity, Vec<Arc<DaemonSet>>, Placement<'a>)> {
        let nodes = self.nodes.ready().await.ok()?.state();
        let daemon_sets = self
            .daemon_sets
            .ready()
            .await
            .ok()?
            .state_filter(|ds| ds.metadata.deletion_timestamp.is_none());
        let mut capacity =
            Capacity::snapshot(&nodes, instances, selection, now, &daemon_sets, requests).await;
        if let PlacementMode::Relocate { .. } = selection.mode {
            // Include retirements whose DELETE event has not reached the watch yet.
            capacity.draining.extend(self.activity.draining());
            let reserved = capacity.reserve_draining(&nodes, selection.pods).await?;
            self.activity.nominate(reserved);
        }
        let placement = capacity.place(&selection.pending, &nodes, instances).await;
        Some((capacity, daemon_sets, placement))
    }
}

async fn run(
    mut rx: mpsc::Receiver<ObjectRef<Pod>>,
    provisioner: Arc<Provisioner>,
    mut candidates: CandidateResolver<impl InstanceCatalog>,
) {
    let mut requests = PodRequests::default();
    while let Some(batch) = batcher::next(&mut rx).await {
        let Some(instances) = provisioner.instances().await else {
            tracing::debug!("Deferring provisioning until the NodeInstance cache is synchronized");
            continue;
        };
        let Ok(pods) = provisioner.pods.ready().await else {
            tracing::debug!("Deferring provisioning until the Pod cache is synchronized");
            continue;
        };
        // Binding replaces the unbound pod in this snapshot, so it can never be charged twice.
        let pods = pods.state();
        let now = Timestamp::now();
        let selection = selection::select(&pods, &instances, batch, now);
        if selection.pending.is_empty() && selection.nominated == 0 {
            continue;
        }
        let Some((capacity, daemon_sets, placement)) = provisioner
            .schedule(&selection, &instances, now, &mut requests)
            .await
        else {
            tracing::debug!("Deferring provisioning until scheduling caches are synchronized");
            continue;
        };
        provisioner.activity.nominate(placement.ready_nodes);
        let unplaced = placement.unplaced.len();
        let (templates, pools, offerings) = if unplaced == 0 {
            (0, 0, 0)
        } else {
            let Some(resolved) = candidates
                .resolve(&provisioner.pools, &capacity.pools, daemon_sets)
                .await
            else {
                tracing::debug!("Deferring provisioning until candidate caches are ready");
                continue;
            };
            let views: Vec<_> = resolved.pools.values().map(|pool| pool.view()).collect();
            let plan = plan_nodes(placement.unplaced, &views, &capacity).await;
            provisioner.submit(&plan.nodes, &views).await;
            let mut pools = 0;
            let mut offerings = 0;
            for pool in resolved.pools.values() {
                let count = pool.offerings().len();
                pools += usize::from(count > 0);
                offerings += count;
            }
            (resolved.template_count, pools, offerings)
        };
        tracing::debug!(
            pods = selection.pending.len(),
            nominated = selection.nominated,
            placed_on_nodes = placement.ready,
            placed_in_flight = placement.in_flight,
            deferred = placement.deferred,
            invalid_requests = placement.invalid_requests,
            unplaced,
            ready_nodes = capacity.nodes.len(),
            node_free = ?capacity::total_free(&capacity.nodes),
            in_flight = capacity.in_flight.len(),
            in_flight_free = ?capacity::total_free(&capacity.in_flight),
            templates,
            pools,
            offerings,
            "Provisioning batch ready"
        );
    }
}

async fn plan_nodes<'a>(
    pods: Vec<(&'a Pod, Demand<'a>)>,
    pools: &'a [PoolView<'a>],
    capacity: &Capacity,
) -> Plan<'a> {
    let start = Instant::now();
    let mut batch = BatchMatches::new(pools, MATCH_CACHE_BYTES);
    let plan = batch.pack(pods, &capacity.anti_affinity).await;
    let stats = batch.stats();
    tracing::debug!(
        planned_nodes = plan.nodes.len(),
        planned_pods = plan.nodes.iter().map(|node| node.pods.len()).sum::<usize>(),
        deferred = plan.deferred,
        rejected = plan.rejected,
        cached_groups = batch.cached_groups(),
        cache_hits = stats.hits,
        cache_bytes = stats.cache_bytes,
        cache_fallbacks = stats.fallbacks,
        checks = stats.checks,
        plan_attempts = stats.plan_attempts,
        fit_scans = stats.fit_scans,
        elapsed_us = start.elapsed().as_micros(),
        "Planned new nodes"
    );
    plan
}

#[cfg(test)]
pub(super) use tests::test_simulator;
#[cfg(test)]
mod tests;
