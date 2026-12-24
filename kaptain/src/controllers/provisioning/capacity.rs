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

//! Compute free scheduling resources and whole-machine pool usage from one batch.

use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::{Arc, Weak};

use k8s_openapi::Resource;
use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod, PodSpec};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kube::ResourceExt;
use kube::runtime::reflector::ObjectRef;

use super::selection::{PlacementMode, Selection};
use super::{MATCH_CACHE_BYTES, pod};
use crate::controllers::conditions::{FAILED, READY, RELEASED, has_condition, ready_status};
use crate::controllers::instance_type::PoolResources;
use crate::controllers::nomination::active_until;
use crate::labels::LABEL_NODE_POOL;
use crate::model::node::{disrupting, provider_id};
use crate::model::pod::completed;
use crate::model::resources::{
    Allocatable, RESOURCE_CPU, RESOURCE_MEMORY, Requests, ResourceError, ResourceList,
    ResourceRequests, units,
};
use crate::scheduling::{AntiAffinity, DaemonPod, Placement, place, required_anti_affinity};

pub(super) const PLANNED_CAPACITY: &str = "kaptain.sh/planned-capacity";

#[derive(Default)]
pub(super) struct PodRequests(HashMap<ObjectRef<Pod>, (Weak<Pod>, ResourceRequests<String>)>);

impl PodRequests {
    fn get(
        &mut self,
        pod: &Arc<Pod>,
        spec: &PodSpec,
    ) -> Result<&ResourceRequests<String>, ResourceError> {
        let current = Arc::downgrade(pod);
        let entry = match self.0.entry(ObjectRef::from_obj(pod.as_ref())) {
            Entry::Occupied(old) if old.get().0.ptr_eq(&current) => return Ok(&old.into_mut().1),
            entry => entry,
        };
        let requests = Requests::from_pod(spec)?.into_owned();
        Ok(&entry.insert_entry((current, requests)).into_mut().1)
    }
}

#[derive(Default)]
pub(super) struct Capacity {
    pub(super) draining: HashSet<String>,
    pub(super) nodes: HashMap<String, Allocatable>,
    pub(super) in_flight: HashMap<String, Allocatable>,
    pub(super) pools: HashMap<String, PoolResources>,
    pub(super) anti_affinity: AntiAffinity,
}

impl Capacity {
    pub(super) async fn snapshot(
        nodes: &[Arc<Node>],
        instances: &[Arc<NodeInstance>],
        selection: &Selection<'_>,
        now: Timestamp,
        sets: &[Arc<DaemonSet>],
        cache: &mut PodRequests,
    ) -> Self {
        let mut result = Self::default();
        let relocating = matches!(selection.mode, PlacementMode::Relocate { .. });
        let mut registered = HashMap::new();
        let mut reservations = ReservationCache::default();
        result.pools = account_machines(nodes, instances, &mut reservations, |instance, node| {
            if let Some(instance) = instance {
                if instance.metadata.deletion_timestamp.is_some() {
                    if relocating
                        && let Some(name) = node
                            .and_then(|n| n.metadata.name.as_ref())
                            .or_else(|| instance.status.as_ref()?.node_name.as_ref())
                    {
                        result.draining.insert(name.clone());
                    }
                    return;
                }
                if (relocating && !has_condition(instance, READY))
                    || has_condition(instance, FAILED)
                    || !matches!(
                        instance.status.as_ref().and_then(|s| s.power_state),
                        None | Some(PowerState::Running | PowerState::Starting)
                    )
                {
                    return;
                }
                if !relocating && node.is_none() && active_until(instance, now).is_some() {
                    result.launching(instance);
                }
            }
            if let Some(node) = node {
                result.registered(node);
                if let (Some(id), Some(name)) = (
                    instance.and_then(|i| i.metadata.name.as_deref()),
                    node.metadata.name.as_deref(),
                ) {
                    registered.insert(id, name);
                }
            }
        })
        .await;
        // Exclude every source from placement while still charging its full quota.
        if let PlacementMode::Relocate { sources } = selection.mode {
            for &source in sources {
                result.nodes.remove(source);
            }
        }
        result
            .reserve_pods(nodes, selection, &registered, sets, cache)
            .await;
        result
    }

    pub(super) async fn place<'a>(
        &mut self,
        pods: &[&'a Pod],
        nodes: &[Arc<Node>],
        instances: &[Arc<NodeInstance>],
    ) -> Placement<'a> {
        place(
            pods,
            nodes,
            instances,
            &mut self.nodes,
            &mut self.in_flight,
            &self.anti_affinity,
            MATCH_CACHE_BYTES,
        )
        .await
    }

    async fn reserve_pods(
        &mut self,
        nodes: &[Arc<Node>],
        selection: &Selection<'_>,
        registered: &HashMap<&str, &str>,
        sets: &[Arc<DaemonSet>],
        cache: &mut PodRequests,
    ) {
        // The reflector replaces the Arc on every update. Do not keep deleted pods alive.
        cache.0.retain(|_, (pod, _)| pod.strong_count() > 0);
        let mut running = HashSet::new();
        let mut topology = None;
        for pod in selection.pods {
            tokio::task::consume_budget().await;
            let name = pod::node_name(pod)
                .or_else(|| registered.get(selection.reservation(pod)?).copied());
            let Some(name) = name else {
                continue;
            };
            let Some(spec) = &pod.spec else { continue };
            // Terminating pods occupy resources until they finish or disappear.
            if completed(pod) {
                continue;
            }
            // A cordoned node can still constrain other nodes in its topology domain.
            let terms = required_anti_affinity(spec);
            if !terms.is_empty() {
                let hosts = topology.get_or_insert_with(|| {
                    nodes
                        .iter()
                        .filter_map(|n| Some((n.metadata.name.as_deref()?, n.as_ref())))
                        .collect::<HashMap<_, _>>()
                });
                if let Some(node) = hosts.get(name) {
                    self.anti_affinity.record(pod, node, terms);
                }
            }
            let Some(free) = self.nodes.get_mut(name) else {
                continue;
            };
            if let Some(owner) = pod
                .owner_references()
                .iter()
                .find(|o| o.controller == Some(true) && o.kind == DaemonSet::KIND)
            {
                running.insert((name, pod.metadata.namespace.as_deref(), owner.name.as_str()));
            }
            match cache.get(pod, spec) {
                Ok(requests) => requests.subtract_from(free),
                Err(error) => {
                    tracing::warn!(node = name, pod = pod.name_any(), %error, "Invalid scheduled Pod requests");
                    self.nodes.remove(name);
                }
            }
        }

        // Keep reserving each applicable daemon until its actual pod takes over.
        for ds in sets {
            let (Some(daemon), Some(owner)) = (DaemonPod::new(ds), ds.metadata.name.as_deref())
            else {
                continue;
            };
            for node in nodes {
                tokio::task::consume_budget().await;
                let Some(name) = node.metadata.name.as_deref() else {
                    continue;
                };
                let Some(free) = self.nodes.get_mut(name) else {
                    continue;
                };
                if running.contains(&(name, ds.metadata.namespace.as_deref(), owner))
                    || !daemon.matches_node(node)
                {
                    continue;
                }
                match daemon.requests() {
                    Some(requests) => requests.subtract_from(free),
                    None => {
                        self.nodes.remove(name);
                    }
                }
            }
        }
    }

    fn registered(&mut self, node: &Node) {
        let Some(status) = ready_status(node) else {
            return;
        };
        if node.metadata.deletion_timestamp.is_some()
            || disrupting(node)
            || node
                .spec
                .as_ref()
                .is_some_and(|s| s.unschedulable == Some(true))
        {
            return;
        }
        let Some(allocatable) = &status.allocatable else {
            return;
        };
        let name = node.name_any();
        match resources(allocatable) {
            Ok(free) => {
                self.nodes.insert(name, free);
            }
            Err(error) => tracing::warn!(node = name, %error, "Invalid Node allocatable"),
        }
    }

    fn launching(&mut self, instance: &NodeInstance) {
        let Some(status) = &instance.status else {
            return;
        };
        if status.allocatable.is_empty() || instance.spec.requests.is_empty() {
            return;
        }
        // The immutable plan already includes nominated pods and DaemonSet overhead.
        let name = instance.name_any();
        match (
            resources(&status.allocatable),
            Requests::from_list(&instance.spec.requests),
        ) {
            (Ok(mut free), Ok(reserved)) => {
                reserved.subtract_from(&mut free);
                self.in_flight.insert(name, free);
            }
            (Err(error), _) | (_, Err(error)) => {
                tracing::warn!(instance = name, %error, "Invalid NodeInstance resources");
            }
        }
    }
}

// Cache parsed annotation values across submission snapshot rebuilds.
#[derive(Default)]
pub(super) struct ReservationCache(HashMap<String, PoolResources>);

impl ReservationCache {
    fn get(&mut self, name: &str, value: &str) -> PoolResources {
        if let Some(&machine) = self.0.get(value) {
            return machine;
        }
        let planned = match serde_json::from_str::<ResourceList>(value) {
            Ok(resources) => Some(resources),
            Err(error) => {
                tracing::warn!(instance = name, %error, "Invalid planned capacity annotation");
                None
            }
        };
        let machine = PoolResources::from_machine(name, planned.as_ref(), None);
        self.0.insert(value.to_owned(), machine);
        machine
    }
}

pub(super) async fn pool_usage(
    nodes: &[Arc<Node>],
    instances: &[Arc<NodeInstance>],
    reservations: &mut ReservationCache,
) -> HashMap<String, PoolResources> {
    account_machines(nodes, instances, reservations, |_, _| {}).await
}

// Pair each registered node with its instance once. Only the scheduling snapshot
// needs to parse allocatable resources and track registration for nominated pods.
async fn account_machines<'a>(
    nodes: &'a [Arc<Node>],
    instances: &'a [Arc<NodeInstance>],
    reservations: &mut ReservationCache,
    mut visit: impl FnMut(Option<&'a NodeInstance>, Option<&'a Node>),
) -> HashMap<String, PoolResources> {
    let mut pools = HashMap::new();
    let mut by_provider = HashMap::new();
    let mut by_name = HashMap::new();
    for node in nodes {
        let Some(name) = node.metadata.name.as_deref() else {
            continue;
        };
        by_name.insert(name, node.as_ref());
        if let Some(id) = provider_id(node) {
            by_provider.insert(id, name);
        }
    }
    for instance in instances {
        tokio::task::consume_budget().await;
        let status = instance.status.as_ref();
        let node = take_node(instance, &mut by_name, &by_provider);
        if has_condition(instance, RELEASED)
            || status.is_some_and(|s| s.power_state == Some(PowerState::Terminated))
        {
            continue;
        }
        charge(&mut pools, reservations, Some(instance), node);
        visit(Some(instance), node);
    }
    for node in by_name.into_values() {
        charge(&mut pools, reservations, None, Some(node));
        visit(None, Some(node));
    }
    pools
}

pub(super) fn charge(
    pools: &mut HashMap<String, PoolResources>,
    reservations: &mut ReservationCache,
    instance: Option<&NodeInstance>,
    node: Option<&Node>,
) {
    let Some(pool) = instance
        .and_then(|i| i.labels().get(LABEL_NODE_POOL))
        .or_else(|| node?.labels().get(LABEL_NODE_POOL))
    else {
        return;
    };
    let name = instance
        .and_then(|i| i.metadata.name.as_deref())
        .or_else(|| node?.metadata.name.as_deref())
        .unwrap_or_default();
    let actual = instance
        .and_then(|i| i.status.as_ref())
        .map(|s| &s.capacity);
    let registered = node.and_then(|n| n.status.as_ref()?.capacity.as_ref());
    let machine = if actual.is_none_or(ResourceList::is_empty)
        && registered.is_none_or(ResourceList::is_empty)
        && let Some(value) = instance.and_then(|i| i.annotations().get(PLANNED_CAPACITY))
    {
        reservations.get(name, value)
    } else {
        PoolResources::from_machine(name, actual, registered)
    };
    pools.entry(pool.clone()).or_default().charge(machine);
}

// The Node may arrive before the controller has recorded status.nodeName.
fn take_node<'a>(
    instance: &NodeInstance,
    by_name: &mut HashMap<&str, &'a Node>,
    by_provider: &HashMap<&str, &str>,
) -> Option<&'a Node> {
    let status = instance.status.as_ref()?;
    let id = status.provider_id.as_deref().filter(|s| !s.is_empty());
    let name = id
        .and_then(|id| by_provider.get(id).copied())
        .or(status.node_name.as_deref())?;
    if id
        .zip(provider_id(by_name.get(name)?))
        .is_some_and(|(a, b)| a != b)
    {
        return None;
    }
    by_name.remove(name)
}

pub(super) fn same_node_usage(before: &Node, after: &Node) -> bool {
    // An empty capacity falls back to the NodeInstance's planned reservation.
    fn quota(node: &Node) -> Option<(Option<&Quantity>, Option<&Quantity>)> {
        let resources = node.status.as_ref()?.capacity.as_ref()?;
        (!resources.is_empty())
            .then(|| (resources.get(RESOURCE_CPU), resources.get(RESOURCE_MEMORY)))
    }
    provider_id(before) == provider_id(after)
        && before.labels().get(LABEL_NODE_POOL) == after.labels().get(LABEL_NODE_POOL)
        && quota(before) == quota(after)
}

fn resources(values: &ResourceList) -> Result<Allocatable, ResourceError> {
    values
        .iter()
        .map(|(key, q)| Ok((key.clone(), units(key, q)?)))
        .collect()
}

pub(super) fn total_free(machines: &HashMap<String, Allocatable>) -> Allocatable {
    let mut total = Allocatable::new();
    for free in machines.values() {
        for (key, value) in free {
            let amount = total.entry(key.clone()).or_default();
            *amount = amount.saturating_add(*value);
        }
    }
    total
}
