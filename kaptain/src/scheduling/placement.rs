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

//! Simulate first-fit placement against capacity left after binding and reservations.

mod anti_affinity;
pub(super) mod spread;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use k8s_openapi::api::core::v1::{Node, NodeSelector, Pod, PodSpec};
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_api::core::v1alpha1::node_pool::RequirementOperator;
use kaptain_topology::{DomainId, DomainMask};
use kube::ResourceExt;

pub(crate) use self::anti_affinity::AntiAffinity;
use self::anti_affinity::PodScope;
use super::constraints::{PodConstraints, VolumeTopology, matches_volumes};
use super::{CHECKS_PER_YIELD, Eligibility, needs_hostname, needs_workload_state};
use crate::labels::LABEL_HOSTNAME;
use crate::model::node::NodeIndex;
use crate::model::pod::node_name;
use crate::model::resources::{Allocatable, Requests, ResourceError};

#[derive(Default)]
pub(crate) struct Placement<'a> {
    pub(crate) ready: usize,
    pub(crate) ready_nodes: HashSet<String>,
    pub(crate) in_flight: usize,
    pub(crate) deferred: usize,
    pub(crate) invalid_requests: usize,
    pub(crate) unplaced: Vec<(&'a Pod, Demand<'a>)>,
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Ready(&'a Node),
    InFlight(&'a NodeInstance, Option<&'a Node>),
}

/// Resolve bindings and nominations identically for resident rules and incoming selectors.
pub(crate) struct PodHosts<'a> {
    pub(crate) nodes: &'a [Arc<Node>],
    pub(crate) instances: &'a [Arc<NodeInstance>],
    index: OnceLock<NodeIndex<'a>>,
}

impl<'a> PodHosts<'a> {
    pub(crate) fn new(nodes: &'a [Arc<Node>], instances: &'a [Arc<NodeInstance>]) -> Self {
        Self {
            nodes,
            instances,
            index: OnceLock::new(),
        }
    }

    pub(crate) fn index(&self) -> &NodeIndex<'a> {
        self.index.get_or_init(|| NodeIndex::new(self.nodes))
    }

    fn get<'h>(&'h self, pod: &Pod, nomination: Option<&'h NodeInstance>) -> Option<Target<'h>> {
        if let Some(name) = node_name(pod) {
            return self.index().get(name).map(Target::Ready);
        }
        Some(self.launching(nomination?).registered())
    }

    fn launching<'h>(&'h self, instance: &'h NodeInstance) -> Target<'h> {
        Target::InFlight(instance, self.index().registered(instance))
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct Demand<'a> {
    pub(super) constraints: PodConstraints<'a>,
    unresolved: bool,
    scope: PodScope<'a>,
    pub(super) launch: Option<Arc<spread::Launch<'a>>>,
    pub(super) requests: Requests<'a>,
}

impl<'a> Demand<'a> {
    pub(super) fn prepare(
        spec: &'a PodSpec,
        volumes: Option<&'a VolumeTopology>,
        topology_resolved: bool,
        scope: PodScope<'a>,
    ) -> Result<Self, ResourceError> {
        let mut constraints = PodConstraints::new(spec);
        if let Some(volumes) = volumes {
            constraints.require_volumes(volumes);
        }
        Ok(Self {
            scope,
            requests: Requests::from_pod(spec)?,
            constraints,
            unresolved: needs_workload_state(spec, volumes.is_some(), topology_resolved),
            launch: None,
        })
    }

    pub(super) fn heap_bytes(&self) -> usize {
        self.constraints.heap_bytes()
            + self.requests.heap_bytes()
            + self.scope.heap_bytes()
            + self.launch.as_deref().map_or(0, spread::Launch::heap_bytes)
    }

    // A registered node can satisfy a hostname selector, a new offering cannot.
    pub(super) fn deferred(&self, spec: &PodSpec) -> bool {
        self.unresolved || needs_hostname(spec)
    }
}

impl<'a> Placement<'a> {
    fn prepare(
        &mut self,
        pod: &'a Pod,
        volumes: Option<&'a VolumeTopology>,
        topology_resolved: bool,
        anti_affinity: &AntiAffinity,
    ) -> Option<Prepared<'a>> {
        let Some(spec) = pod.spec.as_ref().filter(|s| !uses_host_ports(s)) else {
            self.deferred += 1;
            return None;
        };
        match Demand::prepare(spec, volumes, topology_resolved, anti_affinity.scope(pod)) {
            Ok(demand) if !demand.unresolved => Some(Prepared {
                pod,
                spec,
                volumes: volumes.map_or(&[], |v| v.selectors.as_slice()),
                key: CursorKey {
                    demand,
                    allowed: Vec::new(),
                },
            }),
            Ok(_) => {
                self.deferred += 1;
                None
            }
            Err(error) => {
                self.invalid_requests += 1;
                if self.invalid_requests == 1 {
                    tracing::warn!(namespace = pod.metadata.namespace, name = pod.metadata.name, %error, "Invalid Pod resource request in batch");
                }
                None
            }
        }
    }
}

struct Prepared<'a> {
    pod: &'a Pod,
    spec: &'a PodSpec,
    volumes: &'a [NodeSelector],
    key: CursorKey<'a>,
}

impl Prepared<'_> {
    // The cache key does not preserve CSI label aliases or node identity.
    fn reusable(&self) -> bool {
        self.volumes.is_empty() && !self.key.demand.constraints.needs_identity(self.spec)
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct CursorKey<'a> {
    demand: Demand<'a>,
    // A previously skipped domain can reopen after a different replica is placed.
    allowed: Vec<Allowed>,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct Allowed {
    key: usize,
    mask: Option<DomainMask>,
    // Missing labels define no common domain for anti-affinity. Spread requires a label.
    allow_missing: bool,
}

impl Allowed {
    fn permits(&self, domain: Option<DomainId>) -> bool {
        domain.map_or(self.allow_missing, |id| {
            self.mask.as_ref().is_none_or(|m| m.contains(id))
        })
    }
}

impl CursorKey<'_> {
    fn heap_bytes(&self) -> usize {
        self.demand.heap_bytes()
            + size_of_val(self.allowed.as_slice())
            + self
                .allowed
                .iter()
                .filter_map(|a| a.mask.as_ref())
                .map(DomainMask::heap_bytes)
                .sum::<usize>()
    }
}

struct CursorCache<'a> {
    positions: HashMap<CursorKey<'a>, usize>,
    budget: usize,
}

impl<'a> CursorCache<'a> {
    // Capacity only decreases. Retry the last success but skip earlier failures.
    fn advance(&mut self, key: &CursorKey<'a>, index: usize) {
        if let Some(position) = self.positions.get_mut(key) {
            *position = index;
            return;
        }
        let bytes = size_of::<(CursorKey<'_>, usize)>() + key.heap_bytes();
        if let Some(left) = self.budget.checked_sub(bytes) {
            self.budget = left;
            self.positions.insert(key.clone(), index);
        }
    }
}

/// The full snapshot supplies topology. Only the free capacity maps allow placement.
pub(crate) struct PlacementBatch<'h, 's> {
    pub(crate) hosts: &'h PodHosts<'s>,
    // Earlier drains have first claim on Ready capacity and cannot trigger launches.
    pub(crate) reserved: usize,
    pub(crate) ready: &'h mut HashMap<String, Allocatable>,
    pub(crate) in_flight: &'h mut HashMap<String, Allocatable>,
    pub(crate) anti_affinity: &'h AntiAffinity,
}

impl PlacementBatch<'_, '_> {
    pub(crate) async fn place<'a>(
        self,
        pods: impl ExactSizeIterator<Item = (&'a Pod, Option<&'a VolumeTopology>)>,
        budget: usize,
    ) -> Placement<'a> {
        let mut result = Placement::default();
        if pods.len() == 0 {
            return result;
        }
        let mut targets = Targets::new(self, budget);
        for (pod, volumes) in pods {
            tokio::task::consume_budget().await;
            let Some(item) = result.prepare(pod, volumes, false, targets.anti_affinity) else {
                continue;
            };
            if let Search::Unplaced = targets.place(&item, &mut result, |_, _| true).await {
                result.unplaced.push((pod, item.key.demand));
            }
        }
        result
    }
}

enum Search<'a> {
    Placed(Target<'a>),
    Deferred,
    Unplaced,
}

struct Targets<'h, 'a> {
    ordered: Vec<(&'h str, Target<'h>)>,
    ready: &'h mut HashMap<String, Allocatable>,
    in_flight: &'h mut HashMap<String, Allocatable>,
    anti_affinity: &'h AntiAffinity,
    cursors: CursorCache<'a>,
    // Save only touched targets when spread may need a second pass.
    checkpoint: Option<HashMap<usize, Allocatable>>,
}

impl<'h, 'a> Targets<'h, 'a> {
    fn new(batch: PlacementBatch<'h, '_>, budget: usize) -> Self {
        Self {
            ordered: ordered_targets(&batch),
            ready: batch.ready,
            in_flight: batch.in_flight,
            anti_affinity: batch.anti_affinity,
            checkpoint: None,
            cursors: CursorCache {
                positions: HashMap::new(),
                budget,
            },
        }
    }

    fn restore(&mut self) {
        let Some(saved) = &mut self.checkpoint else {
            return;
        };
        for (i, free) in saved.drain() {
            let (name, target) = self.ordered[i];
            match target {
                Target::Ready(_) => self.ready.insert(name.to_owned(), free),
                Target::InFlight(..) => self.in_flight.insert(name.to_owned(), free),
            };
        }
        self.cursors.positions.clear();
    }

    async fn place(
        &mut self,
        item: &Prepared<'a>,
        result: &mut Placement<'a>,
        eligible: impl Fn(usize, Target<'h>) -> bool,
    ) -> Search<'h> {
        let key = &item.key;
        let reusable = item.reusable();
        let start = if reusable {
            self.cursors.positions.get(key).copied().unwrap_or(0)
        } else {
            0
        };
        let mut next = self.ordered.len();
        let mut uncertain = false;
        for (i, &(name, target)) in self.ordered.iter().enumerate().skip(start) {
            if i > start && (i - start).is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !eligible(i, target) {
                continue;
            }
            let Some(free) = (match target {
                Target::Ready(_) => self.ready.get_mut(name),
                Target::InFlight(..) => self.in_flight.get_mut(name),
            }) else {
                continue;
            };
            match target.check(item, free, self.anti_affinity) {
                Eligibility::Rejected => continue,
                Eligibility::Deferred => uncertain = true,
                Eligibility::Matched => {
                    if let Some(saved) = &mut self.checkpoint {
                        saved.entry(i).or_insert_with(|| free.clone());
                    }
                    key.demand.requests.subtract_from(free);
                    next = i;
                    break;
                }
            }
        }
        if reusable && !uncertain && next > start {
            self.cursors.advance(key, next);
        }
        if let Some(&(name, target)) = self.ordered.get(next) {
            match target {
                Target::Ready(_) => {
                    result.ready += 1;
                    if !result.ready_nodes.contains(name) {
                        result.ready_nodes.insert(name.to_owned());
                    }
                }
                Target::InFlight(..) => result.in_flight += 1,
            }
            Search::Placed(target)
        } else if uncertain {
            result.deferred += 1;
            Search::Deferred
        } else {
            Search::Unplaced
        }
    }
}

fn ordered_targets<'a>(batch: &PlacementBatch<'a, '_>) -> Vec<(&'a str, Target<'a>)> {
    let mut targets = Vec::with_capacity(batch.ready.len() + batch.in_flight.len());
    for node in batch.hosts.nodes {
        if let Some(name) = node.metadata.name.as_deref()
            && batch.ready.contains_key(name)
        {
            targets.push((name, Target::Ready(node)));
        }
    }
    for instance in batch.hosts.instances {
        if let Some(name) = instance.metadata.name.as_deref()
            && batch.in_flight.contains_key(name)
        {
            targets.push((name, batch.hosts.launching(instance)));
        }
    }
    // Reflector iteration order is unstable. Prefer registered nodes, then break ties by name.
    targets.sort_unstable_by_key(|(name, host)| (matches!(host, Target::InFlight(..)), *name));
    targets
}

impl<'a> Target<'a> {
    // Use the real node as soon as it registers, even while capacity is initializing.
    fn registered(self) -> Self {
        match self {
            Self::InFlight(_, Some(node)) => Self::Ready(node),
            target => target,
        }
    }

    fn label(self, key: &str) -> Option<Cow<'a, str>> {
        match self.registered() {
            Self::Ready(node) => node.labels().get(key).map(|v| Cow::Borrowed(v.as_str())),
            Self::InFlight(instance, _) => {
                if key == LABEL_HOSTNAME {
                    // '/' cannot occur in a real Kubernetes label value.
                    return Some(format!("instance/{}", instance.metadata.name.as_deref()?).into());
                }
                if let Some(value) = instance.labels().get(key) {
                    return Some(Cow::Borrowed(value.as_str()));
                }
                instance.spec.requirements.iter().find_map(|r| {
                    (r.key == key
                        && matches!(r.operator, RequirementOperator::In)
                        && r.values.len() == 1)
                        .then(|| Cow::Borrowed(r.values[0].as_str()))
                })
            }
        }
    }

    fn check(
        &self,
        item: &Prepared<'_>,
        free: &Allocatable,
        anti_affinity: &AntiAffinity,
    ) -> Eligibility {
        let Prepared {
            pod,
            spec,
            volumes,
            key,
        } = item;
        let demand = &key.demand;
        if !demand.requests.fits_free(free) {
            return Eligibility::Rejected;
        }
        match self {
            Self::Ready(node)
                if demand.constraints.matches_node(spec, node)
                    && matches_volumes(volumes, node) =>
            {
                anti_affinity.check(pod, *self)
            }
            Self::InFlight(instance, _) if demand.constraints.matches_instance(spec, instance) => {
                anti_affinity.check(pod, *self)
            }
            _ => Eligibility::Rejected,
        }
    }
}

// Port occupancy is not part of the resource snapshot yet.
fn uses_host_ports(spec: &PodSpec) -> bool {
    spec.containers
        .iter()
        .chain(spec.init_containers.iter().flatten())
        .flat_map(|c| c.ports.iter().flatten())
        .any(|p| p.host_port.is_some_and(|port| port > 0))
}

#[cfg(test)]
mod tests;
