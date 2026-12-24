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

//! Select only initialized instances with an unambiguous, healthy Node.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::core::FinalizerExt;

use super::strategy::{self, Strategy};
use super::{Activity, REASON, VALIDATION_DELAY, activity, elapsed};
use crate::controllers::conditions::{INITIALIZED, READY, has_condition, ready_status, true_since};
use crate::controllers::nomination::FINALIZER;
use crate::labels::LABEL_NODE_POOL;
use crate::model::node::{disrupting, provider_id};

pub(super) fn id(ni: &NodeInstance) -> Option<&str> {
    ni.status
        .as_ref()?
        .provider_id
        .as_deref()
        .filter(|id| !id.is_empty())
}

// Recovery must still recognize the owner if the mutable pool label changed.
pub(in crate::controllers) fn owned_by(pool: &NodePool, ni: &NodeInstance) -> bool {
    ni.spec.template_ref.kind == pool.spec.template_ref.kind
        && ni.owner_references().iter().any(|owner| {
            owner.controller == Some(true) && Some(&owner.uid) == pool.metadata.uid.as_ref()
        })
}

/// Return the initialization time only for a healthy, matching pair.
pub(super) fn eligible_since(ni: &NodeInstance, node: &Node) -> Option<Timestamp> {
    let status = ni.status.as_ref()?;
    let initialized = Timestamp::from_second(true_since(ni, INITIALIZED)?).ok()?;
    (ni.metadata.deletion_timestamp.is_none()
        && ni.has_finalizer(FINALIZER)
        && has_condition(ni, READY)
        && matches!(
            status.power_state,
            Some(PowerState::Starting | PowerState::Running)
        )
        && node.metadata.deletion_timestamp.is_none()
        && node.has_finalizer(FINALIZER)
        && ready_status(node).is_some()
        && node
            .spec
            .as_ref()
            .is_some_and(|s| s.unschedulable != Some(true))
        && status.node_name == node.metadata.name
        && id(ni).is_some_and(|id| Some(id) == provider_id(node))
        && node.labels().get(LABEL_NODE_POOL) == ni.labels().get(LABEL_NODE_POOL))
    .then_some(initialized)
}

pub(super) struct ActivePool<'a> {
    pool: &'a NodePool,
    strategies: Vec<Strategy>,
}

pub(super) fn active_pools(pools: &[Arc<NodePool>]) -> HashMap<&str, ActivePool<'_>> {
    let mut active = HashMap::new();
    for pool in pools {
        let Some(name) = pool.metadata.name.as_deref() else {
            continue;
        };
        let strategies: Vec<_> = strategy::ORDER
            .iter()
            .filter_map(|&reason| Strategy::active(reason, pool))
            .collect();
        if !strategies.is_empty() {
            active.insert(name, ActivePool { pool, strategies });
        }
    }
    active
}

#[derive(Clone, Copy)]
pub(super) struct Candidate<'a> {
    pub ni: &'a NodeInstance,
    pub node: &'a Node,
    pub node_name: &'a str,
    pub id: &'a str,
    pub idle: Timestamp,
    pub busy: bool,
    pub last_activity: Timestamp,
    pub validating_since: Timestamp,
}

impl Candidate<'_> {
    fn validated(
        mut self,
        strategy: &Strategy,
        previous: &Waiting,
        waiting: &mut Waiting,
        now: Timestamp,
    ) -> Option<Self> {
        let uid = self.ni.metadata.uid.as_ref()?;
        if !strategy.should_disrupt(&self, now) {
            return None;
        }
        if let Some(&start) = previous
            .get(&strategy.reason())
            .and_then(|by_uid| by_uid.get(uid))
            && start >= self.last_activity
        {
            self.validating_since = start;
        }
        waiting
            .entry(strategy.reason())
            .or_default()
            .insert(uid.clone(), self.validating_since);
        elapsed(self.validating_since, now, VALIDATION_DELAY).then_some(self)
    }
}

pub(super) type Waiting = HashMap<DisruptionReason, HashMap<String, Timestamp>>;
pub(super) type ByPool<'a> = HashMap<&'a str, Vec<Candidate<'a>>>;

#[derive(Default)]
pub(super) struct Selection<'a> {
    candidates: HashMap<DisruptionReason, ByPool<'a>>,
    pub updates: Vec<(&'a NodeInstance, Timestamp)>,
}

impl<'a> Selection<'a> {
    pub(super) fn take(&mut self, reason: DisruptionReason) -> ByPool<'a> {
        self.candidates.remove(&reason).unwrap_or_default()
    }

    pub(super) fn block_rotations(&mut self, pool: &str) {
        for (reason, candidates) in &mut self.candidates {
            if !strategy::independent(*reason) {
                candidates.remove(pool);
            }
        }
    }
}

pub(super) struct Snapshot<'a> {
    pub instances: HashMap<&'a str, Option<&'a NodeInstance>>,
    nodes: HashMap<&'a str, Option<&'a Node>>,
    pub pods: &'a [Arc<Pod>],
    busy: HashSet<&'a str>,
}

// Keep duplicates visible for budget accounting but never select them.
fn unique<T>(items: &[Arc<T>], key: fn(&T) -> Option<&str>) -> HashMap<&str, Option<&T>> {
    let mut map = HashMap::new();
    for item in items {
        if let Some(key) = key(item) {
            map.entry(key)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(item.as_ref()));
        }
    }
    map
}

impl<'a> Snapshot<'a> {
    pub(super) fn new(
        instances: &'a [Arc<NodeInstance>],
        nodes: &'a [Arc<Node>],
        pods: &'a [Arc<Pod>],
    ) -> Self {
        Self {
            pods,
            instances: unique(instances, id),
            nodes: unique(nodes, provider_id),
            busy: pods
                .iter()
                .filter_map(|pod| activity::target(pod))
                .collect(),
        }
    }

    pub(super) fn select(
        &self,
        active: &HashMap<&str, ActivePool<'_>>,
        activity: &Activity,
        waiting: &mut Waiting,
        now: Timestamp,
    ) -> Selection<'a> {
        let previous = std::mem::take(waiting);
        let mut selection = Selection::default();
        if active.is_empty() {
            return selection;
        }
        for ni in self.instances.values().flatten() {
            let Some(name) = ni.labels().get(LABEL_NODE_POOL) else {
                continue;
            };
            let Some(policy) = active.get(name.as_str()) else {
                continue;
            };
            if !owned_by(policy.pool, ni) {
                continue;
            }
            if let Some(last) = activity.pending_update(ni) {
                selection.updates.push((ni, last));
                continue;
            }
            let Some(candidate) = self.candidate(ni, activity, now) else {
                continue;
            };
            for strategy in &policy.strategies {
                if let Some(validated) = candidate.validated(strategy, &previous, waiting, now) {
                    let pools = selection.candidates.entry(strategy.reason()).or_default();
                    pools.entry(name).or_default().push(validated);
                }
            }
        }
        selection
    }

    fn candidate(
        &self,
        ni: &'a NodeInstance,
        activity: &Activity,
        now: Timestamp,
    ) -> Option<Candidate<'a>> {
        let id = id(ni)?;
        let node = self.nodes.get(id).copied().flatten()?;
        let name = node.metadata.name.as_deref()?;
        if disrupting(node) || node.annotations().contains_key(REASON) {
            return None;
        }
        let initialized = eligible_since(ni, node)?;
        let idle = ni
            .status
            .as_ref()?
            .last_pod_event_time
            .as_ref()
            .map_or(initialized, |t| t.0.max(initialized));
        let last_activity = idle.max(activity.quiet_since(name));
        Some(Candidate {
            ni,
            node_name: name,
            node,
            id,
            idle,
            busy: self.busy.contains(name),
            last_activity,
            validating_since: now,
        })
    }
}
