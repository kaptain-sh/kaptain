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

//! Submit one immutable NodeInstance per plan and bridge the gap until its watch event.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use http::StatusCode;
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::api::PostParams;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Resource, ResourceExt};
use tokio::time::{Instant, timeout};

use super::nomination::{self, NOMINATED_PODS, Selection};
use super::{Provisioner, capacity, pod};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_ZONE};
use crate::runtime::SharedStore;
use crate::scheduling::{PlannedNode, PoolView};

const MAX_CREATES: usize = 16;
const API_TIMEOUT: Duration = Duration::from_secs(30);
const WATCH_GRACE: Duration = Duration::from_secs(30);

pub(super) enum Pending {
    Created(Arc<NodeInstance>, Instant),
    Uncertain(Arc<NodeInstance>),
}

impl Pending {
    fn created(instance: NodeInstance) -> Self {
        Self::Created(Arc::new(instance), Instant::now())
    }

    fn instance(&self) -> &Arc<NodeInstance> {
        match self {
            Self::Created(instance, _) | Self::Uncertain(instance) => instance,
        }
    }

    fn needs_check(&self) -> bool {
        match self {
            Self::Created(_, at) => at.elapsed() >= WATCH_GRACE,
            Self::Uncertain(_) => true,
        }
    }
}

impl Provisioner {
    // Confirm unseen writes once per batch. A failed lookup leaves the reservation intact.
    pub(super) async fn instances(&mut self) -> Option<Vec<Arc<NodeInstance>>> {
        let store = self.instances.ready().await.ok()?;
        let names: Vec<_> = self
            .pending
            .iter()
            .filter(|(name, pending)| {
                pending.needs_check() && store.get(&ObjectRef::new(name)).is_none()
            })
            .map(|(name, _)| name.clone())
            .collect();
        self.confirm(names).await;
        self.cached_instances().await
    }

    async fn confirm(&mut self, names: Vec<String>) {
        let api = &self.api;
        let mut checks = stream::iter(names)
            .map(|name| async move {
                let result = timeout(API_TIMEOUT, api.get_opt(&name)).await;
                (name, result)
            })
            .buffer_unordered(MAX_CREATES);
        while let Some((name, result)) = checks.next().await {
            match result {
                Ok(Ok(Some(instance))) => {
                    self.pending.insert(name, Pending::created(instance));
                }
                Ok(Ok(None)) => {
                    self.pending.remove(&name);
                }
                Ok(Err(error)) => {
                    tracing::warn!(instance = name, %error, "Could not confirm NodeInstance creation")
                }
                Err(error) => {
                    tracing::warn!(instance = name, %error, "NodeInstance lookup timed out")
                }
            }
        }
    }

    async fn cached_instances(&mut self) -> Option<Vec<Arc<NodeInstance>>> {
        let mut instances = self.instances.ready().await.ok()?.state();
        if !self.pending.is_empty() {
            for instance in &instances {
                if let Some(name) = &instance.metadata.name {
                    self.pending.remove(name);
                }
            }
            instances.extend(self.pending.values().map(|p| p.instance().clone()));
        }
        Some(instances)
    }

    pub(super) async fn submit(&mut self, plans: &[PlannedNode<'_>], pools: &[PoolView<'_>]) {
        for window in plans.chunks(MAX_CREATES) {
            let Some(requests) = self.prepare(window, pools).await else {
                return;
            };
            let api = &self.api;
            let mut writes = stream::iter(requests)
                .map(|instance| async move { (instance.name_any(), create(api, instance).await) })
                .buffer_unordered(MAX_CREATES);
            while let Some((name, result)) = writes.next().await {
                match result {
                    Ok(pending) => {
                        self.pending.insert(name, pending);
                    }
                    Err(error) => {
                        tracing::warn!(instance = name, %error, "NodeInstance creation rejected")
                    }
                }
            }
        }
    }

    async fn prepare(
        &mut self,
        plans: &[PlannedNode<'_>],
        pools: &[PoolView<'_>],
    ) -> Option<Vec<NodeInstance>> {
        let instances = self.cached_instances().await?;
        let nodes = self.nodes.ready().await.ok()?;
        let usage = capacity::pool_usage(&nodes.state(), &instances).await;
        let nominations = nomination::reservations(&instances, Timestamp::now());
        let names = instances
            .iter()
            .filter_map(|i| i.metadata.name.as_deref())
            .collect();
        let mut budgets = HashMap::new();
        let mut requests = Vec::new();
        for plan in plans {
            let pool = pools[plan.pool].pool;
            if !pool_current(&self.pools, pool).await
                || !pods_current(&self.pods, &plan.pods, &nominations).await
            {
                continue;
            }
            // Earlier windows are already in usage. Share the remaining budget
            // across requests in this window before any concurrent POST starts.
            let budget = budgets.entry(plan.pool).or_insert_with(|| {
                usage
                    .get(&pool.name_any())
                    .copied()
                    .unwrap_or_default()
                    .remaining(pool.spec.limits.as_ref())
                    .unwrap_or_default()
            });
            if plan.try_reserve(budget) {
                requests.push(build(plan, pools, &names));
            }
        }
        Some(requests)
    }
}

async fn pool_current(store: &SharedStore<NodePool>, planned: &NodePool) -> bool {
    let Ok(Some(current)) = store.get(&ObjectRef::from_obj(planned)).await else {
        return false;
    };
    current.metadata.resource_version == planned.metadata.resource_version
        && current.metadata.deletion_timestamp.is_none()
}

pub(super) async fn pods_current(
    store: &SharedStore<Pod>,
    planned: &[&Pod],
    nominations: &Selection<'_>,
) -> bool {
    let Ok(pods) = store.ready().await else {
        return false;
    };
    planned.iter().all(|&pod| {
        let Some(current) = pods.get(&ObjectRef::from_obj(pod)) else {
            return false;
        };
        pod::provisionable(&current)
            && !nominations.has_nomination(&current)
            && (std::ptr::eq(current.as_ref(), pod)
                || (current.spec == pod.spec && current.labels() == pod.labels()))
    })
}

fn build(plan: &PlannedNode<'_>, pools: &[PoolView<'_>], existing: &HashSet<&str>) -> NodeInstance {
    let pool = pools[plan.pool].pool;
    let pool_name = pool.name_any();
    let mut pods: Vec<_> = plan
        .pods
        .iter()
        .map(|p| format!("{}/{}", p.namespace().unwrap_or_default(), p.name_any()))
        .collect();
    pods.sort_unstable();
    let nominations = pods.join(",");
    let name = instance_name(&pool_name, &nominations, existing);
    let (spec, planned_capacity) = plan.launch(pools);
    let mut instance = NodeInstance::new(&name, spec);
    if let Some(node) = &pool.spec.node {
        let mut labels = node.labels.clone();
        for key in [LABEL_INSTANCE_TYPE, LABEL_ZONE, LABEL_CAPACITY_TYPE] {
            labels.remove(key);
        }
        instance.metadata.labels = Some(labels);
    }
    instance
        .labels_mut()
        .insert(LABEL_NODE_POOL.into(), pool_name);
    let annotations = instance.annotations_mut();
    annotations.insert(NOMINATED_PODS.into(), nominations);
    if !planned_capacity.is_empty() {
        let value = serde_json::to_string(planned_capacity)
            .expect("resource names and quantities serialize as strings");
        annotations.insert(capacity::PLANNED_CAPACITY.into(), value);
    }
    instance
        .owner_references_mut()
        .extend(pool.controller_owner_ref(&()));
    instance
}

// Replaying the same nominations before the watch catches up must use the same name.
// An older, no longer active instance can still exist after its nomination expires.
fn instance_name(pool: &str, pods: &str, existing: &HashSet<&str>) -> String {
    let mut attempt = 0_u64;
    loop {
        let mut hash = DefaultHasher::new();
        (pool, pods, attempt).hash(&mut hash);
        let name = format!("{pool}-{:016x}", hash.finish());
        if !existing.contains(name.as_str()) {
            return name;
        }
        attempt += 1;
    }
}

async fn create(api: &Api<NodeInstance>, instance: NodeInstance) -> Result<Pending, kube::Error> {
    let name = instance.metadata.name.as_deref();
    let params = PostParams::default();
    match timeout(API_TIMEOUT, api.create(&params, &instance)).await {
        Ok(Ok(created)) => {
            tracing::info!(
                instance = name,
                pool = created.labels().get(LABEL_NODE_POOL),
                "Created NodeInstance"
            );
            return Ok(Pending::created(created));
        }
        Ok(Err(error)) => {
            // A conflict can be our earlier write. Confirm it by name just like a timeout.
            if let kube::Error::Api(status) = &error
                && let Ok(code) = StatusCode::from_u16(status.code)
                && code.is_client_error()
                && !matches!(code, StatusCode::CONFLICT | StatusCode::REQUEST_TIMEOUT)
            {
                return Err(error);
            }
            tracing::warn!(instance = name, %error, "Uncertain NodeInstance creation");
        }
        Err(error) => tracing::warn!(instance = name, %error, "NodeInstance creation timed out"),
    }
    Ok(Pending::Uncertain(Arc::new(instance)))
}
