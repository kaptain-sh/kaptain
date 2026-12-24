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

//! Resolve eligible pools against one provider catalog snapshot per batch.

pub(super) mod aws;
mod pool;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use k8s_openapi::api::apps::v1::DaemonSet;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::PoolLifecycle;
use kube::runtime::reflector::ObjectRef;
use kube::{Resource, ResourceExt};

pub(super) use self::pool::PoolResources;
use self::pool::{DaemonSets, PoolCandidates};
use super::conditions::{READY, STATUS_TRUE, condition_status};
use super::node_template::NodeTemplate;
use crate::model::instance_type::InstanceType;
use crate::runtime::SharedStore;

pub(super) trait InstanceCatalog: Send + Sync + 'static {
    type Template: NodeTemplate;
    type Snapshot: Send;
    type Cached: Send;

    /// A missing catalog defers the batch.
    fn snapshot(&self) -> impl Future<Output = Option<Self::Snapshot>> + Send;

    /// Validate any cached result against the snapshot. Failure skips only this template.
    fn resolve(
        snapshot: &Self::Snapshot,
        template: &Self::Template,
        cached: Option<Self::Cached>,
    ) -> Option<(Self::Cached, Arc<[InstanceType]>)>;
}

/// Provisioning borrows the pool choices without depending on the provider's template cache.
pub(super) struct ResolvedCandidates<'a> {
    pub(super) template_count: usize,
    pub(super) pools: &'a BTreeMap<String, PoolCandidates>,
}

pub(super) struct CandidateResolver<C: InstanceCatalog> {
    catalog: Arc<C>,
    templates: SharedStore<C::Template>,
    template_cache: BTreeMap<String, C::Cached>,
    pool_cache: BTreeMap<String, PoolCandidates>,
    previous_daemon_sets: Vec<Arc<DaemonSet>>,
}

impl<C: InstanceCatalog> CandidateResolver<C> {
    pub(super) fn new(catalog: Arc<C>, templates: SharedStore<C::Template>) -> Self {
        Self {
            catalog,
            templates,
            template_cache: BTreeMap::new(),
            pool_cache: BTreeMap::new(),
            previous_daemon_sets: Vec::new(),
        }
    }

    pub(super) async fn resolve(
        &mut self,
        pools: &SharedStore<NodePool>,
        usage: &HashMap<String, PoolResources>,
        mut daemon_sets: Vec<Arc<DaemonSet>>,
    ) -> Option<ResolvedCandidates<'_>> {
        let pools = pools.ready().await.ok()?;
        let templates = self.templates.ready().await.ok()?;
        let snapshot = self.catalog.snapshot().await?;
        let mut by_template = BTreeMap::new();
        for pool in pools.state_filter(active_pool::<C::Template>) {
            by_template
                .entry(pool.spec.template_ref.name.clone())
                .or_insert_with(Vec::new)
                .push(pool);
        }

        let mut resolved_templates = BTreeMap::new();
        let mut resolved_pools = BTreeMap::new();
        let mut daemons = DaemonSets::new(&mut daemon_sets, &self.previous_daemon_sets);
        for (name, pools) in by_template {
            let Some(template) = templates.get(&ObjectRef::new(&name)) else {
                continue;
            };
            if template.meta().deletion_timestamp.is_some()
                || condition_status(template.conditions(), READY, template.meta().generation)
                    != STATUS_TRUE
            {
                continue;
            }
            let cached = self.template_cache.remove(&name);
            let Some((entry, types)) = C::resolve(&snapshot, &template, cached) else {
                continue;
            };
            resolved_templates.insert(name, entry);
            for pool in pools {
                let pool_name = pool.name_any();
                let cached = self.pool_cache.remove(&pool_name);
                let used = usage.get(&pool_name).copied().unwrap_or_default();
                let mut candidates = PoolCandidates::resolve(pool, types.clone(), cached, used);
                candidates.reserve_daemons(&mut daemons).await;
                resolved_pools.insert(pool_name, candidates);
            }
        }
        // Retain only templates and pools that were eligible in this batch.
        self.template_cache = resolved_templates;
        self.pool_cache = resolved_pools;
        self.previous_daemon_sets = daemon_sets;
        Some(ResolvedCandidates {
            template_count: self.template_cache.len(),
            pools: &self.pool_cache,
        })
    }
}

pub(super) fn active_pool<T: NodeTemplate>(pool: &NodePool) -> bool {
    pool.metadata.deletion_timestamp.is_none()
        && matches!(pool.spec.lifecycle, PoolLifecycle::Active)
        && pool.spec.template_ref.kind == T::kind(&())
        && pool.status.as_ref().is_some_and(|status| {
            condition_status(&status.conditions, READY, pool.metadata.generation) == STATUS_TRUE
        })
}
