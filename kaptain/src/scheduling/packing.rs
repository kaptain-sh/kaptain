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

//! Pack unplaced pods into batch-local node plans. IDs stay paired with their pool snapshot.

mod cheaper;
mod quota;
mod spec;

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Pod, PodSpec};

pub(crate) use self::quota::PoolBudget;
use self::quota::{Options, Quota};
use super::{AntiAffinity, BatchMatches, CHECKS_PER_YIELD, Demand, Eligibility, PoolView};
use crate::model::instance_type::HourlyPrice;
use crate::model::resources::Requests;

#[derive(Default)]
pub(crate) struct Plan<'a> {
    pub(crate) nodes: Vec<PlannedNode<'a>>,
    pub(crate) deferred: usize,
    pub(crate) rejected: usize,
}

pub(crate) struct PlannedNode<'a> {
    pub(crate) pool: usize,
    pub(crate) pods: Vec<&'a Pod>,
    // Workload only. Each remaining offering has its own DaemonSet overhead.
    requests: Requests<'a>,
    options: Arc<Options>,
}

// All plans before the cursor already failed this demand. Their choices can only shrink.
#[derive(Default)]
struct Group {
    choices: Vec<(usize, Arc<Options>)>,
    cursor: usize,
    deferred: bool,
}

impl<'a> BatchMatches<'_, 'a> {
    async fn match_group(
        &mut self,
        pod: &Pod,
        spec: &PodSpec,
        demand: &Demand<'a>,
        anti_affinity: &AntiAffinity,
    ) -> Group {
        let matches = self.match_demand(spec, demand).await;
        let mut group = Group {
            deferred: matches.eligibility == Eligibility::Deferred,
            ..Group::default()
        };
        if matches.eligibility != Eligibility::Matched {
            return group;
        }
        for matched in matches.pools.iter() {
            let pool = self.pools[matched.index];
            let (mut ids, mut deferred) = matched.selection.confirmed_ids(pool.indices.len());
            let launch = match demand.launch.as_deref() {
                Some(launch) => launch.restrict(pool, &mut ids).await,
                None => None,
            };
            if !anti_affinity.is_empty() || launch.is_some() {
                let mut accepted = BitSet::new();
                for (i, id) in ids.iter().enumerate() {
                    if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                        tokio::task::yield_now().await;
                    }
                    if launch.is_some_and(|l| !l.compatible(pool, id)) {
                        continue;
                    }
                    match anti_affinity.evaluate(pod, |key| pool.label(id, key), false) {
                        Eligibility::Matched => {
                            accepted.insert(id);
                        }
                        Eligibility::Deferred => deferred = true,
                        Eligibility::Rejected => {}
                    }
                }
                ids = accepted;
            }
            group.deferred |= deferred;
            if !ids.is_empty() {
                let options = Options::new(pool, ids, matched.couples_zones || deferred);
                group.choices.push((matched.index, Arc::new(options)));
            }
        }
        group
    }
}

impl Group {
    fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + self.choices.capacity() * size_of::<(usize, Arc<Options>)>()
            + self
                .choices
                .iter()
                .map(|(_, choice)| {
                    size_of::<Options>()
                        + 2 * size_of::<usize>()
                        + choice.ids.capacity() / u8::BITS as usize
                })
                .sum::<usize>()
    }

    fn best(&self, pools: &[PoolView<'_>], quotas: &[Quota]) -> Option<(usize, Arc<Options>)> {
        self.choices
            .iter()
            .filter_map(|(i, options)| {
                quotas[*i]
                    .fit(pools[*i], options)
                    .map(|choice| (*i, choice))
            })
            .min_by_key(|(i, options)| {
                let pool = pools[*i].pool;
                (
                    Reverse(pool.spec.priority),
                    options.price.is_none(),
                    options.price,
                    pool.metadata.name.as_deref(),
                )
            })
    }
}

/// Reserve quota as soon as a placement is accepted. Only successful nodes
/// can contribute replicas to a subsequent spread decision.
pub(super) struct Packer<'a> {
    pub(super) plan: Plan<'a>,
    quotas: Vec<Quota>,
    groups: HashMap<Demand<'a>, Group>,
}

impl<'a> Packer<'a> {
    pub(super) fn new(pools: &[PoolView<'_>]) -> Self {
        Self {
            plan: Plan::default(),
            quotas: pools.iter().map(|pool| Quota::new(pool.budget)).collect(),
            groups: HashMap::new(),
        }
    }

    pub(super) async fn pack_one(
        &mut self,
        batch: &mut BatchMatches<'_, 'a>,
        pod: &'a Pod,
        demand: Demand<'a>,
        anti_affinity: &AntiAffinity,
    ) {
        let choices = std::iter::once(((), demand));
        match self.add(batch, pod, choices, anti_affinity).await {
            Ok(_) => {}
            Err(Eligibility::Deferred) => self.plan.deferred += 1,
            Err(_) => self.plan.rejected += 1,
        }
    }

    /// Try every compatible plan before reserving quota for the first feasible
    /// launch. Return the successful choice and the selected node index.
    pub(super) async fn add<T>(
        &mut self,
        batch: &mut BatchMatches<'_, 'a>,
        pod: &'a Pod,
        choices: impl Iterator<Item = (T, Demand<'a>)> + Send,
        anti_affinity: &AntiAffinity,
    ) -> Result<(T, usize), Eligibility> {
        let spec = pod.spec.as_ref().ok_or(Eligibility::Deferred)?;
        let mut fallback = None;
        let mut failure = Eligibility::Rejected;
        let nodes = &mut self.plan.nodes;
        for (key, demand) in choices {
            if demand.deferred(spec) {
                return Err(Eligibility::Deferred);
            }
            let mut uncached;
            let group = if let Some(group) = self.groups.get_mut(&demand) {
                batch.stats.hits += 1;
                group
            } else {
                let group = batch.match_group(pod, spec, &demand, anti_affinity).await;
                let bytes = size_of_val(&demand) + demand.heap_bytes() + group.heap_bytes();
                if !demand.constraints.needs_identity(spec) && batch.stats.reserve(bytes) {
                    self.groups.entry(demand.clone()).or_insert(group)
                } else {
                    uncached = group;
                    &mut uncached
                }
            };
            if group.deferred {
                failure = Eligibility::Deferred;
            }
            if group.choices.is_empty() {
                continue;
            }
            for (i, node) in nodes.iter_mut().enumerate().skip(group.cursor) {
                tokio::task::consume_budget().await;
                batch.stats.plan_attempts += 1;
                let quota = &mut self.quotas[node.pool];
                if let Some((_, options)) =
                    group.choices.iter().find(|(pool, _)| *pool == node.pool)
                    && node.try_add(batch, &demand.requests, options, quota).await
                {
                    node.pods.push(pod);
                    return Ok((key, i));
                }
                group.cursor += 1;
            }
            if fallback.is_none()
                && let Some((pool, options)) = group.best(batch.pools, &self.quotas)
            {
                fallback = Some((key, pool, options, demand.requests));
                if nodes.is_empty() {
                    break;
                }
            }
        }
        let (key, pool, options, requests) = fallback.ok_or(failure)?;
        self.quotas[pool]
            .open(batch.pools[pool], &mut self.plan.nodes, &options)
            .await;
        self.plan.nodes.push(PlannedNode {
            pool,
            pods: vec![pod],
            requests,
            options,
        });
        Ok((key, self.plan.nodes.len() - 1))
    }
}

impl<'a> BatchMatches<'_, 'a> {
    /// Rank each observed domain combination as the packer would. Cheaper uses price
    /// first and only considers known quotes below the source total.
    pub(super) async fn launch_choices(
        &mut self,
        pod: &'a Pod,
        spec: &PodSpec,
        demand: &Demand<'a>,
        anti_affinity: &AntiAffinity,
        cheaper_than: Option<HourlyPrice>,
        mut combination: impl FnMut(usize, usize) -> Option<usize>,
    ) -> Vec<(usize, usize)> {
        let group = self.match_group(pod, spec, demand, anti_affinity).await;
        let mut best = Vec::new();
        for (i, options) in group.choices {
            let pool = self.pools[i];
            for (pos, id) in options.ids.iter().enumerate() {
                if pos > 0 && pos.is_multiple_of(CHECKS_PER_YIELD) {
                    tokio::task::yield_now().await;
                }
                let (machine, offer) = pool.offering(id);
                if let Some(limit) = cheaper_than
                    && offer.price.is_none_or(|price| price >= limit)
                {
                    continue;
                }
                let rank = (
                    cheaper_than.and(offer.price),
                    Reverse(pool.pool.spec.priority),
                    offer.price.is_none(),
                    offer.price,
                    pool.pool.metadata.name.as_deref(),
                    &offer.zone,
                    &machine.name,
                    i,
                    id,
                );
                let Some(choice) = combination(i, id) else {
                    continue;
                };
                // Combination IDs are assigned densely in order of first encounter.
                if choice == best.len() {
                    best.push(rank);
                } else {
                    best[choice] = best[choice].min(rank);
                }
            }
        }
        best.sort_unstable();
        best.into_iter().map(|(.., pool, id)| (pool, id)).collect()
    }

    pub(crate) async fn pack(
        &mut self,
        pods: Vec<(&'a Pod, Demand<'a>)>,
        anti_affinity: &AntiAffinity,
    ) -> Plan<'a> {
        let mut packer = Packer::new(self.pools);
        for (pod, demand) in pods {
            tokio::task::consume_budget().await;
            packer.pack_one(self, pod, demand, anti_affinity).await;
        }
        packer.plan
    }
}

impl<'a> PlannedNode<'a> {
    async fn try_add(
        &mut self,
        batch: &mut BatchMatches<'_, 'a>,
        requests: &Requests<'a>,
        choices: &Options,
        quota: &mut Quota,
    ) -> bool {
        if self.options.ids.is_disjoint(&choices.ids) {
            return false;
        }
        let Some(sum) = self.requests.combined(requests) else {
            return false;
        };
        let mut ids = self.options.ids.clone();
        ids.intersect_with(&choices.ids);
        batch.fit_plan(self.pool, &sum, &mut ids).await;
        if ids.is_empty() {
            return false;
        }
        // Equal IDs can still imply different constraints on future offerings.
        let couples_zones = self.options.couples_zones || choices.couples_zones;
        if ids != self.options.ids || couples_zones != self.options.couples_zones {
            let next = Options::new(batch.pools[self.pool], ids, couples_zones);
            quota.replace(&self.options, &next);
            self.options = Arc::new(next);
        }
        self.requests = sum;
        true
    }
}

#[cfg(test)]
mod tests;
