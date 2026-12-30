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

//! Assign replicas to real domain combinations before packing unrelated Pods into the remaining capacity.

use std::collections::HashMap;
use std::sync::Arc;

use kaptain_topology::{Constraint, DomainId, FirstFail, Simulation, SnapshotMismatch};

use super::domains::{Domains, Host, Selection};
use crate::model::Eligibility;
use crate::model::instance_type::HourlyPrice;
use crate::model::node::NodeIndex;
use crate::scheduling::packing::Packer;
use crate::scheduling::placement::{Placement, Prepared, Search, Target, Targets};
use crate::scheduling::{BatchMatches, CHECKS_PER_YIELD, Plan};

#[derive(Clone)]
struct Candidates {
    launches: Arc<[(usize, usize)]>,
    count: usize,
}

struct Pending<'a> {
    item: Prepared<'a>,
    selections: Vec<Selection<'a>>,
    candidates: Candidates,
}

pub(super) struct Assignment<'h, 'p, 'a> {
    pub(super) hosts: NodeIndex<'h>,
    pub(super) targets: Targets<'h, 'a>,
    pub(super) batch: BatchMatches<'p, 'a>,
    pub(super) packer: Packer<'a>,
    pub(super) result: Placement<'a>,
    pub(super) cheaper_than: Option<HourlyPrice>,
}

impl<'a> Assignment<'_, '_, 'a> {
    pub(super) async fn assign(
        mut self,
        items: Vec<(Prepared<'a>, Vec<(usize, Constraint)>)>,
        domains: &Domains<'a>,
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        let mut pending = Vec::new();
        let mut ordinary = Vec::new();
        let mut cached = HashMap::new();
        for (item, rules) in items {
            tokio::task::consume_budget().await;
            let selections = domains.selections(item.pod, &rules);
            if selections.is_empty() {
                ordinary.push(item);
                continue;
            }
            let demand = &item.key.demand;
            let reusable = item.volumes.is_empty() && !demand.constraints.needs_identity(item.spec);
            let keys: Vec<_> = selections
                .iter()
                .map(|s| (s.key, s.rule.is_some()))
                .collect();
            let cache_key = (demand.clone(), keys);
            let candidates = if let Some(choice) = cached.get(&cache_key).filter(|_| reusable) {
                Candidates::clone(choice)
            } else {
                let choice = self.candidates(&item, &selections, domains).await;
                let bytes = size_of_val(&cache_key)
                    + size_of::<Candidates>()
                    + demand.heap_bytes()
                    + size_of_val(cache_key.1.as_slice())
                    + size_of_val(choice.launches.as_ref());
                if reusable && self.batch.stats.reserve(bytes) {
                    cached.insert(cache_key, choice.clone());
                }
                choice
            };
            pending.push(Pending {
                item,
                selections,
                candidates,
            });
        }
        let mut simulations: Vec<_> = domains
            .keys
            .iter()
            .map(|key| key.topology.simulate())
            .collect();
        let mut queue = FirstFail::by_count(&pending, |p| p.candidates.count);
        while let Some(i) = queue.current() {
            tokio::task::consume_budget().await;
            let placed = self
                .attempt(&mut pending[i], domains, &mut simulations)
                .await?;
            queue.finish(placed);
        }
        self.result.deferred += queue.into_pending().len();
        // Unrelated pods have no spread mask. Give constrained replicas first
        // choice of capacity, then use the ordinary placement path.
        for item in ordinary {
            tokio::task::consume_budget().await;
            if let Search::Unplaced = self.targets.place(&item, &mut self.result, |_| true).await {
                if self.cheaper_than.is_some() {
                    self.result.unplaced.push((item.pod, item.key.demand));
                } else {
                    self.packer
                        .pack_one(
                            &mut self.batch,
                            item.pod,
                            item.key.demand,
                            self.targets.anti_affinity,
                        )
                        .await;
                }
            }
        }
        let plan = if let Some(limit) = self.cheaper_than {
            let pods = std::mem::take(&mut self.result.unplaced);
            self.batch
                .pack_cheaper(pods, self.targets.anti_affinity, limit)
                .await
        } else {
            Some(self.packer.plan)
        };
        Ok(plan.map(|plan| (self.result, plan)))
    }

    async fn attempt(
        &mut self,
        pending: &mut Pending<'a>,
        domains: &Domains<'a>,
        simulations: &mut [Simulation<'_>],
    ) -> Result<bool, SnapshotMismatch> {
        let item = &mut pending.item;
        let selections = &pending.selections;
        item.key.allowed.clear();
        for selection in selections {
            if let Some(rule) = &selection.rule {
                let mask = simulations[selection.key].allowed_domains(rule, &selection.matches)?;
                if mask.is_empty() {
                    return Ok(false);
                }
                item.key.allowed.push((selection.key, mask));
            }
        }
        match self
            .targets
            .place(item, &mut self.result, |i| {
                item.key.allowed.iter().all(|(key, mask)| {
                    domains.keys[*key].targets[i].is_some_and(|id| mask.contains(id))
                })
            })
            .await
        {
            Search::Placed(target) => {
                let host = Host::existing(target, &self.hosts);
                domains.record(item.pod, host, selections, simulations)?;
                return Ok(true);
            }
            Search::Deferred => return Ok(true),
            Search::Unplaced => {}
        }
        let pools = self.batch.pools;
        let launches = &pending.candidates.launches;
        let mut choices = launches.iter().copied().filter_map(|(pool, id)| {
            for (key, mask) in &item.key.allowed {
                if !domains.keys[*key].offerings[pool][id].is_some_and(|d| mask.contains(d)) {
                    return None;
                }
            }
            let host = Host::Offering(pools[pool], id);
            let launch = domains.launch(host, selections);
            let mut demand = item.key.demand.clone();
            demand.launch = Some(Arc::new(launch));
            Some(((pool, id), demand))
        });
        let (pool, id) = if self.cheaper_than.is_some() {
            let Some((choice, demand)) = choices.next() else {
                return Ok(false);
            };
            self.result.unplaced.push((item.pod, demand));
            choice
        } else {
            let anti = self.targets.anti_affinity;
            let Ok((choice, _)) = self
                .packer
                .add(&mut self.batch, item.pod, choices, anti)
                .await
            else {
                return Ok(false);
            };
            choice
        };
        let host = Host::Offering(pools[pool], id);
        domains.record(item.pod, host, selections, simulations)?;
        Ok(true)
    }

    async fn candidates(
        &mut self,
        item: &Prepared<'a>,
        selections: &[Selection<'_>],
        domains: &Domains<'_>,
    ) -> Candidates {
        // Count actual combinations only. Reuse the scratch row across offerings.
        let mut seen = HashMap::new();
        let mut row = Vec::with_capacity(selections.len());
        let demand = &item.key.demand;
        let launches = if demand.deferred(item.spec) {
            Vec::new()
        } else {
            self.batch
                .launch_choices(
                    item.pod,
                    item.spec,
                    demand,
                    self.targets.anti_affinity,
                    self.cheaper_than,
                    |pool, id| {
                        if !project(selections, &mut row, |key| {
                            domains.keys[key].offerings[pool][id]
                        }) {
                            return None;
                        }
                        if let Some(&index) = seen.get(&row) {
                            return Some(index);
                        }
                        let next = seen.len();
                        seen.insert(row.clone(), next);
                        Some(next)
                    },
                )
                .await
        };
        for (i, &(name, target)) in self.targets.ordered.iter().enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !project(selections, &mut row, |key| domains.keys[key].targets[i])
                || seen.contains_key(&row)
            {
                continue;
            }
            let free = match target {
                Target::Ready(_) => self.targets.ready.get(name),
                Target::InFlight(_) => self.targets.in_flight.get(name),
            };
            if free.is_some_and(|f| {
                target.check(item, f, self.targets.anti_affinity) == Eligibility::Matched
            }) {
                seen.insert(row.clone(), seen.len());
            }
        }
        Candidates {
            launches: launches.into(),
            count: seen.len(),
        }
    }
}

// A missing label blocks a declared rule, but a pod merely selected by another
// group's rule may still land there without incrementing that group's counts.
fn project(
    selections: &[Selection<'_>],
    row: &mut Vec<Option<DomainId>>,
    value: impl Fn(usize) -> Option<DomainId>,
) -> bool {
    row.clear();
    for selection in selections {
        let domain = value(selection.key);
        if domain.is_none() && selection.rule.is_some() {
            return false;
        }
        row.push(domain);
    }
    true
}
