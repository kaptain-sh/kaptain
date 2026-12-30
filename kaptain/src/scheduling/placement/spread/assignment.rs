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

use k8s_openapi::api::core::v1::Pod;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::{DomainId, FirstFail, SnapshotMismatch};

use super::domains::{Domains, Host, Rules, Selection};
use crate::model::Eligibility;
use crate::model::instance_type::HourlyPrice;
use crate::scheduling::packing::Packer;
use crate::scheduling::placement::{
    Allowed, Placement, PodHosts, Prepared, Search, Target, Targets,
};
use crate::scheduling::{BatchMatches, CHECKS_PER_YIELD, Plan};

#[derive(Clone, Default)]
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
    pub(super) targets: Targets<'h, 'a>,
    pub(super) batch: BatchMatches<'p, 'a>,
    pub(super) packer: Packer<'a>,
    pub(super) result: Placement<'a>,
    pub(super) cheaper_than: Option<HourlyPrice>,
}

impl<'a> Assignment<'_, '_, 'a> {
    pub(super) async fn assign<'p>(
        mut self,
        items: Vec<(Prepared<'a>, Rules)>,
        domains: &mut Domains<'a>,
        residents: impl Iterator<Item = (&'p Pod, Option<&'p NodeInstance>)> + Clone,
        hosts: &PodHosts<'_>,
        reserved: usize,
    ) -> Result<Option<(Placement<'a>, Plan<'a>)>, SnapshotMismatch> {
        domains.count(residents.clone(), hosts).await?;
        let mut pending = Vec::new();
        let mut ordinary = Vec::new();
        for (i, (item, rules)) in items.into_iter().enumerate() {
            tokio::task::consume_budget().await;
            let selections = domains.selections(item.pod, &rules)?;
            if selections.iter().any(|s| domains.keys[s.key].unresolved(s)) {
                if i < reserved {
                    return Ok(None);
                }
                self.result.deferred += 1;
                continue;
            }
            if i >= reserved && selections.is_empty() {
                ordinary.push(item);
                continue;
            }
            pending.push(Pending {
                item,
                selections,
                candidates: Candidates::default(),
            });
        }
        let mut retry = Some(Placement {
            deferred: self.result.deferred,
            invalid_requests: self.result.invalid_requests,
            ..Default::default()
        });
        if self.cheaper_than.is_none() && domains.keys.iter().any(|k| !k.fixed()) {
            self.targets.checkpoint = Some(HashMap::new());
        }
        loop {
            // Replay earlier drains against Ready capacity before considering any new launch.
            let (earlier, current) = pending.split_at_mut(reserved);
            for pod in earlier {
                tokio::task::consume_budget().await;
                if !self.attempt(pod, domains, true).await? {
                    return Ok(None);
                }
                pod.item.key.allowed.clear();
            }
            self.prepare_candidates(current, domains).await?;
            self.place(current, &ordinary, domains).await?;
            let pools = self.batch.pools;
            if let Some(limit) = self.cheaper_than {
                let pods = std::mem::take(&mut self.result.unplaced);
                let anti = self.targets.anti_affinity;
                let plan = self
                    .batch
                    .pack_cheaper_checked(pods, anti, limit, |plan, moves| {
                        domains
                            .validate(pools, plan, Some(moves))
                            .map(|c| c.is_empty())
                    })
                    .await?;
                return Ok(plan.map(|plan| (self.result, plan)));
            }
            let conflicts = domains.validate(pools, &mut self.packer.plan, None)?;
            if conflicts.is_empty() {
                return Ok(Some((self.result, self.packer.plan)));
            }
            self.targets.restore();
            let Some(initial) = retry.take() else {
                return Ok(None);
            };
            // A late domain can lower the minimum. Replay once using the number
            // of eligible domains actually opened by each affected group.
            for selection in pending.iter_mut().flat_map(|p| &mut p.selections) {
                if let Some(rule) = &mut selection.rule
                    && let Some(&count) = conflicts.get(&rule.group)
                {
                    rule.min_domains = rule.min_domains.max(count);
                }
            }
            domains.reset()?;
            domains.count(residents.clone(), hosts).await?;
            self.packer = Packer::new(pools);
            self.result = initial;
        }
    }

    // Resident and reserved anti-affinity exclusions cannot reopen within a pass.
    // Spread skew can change on every placement, so only apply it in attempt().
    async fn prepare_candidates(
        &mut self,
        pending: &mut [Pending<'a>],
        domains: &Domains<'_>,
    ) -> Result<(), SnapshotMismatch> {
        let mut cached = HashMap::new();
        for pod in pending {
            tokio::task::consume_budget().await;
            let item = &mut pod.item;
            for s in &pod.selections {
                item.key.allowed.push(domains.keys[s.key].projection(s)?);
            }
            let reusable = item.reusable();
            if let Some(choice) = cached.get(&item.key).filter(|_| reusable) {
                pod.candidates = Candidates::clone(choice);
            } else {
                pod.candidates = self.candidates(item, domains).await;
                let bytes = size_of_val(&item.key)
                    + size_of::<Candidates>()
                    + item.key.heap_bytes()
                    + size_of_val(pod.candidates.launches.as_ref());
                if reusable && self.batch.stats.reserve(bytes) {
                    cached.insert(item.key.clone(), pod.candidates.clone());
                }
            }
            // The cursor key is rebuilt at placement. Do not retain a bitmap per pod.
            item.key.allowed.clear();
        }
        Ok(())
    }

    async fn place(
        &mut self,
        pending: &mut [Pending<'a>],
        ordinary: &[Prepared<'a>],
        domains: &mut Domains<'a>,
    ) -> Result<(), SnapshotMismatch> {
        let mut queue = FirstFail::by_count(pending, |p| p.candidates.count);
        while let Some(i) = queue.current() {
            tokio::task::consume_budget().await;
            let pod = &mut pending[i];
            let placed = self.attempt(pod, domains, false).await?;
            pod.item.key.allowed.clear();
            queue.finish(placed);
        }
        self.result.deferred += queue.into_pending().len();
        // Unrelated pods have no spread mask. Give constrained replicas first
        // choice of capacity, then use the ordinary placement path.
        for item in ordinary {
            tokio::task::consume_budget().await;
            if let Search::Unplaced = self
                .targets
                .place(item, &mut self.result, |_, _| true)
                .await
            {
                if self.cheaper_than.is_some() {
                    self.result
                        .unplaced
                        .push((item.pod, item.key.demand.clone()));
                } else {
                    self.packer
                        .pack_one(
                            &mut self.batch,
                            item.pod,
                            item.key.demand.clone(),
                            self.targets.anti_affinity,
                        )
                        .await;
                }
            }
        }
        Ok(())
    }

    async fn attempt(
        &mut self,
        pending: &mut Pending<'a>,
        domains: &mut Domains<'a>,
        ready_only: bool,
    ) -> Result<bool, SnapshotMismatch> {
        let item = &mut pending.item;
        let selections = &pending.selections;
        let replacement = self.cheaper_than.is_some();
        for selection in selections {
            if !domains.keys[selection.key].filters(selection, &mut item.key.allowed)? {
                return Ok(false);
            }
        }
        let allowed = &item.key.allowed;
        match self
            .targets
            .place(item, &mut self.result, |i, target| {
                if ready_only && !matches!(target, Target::Ready(_)) {
                    return false;
                }
                allowed.iter().all(|a| {
                    let domain = domains.keys[a.key].targets[i];
                    // A missing label on a registered node defines no common domain.
                    // A launching instance can still acquire a conflicting label.
                    if domain.is_none() && matches!(target.registered(), Target::InFlight(..)) {
                        return false;
                    }
                    a.permits(domain)
                })
            })
            .await
        {
            Search::Placed(target) => {
                let host = Host::Existing(target.registered());
                domains.record(item.pod, host, None, selections)?;
                return Ok(true);
            }
            Search::Deferred => return Ok(!ready_only),
            Search::Unplaced if ready_only => return Ok(false),
            Search::Unplaced => {}
        }
        let pools = self.batch.pools;
        let launches = &pending.candidates.launches;
        let mut choices = launches.iter().copied().filter_map(|(pool, id)| {
            for a in allowed {
                let key = &domains.keys[a.key];
                if key.fixed() && !a.permits(key.offerings[pool][id]) {
                    return None;
                }
            }
            let host = Host::Offering(pools[pool], id);
            let launch = domains.launch(host, selections, replacement, domains.profile(pool, id));
            let mut demand = item.key.demand.clone();
            demand.launch = Some(Arc::new(launch));
            Some(((pool, id), demand))
        });
        let ((pool, id), plan) = if replacement {
            let Some((choice, demand)) = choices.next() else {
                return Ok(false);
            };
            self.result.unplaced.push((item.pod, demand));
            (choice, None)
        } else {
            let reuse = allowed.iter().all(|a| {
                domains.keys[a.key].fixed() || a.mask.as_ref().is_none_or(|mask| !mask.is_empty())
            });
            let eligible =
                reuse.then_some(|i| allowed.iter().all(|a| domains.keys[a.key].permits(a, i)));
            let anti = self.targets.anti_affinity;
            let Ok((choice, index)) = self
                .packer
                .add(&mut self.batch, item.pod, choices, anti, eligible)
                .await
            else {
                return Ok(false);
            };
            (choice, Some(index))
        };
        let host = Host::Offering(pools[pool], id);
        if let Some(i) = plan {
            domains.reserve(i, pool, id)?;
        }
        domains.record(item.pod, host, plan, selections)?;
        Ok(true)
    }

    async fn candidates(&mut self, item: &Prepared<'a>, domains: &Domains<'_>) -> Candidates {
        let selections = &item.key.allowed;
        // Count actual combinations only. Reuse the scratch row across offerings.
        let mut seen = HashMap::new();
        let mut row = (Vec::with_capacity(selections.len()), None);
        let fixed = selections.iter().filter(|s| domains.keys[s.key].fixed());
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
                        if !project(fixed.clone(), &mut row.0, |k| {
                            domains.keys[k].offerings[pool][id]
                        }) {
                            return None;
                        }
                        row.1 = domains.profile(pool, id);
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
        row.1 = None;
        for (i, &(name, target)) in self.targets.ordered.iter().enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !project(selections.iter(), &mut row.0, |k| {
                domains.keys[k].targets[i]
            }) || seen.contains_key(&row)
            {
                continue;
            }
            let free = match target {
                Target::Ready(_) => self.targets.ready.get(name),
                Target::InFlight(..) => self.targets.in_flight.get(name),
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
fn project<'s>(
    selections: impl Iterator<Item = &'s Allowed>,
    row: &mut Vec<Option<DomainId>>,
    value: impl Fn(usize) -> Option<DomainId>,
) -> bool {
    row.clear();
    for selection in selections {
        let domain = value(selection.key);
        if !selection.permits(domain) {
            return false;
        }
        row.push(domain);
    }
    true
}
