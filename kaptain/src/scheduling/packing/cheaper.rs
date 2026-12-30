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

//! Compare one replacement node against splitting the same pods across two under a cost ceiling.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::Pod;
use kaptain_packing::{DEFAULT_BEAM_WIDTH, Quote, candidates};

use super::quota::{Options, Quota};
use super::{Plan, PlannedNode};
use crate::model::instance_type::HourlyPrice;
use crate::model::resources::{RESOURCE_CPU, RESOURCE_MEMORY, Requests};
use crate::scheduling::batch::offering_fit;
use crate::scheduling::{AntiAffinity, BatchMatches, Demand, Eligibility, PoolView};

#[derive(Clone)]
struct PoolChoice {
    pool: usize,
    ids: BitSet,
    min_price: HourlyPrice,
}

#[derive(Clone)]
struct NodeState<'a> {
    requests: Requests<'a>,
    pools: Vec<PoolChoice>,
}

#[derive(Clone, Copy)]
struct Item {
    group: usize,
    pod: usize,
    offerings: usize,
    cpu: i64,
    memory: i64,
}

impl PartialEq for Item {
    fn eq(&self, other: &Self) -> bool {
        self.group == other.group
    }
}

impl Eq for Item {}

impl<'a> BatchMatches<'_, 'a> {
    /// Plan one or two replacement nodes whose combined price stays strictly below `max_cost`.
    pub(crate) async fn pack_cheaper(
        &mut self,
        pods: Vec<(&'a Pod, Demand<'a>)>,
        anti_affinity: &AntiAffinity,
        max_cost: HourlyPrice,
    ) -> Option<Plan<'a>> {
        let Ok(plan) = self
            .pack_cheaper_checked::<Infallible>(pods, anti_affinity, max_cost, |_, _| Ok(true))
            .await;
        plan
    }

    pub(in crate::scheduling) async fn pack_cheaper_checked<E>(
        &mut self,
        pods: Vec<(&'a Pod, Demand<'a>)>,
        anti_affinity: &AntiAffinity,
        max_cost: HourlyPrice,
        mut accept: impl FnMut(
            &mut Plan<'a>,
            &mut dyn Iterator<Item = (&Demand<'a>, usize)>,
        ) -> Result<bool, E>,
    ) -> Result<Option<Plan<'a>>, E> {
        if pods.is_empty() {
            return Ok(Some(Plan::default()));
        }
        if max_cost.0 == 0 {
            return Ok(None);
        }
        let Some((states, mut items)) = self
            .prepare_cheaper_groups(&pods, anti_affinity, max_cost)
            .await
        else {
            return Ok(None);
        };
        items.sort_unstable_by_key(|item| {
            (
                item.offerings,
                Reverse(item.cpu),
                Reverse(item.memory),
                item.group,
                item.pod,
            )
        });

        let pools = self.pools;
        let can_split = pools.iter().map(|p| u64::from(p.budget.nodes)).sum::<u64>() >= 2;
        let width = if can_split { DEFAULT_BEAM_WIDTH } else { 0 };
        let add = |node: Option<&NodeState<'a>>, item: &Item| {
            extend_node(pools, node, &states[item.group], max_cost)
        };
        for packed in candidates(&items, width, add) {
            tokio::task::consume_budget().await;
            if packed.micro_usd_per_hour >= max_cost.0 {
                break;
            }
            let Some(mut plan) = finalize(pools, &items, &pods, &packed, max_cost).await else {
                continue;
            };
            let mut placements = items
                .iter()
                .zip(&packed.assignment)
                .map(|(item, &index)| (&pods[item.pod].1, index));
            if accept(&mut plan, &mut placements)? {
                return Ok(Some(plan));
            }
        }
        Ok(None)
    }

    async fn prepare_cheaper_groups(
        &mut self,
        pods: &[(&'a Pod, Demand<'a>)],
        anti_affinity: &AntiAffinity,
        max_cost: HourlyPrice,
    ) -> Option<(Vec<NodeState<'a>>, Vec<Item>)> {
        let mut by_key: HashMap<&Demand<'a>, Item> = HashMap::new();
        let mut states = Vec::new();
        let mut items = Vec::with_capacity(pods.len());

        for (pod_idx, (pod, demand)) in pods.iter().enumerate() {
            tokio::task::consume_budget().await;
            let spec = pod.spec.as_ref().filter(|spec| !demand.deferred(spec))?;
            let cacheable = !demand.constraints.needs_identity(spec);
            if cacheable && let Some(&cached) = by_key.get(demand) {
                items.push(Item {
                    pod: pod_idx,
                    ..cached
                });
                continue;
            }
            let matched = self.match_group(pod, spec, demand, anti_affinity).await;
            if matched.deferred {
                return None;
            }
            let choices = priced_choices(self.pools, &matched.choices, max_cost);
            if choices.is_empty() {
                return None;
            }
            let (mut cpu, mut memory) = (0, 0);
            for (key, units) in demand.requests.iter() {
                match key {
                    RESOURCE_CPU => cpu = units,
                    RESOURCE_MEMORY => memory = units,
                    _ => {}
                }
            }
            let item = Item {
                group: states.len(),
                pod: pod_idx,
                offerings: choices.iter().map(|c| c.ids.len()).sum(),
                cpu,
                memory,
            };
            states.push(NodeState {
                requests: demand.requests.clone(),
                pools: choices,
            });
            if cacheable {
                by_key.insert(demand, item);
            }
            items.push(item);
        }
        Some((states, items))
    }
}

fn priced_choices(
    pools: &[PoolView<'_>],
    choices: &[(usize, Arc<Options>)],
    max_cost: HourlyPrice,
) -> Vec<PoolChoice> {
    choices
        .iter()
        .filter_map(|&(pool_idx, ref options)| {
            let pool = pools[pool_idx];
            if pool.budget.nodes == 0 {
                return None;
            }
            let mut ids = BitSet::new();
            let mut min_price: Option<HourlyPrice> = None;
            for id in options.ids.iter() {
                let (machine, offering) = pool.offering(id);
                if let Some(price) = offering.price.filter(|&p| p < max_cost)
                    && pool.budget.allows(&machine.capacity)
                {
                    ids.insert(id);
                    min_price = Some(min_price.map_or(price, |old| old.min(price)));
                }
            }
            min_price.map(|min_price| PoolChoice {
                pool: pool_idx,
                ids,
                min_price,
            })
        })
        .collect()
}

fn extend_node<'a>(
    pools: &[PoolView<'_>],
    node: Option<&NodeState<'a>>,
    pod: &NodeState<'a>,
    max_cost: HourlyPrice,
) -> Option<Quote<NodeState<'a>>> {
    let Some(current) = node else {
        let min_price = pod.pools.iter().map(|c| c.min_price).min()?;
        return Some(Quote {
            state: pod.clone(),
            micro_usd_per_hour: min_price.0,
        });
    };
    let requests = current.requests.combined(&pod.requests)?;
    let mut next_pools = Vec::new();
    let mut best_price: Option<HourlyPrice> = None;
    for left in &current.pools {
        let Some(right) = pod.pools.iter().find(|c| c.pool == left.pool) else {
            continue;
        };
        if left.ids.is_disjoint(&right.ids) {
            continue;
        }
        let mut shared = left.ids.clone();
        shared.intersect_with(&right.ids);
        let (ids, Some(min_price)) = filter_fit(pools[left.pool], &shared, &requests) else {
            continue;
        };
        if min_price >= max_cost {
            continue;
        }
        best_price = Some(best_price.map_or(min_price, |old| old.min(min_price)));
        next_pools.push(PoolChoice {
            pool: left.pool,
            ids,
            min_price,
        });
    }
    let best_price = best_price?;
    Some(Quote {
        state: NodeState {
            requests,
            pools: next_pools,
        },
        micro_usd_per_hour: best_price.0,
    })
}

fn filter_fit(
    pool: PoolView<'_>,
    ids: &BitSet,
    requests: &Requests<'_>,
) -> (BitSet, Option<HourlyPrice>) {
    let mut kept = BitSet::new();
    let mut min_price: Option<HourlyPrice> = None;
    let mut previous = None;
    let mut matched = false;
    for id in ids.iter() {
        let key = (
            pool.indices[id].0,
            pool.overhead.and_then(|o| o.profile(id)),
        );
        if previous != Some(key) {
            matched = offering_fit(pool, id, requests) == Eligibility::Matched;
            previous = Some(key);
        }
        if matched && let Some(price) = pool.offering(id).1.price {
            kept.insert(id);
            min_price = Some(min_price.map_or(price, |old| old.min(price)));
        }
    }
    (kept, min_price)
}

async fn finalize<'a>(
    pools: &[PoolView<'_>],
    items: &[Item],
    pods: &[(&'a Pod, Demand<'a>)],
    packed: &kaptain_packing::Plan<NodeState<'a>>,
    max_cost: HourlyPrice,
) -> Option<Plan<'a>> {
    let mut grouped = vec![Vec::new(); packed.nodes.len()];
    for (item, &node_idx) in items.iter().zip(&packed.assignment) {
        grouped[node_idx].push(pods[item.pod].0);
    }
    let nodes = match packed.nodes.as_slice() {
        [single] => {
            let best = single.state.pools.iter().min_by_key(|c| {
                let pool = pools[c.pool].pool;
                (
                    c.min_price,
                    Reverse(pool.spec.priority),
                    pool.metadata.name.as_deref(),
                )
            })?;
            // Spot prices vary by zone; zone-coupled projection keeps every combination within budget.
            let options = Arc::new(Options::new(pools[best.pool], best.ids.clone(), true));
            vec![PlannedNode {
                pool: best.pool,
                pods: grouped.remove(0),
                requests: single.state.requests.clone(),
                options,
            }]
        }
        [first, second] => {
            let second_pods = grouped.pop()?;
            let first_pods = grouped.pop()?;
            finalize_pair(
                pools,
                (&first.state, first_pods),
                (&second.state, second_pods),
                max_cost,
            )
            .await?
        }
        _ => return None,
    };
    Some(Plan {
        nodes,
        deferred: 0,
        rejected: 0,
    })
}

async fn finalize_pair<'a>(
    pools: &[PoolView<'_>],
    first: (&NodeState<'a>, Vec<&'a Pod>),
    second: (&NodeState<'a>, Vec<&'a Pod>),
    max_cost: HourlyPrice,
) -> Option<Vec<PlannedNode<'a>>> {
    let mut pairs = Vec::with_capacity(first.0.pools.len() * second.0.pools.len());
    for c0 in &first.0.pools {
        for c1 in &second.0.pools {
            if let Some(total) = c0.min_price.0.checked_add(c1.min_price.0)
                && total < max_cost.0
            {
                pairs.push((total, c0, c1));
            }
        }
    }
    pairs.sort_unstable_by_key(|(total, c0, c1)| {
        let p0 = pools[c0.pool].pool;
        let p1 = pools[c1.pool].pool;
        (
            *total,
            Reverse(p0.spec.priority.saturating_add(p1.spec.priority)),
            p0.metadata.name.as_deref(),
            p1.metadata.name.as_deref(),
        )
    });

    for (total, c0, c1) in pairs {
        let slack = max_cost.0 - total - 1;
        let opt0 = capped_options(
            pools[c0.pool],
            &c0.ids,
            HourlyPrice(c0.min_price.0 + slack / 2),
        );
        let opt1 = capped_options(
            pools[c1.pool],
            &c1.ids,
            HourlyPrice(c1.min_price.0 + (slack - slack / 2)),
        );
        if c0.pool == c1.pool {
            if let Some(nodes) =
                reserve_same_pool(pools[c0.pool], c0.pool, &first, &second, opt0, opt1).await
            {
                return Some(nodes);
            }
            continue;
        }
        return Some(vec![
            PlannedNode {
                pool: c0.pool,
                pods: first.1,
                requests: first.0.requests.clone(),
                options: opt0,
            },
            PlannedNode {
                pool: c1.pool,
                pods: second.1,
                requests: second.0.requests.clone(),
                options: opt1,
            },
        ]);
    }
    None
}

// Zone-coupled projection guarantees every (type, zone, capacity) combination stays <= cap.
fn capped_options(pool: PoolView<'_>, ids: &BitSet, cap: HourlyPrice) -> Arc<Options> {
    let kept = ids
        .iter()
        .filter(|&id| pool.offering(id).1.price.is_some_and(|p| p <= cap))
        .collect();
    Arc::new(Options::new(pool, kept, true))
}

async fn reserve_same_pool<'a>(
    pool: PoolView<'_>,
    pool_idx: usize,
    first: &(&NodeState<'a>, Vec<&'a Pod>),
    second: &(&NodeState<'a>, Vec<&'a Pod>),
    opt0: Arc<Options>,
    opt1: Arc<Options>,
) -> Option<Vec<PlannedNode<'a>>> {
    if pool.budget.nodes < 2 {
        return None;
    }
    let mut quota = Quota::new(pool.budget);
    let fit0 = quota.fit(pool, &opt0)?;
    let mut nodes = Vec::with_capacity(2);
    quota.open(pool, &mut nodes, &fit0).await;
    nodes.push(PlannedNode {
        pool: pool_idx,
        pods: first.1.clone(),
        requests: first.0.requests.clone(),
        options: fit0,
    });
    let fit1 = quota.fit(pool, &opt1)?;
    quota.open(pool, &mut nodes, &fit1).await;
    nodes.push(PlannedNode {
        pool: pool_idx,
        pods: second.1.clone(),
        requests: second.0.requests.clone(),
        options: fit1,
    });
    Some(nodes)
}
