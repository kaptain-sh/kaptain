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

//! Consolidate multiple quiet nodes within one NodePool into fewer or cheaper replacements.

use std::collections::HashMap;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Pod;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;

use super::super::planner::{Plan, Planner, Plans};
use super::super::workload::EvictionLimits;
use super::{Candidate, Controller, Snapshot};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::model::pod::bound;
use crate::model::resources::{RESOURCE_CPU, RESOURCE_MEMORY, Requests, units};
use crate::providers::drift::DriftProvider;

const MAX_MULTI_SOURCES: usize = 8;
const MAX_MULTI_SIMULATIONS: usize = 8;

/// Round-robin cursors for multi-source consolidation across pools and within each pool.
#[derive(Default)]
pub(in crate::controllers::disruption) struct MultiCursors {
    pool: String,
    nodes: HashMap<String, String>,
}

pub(super) async fn plan_multi<'a>(
    planner: &mut Planner<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
    controller: &Controller,
    pools: &'a [Arc<NodePool>],
    snapshot: &Snapshot<'_>,
    eligible: Vec<(&'a NodePool, Candidate<'a>)>,
    pool_slots: &HashMap<&str, usize>,
    limits: Option<&EvictionLimits>,
) -> Result<Plans<'a>, kube::Error> {
    planner.multi_cheaper.nodes.retain(|name, _| {
        pools
            .iter()
            .any(|pool| pool.metadata.name.as_deref() == Some(name.as_str()))
    });

    let mut by_pool: HashMap<&str, (&'a NodePool, Vec<Candidate<'a>>)> = HashMap::new();
    for (pool, candidate) in eligible {
        if controller.activity.quiet_since(candidate.node_name) > candidate.validating_since {
            continue;
        }
        let Some(name) = pool.metadata.name.as_deref() else {
            continue;
        };
        if pool_slots.get(name).copied().unwrap_or(0) < 2 {
            continue;
        }
        by_pool
            .entry(name)
            .or_insert_with(|| (pool, Vec::new()))
            .1
            .push(candidate);
    }
    let mut groups: Vec<_> = by_pool
        .into_iter()
        .filter(|(_, (_, nodes))| nodes.len() >= 2)
        .collect();
    if groups.is_empty() {
        return Ok(Vec::new());
    }
    let pool_cursor = planner.multi_cheaper.pool.as_str();
    groups.sort_unstable_by_key(|&(name, _)| (name <= pool_cursor, name));

    let usage = node_usage(snapshot.pods);
    let mut simulations = 0;
    for (name, (pool, mut nodes)) in groups {
        if simulations >= MAX_MULTI_SIMULATIONS {
            break;
        }
        planner.multi_cheaper.pool = name.into();
        nodes.sort_unstable_by_key(|c| {
            let &(cpu, mem, pods) = usage.get(c.node_name).unwrap_or(&(0, 0, 0));
            (utilization(c, cpu, mem), pods, c.id)
        });
        if let Some(cursor) = planner.multi_cheaper.nodes.get(name)
            && let Some(pos) = nodes.iter().position(|c| c.id == cursor.as_str())
        {
            let shift = (pos + 1) % nodes.len();
            nodes.rotate_left(shift);
        }
        planner
            .multi_cheaper
            .nodes
            .insert(name.into(), nodes[0].id.into());

        let max_k = pool_slots[name].min(nodes.len()).min(MAX_MULTI_SOURCES);
        let mut best = None;
        let (mut lo, mut hi) = (2, max_k);
        while lo <= hi {
            let mid = (lo + hi).div_ceil(2);
            simulations += 1;
            let sources: Vec<_> = nodes[..mid].iter().map(|c| (c.ni, c.node)).collect();
            if let Some(create) = planner
                .simulate(
                    controller,
                    pool,
                    snapshot,
                    DisruptionReason::Cheaper,
                    &sources,
                    limits,
                )
                .await?
            {
                best = Some((mid, create));
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        if let Some((count, create)) = best {
            return Ok(vec![(
                pool,
                Plan {
                    reason: DisruptionReason::Cheaper,
                    remove: nodes[..count].to_vec(),
                    create,
                },
            )]);
        }
    }
    Ok(Vec::new())
}

fn node_usage(pods: &[Arc<Pod>]) -> HashMap<&str, (i64, i64, usize)> {
    let mut usage: HashMap<&str, (i64, i64, usize)> = HashMap::new();
    for pod in pods {
        let Some(node) = bound(pod) else { continue };
        let Some(spec) = &pod.spec else { continue };
        let Ok(requests) = Requests::from_pod(spec) else {
            continue;
        };
        let entry = usage.entry(node).or_default();
        for (key, amount) in requests.iter() {
            if key == RESOURCE_CPU {
                entry.0 = entry.0.saturating_add(amount);
            } else if key == RESOURCE_MEMORY {
                entry.1 = entry.1.saturating_add(amount);
            }
        }
        entry.2 += 1;
    }
    usage
}

fn utilization(candidate: &Candidate<'_>, used_cpu: i64, used_mem: i64) -> u64 {
    let alloc = candidate
        .node
        .status
        .as_ref()
        .and_then(|s| s.allocatable.as_ref());
    let permille = |used: i64, key: &str| {
        let cap = alloc
            .and_then(|a| a.get(key))
            .and_then(|q| units(key, q).ok())
            .filter(|&v| v > 0)?;
        let scaled = u128::try_from(used.max(0)).ok()? * 1000 / u128::try_from(cap).ok()?;
        Some(u64::try_from(scaled).unwrap_or(u64::MAX))
    };
    let cpu = permille(used_cpu, RESOURCE_CPU);
    let mem = permille(used_mem, RESOURCE_MEMORY);
    cpu.into_iter().chain(mem).max().unwrap_or(1000)
}
