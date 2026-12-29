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

//! Compare Kubernetes CPU limits with containerd's existing OCI quotas.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use k8s_openapi::api::core::v1::{Container as PodContainer, Pod};
use k8s_quantity::Quantity;
use kaptain_api::cpu::CpuRatio;
use prost::Message;

use super::protocol::{Container, PodSandbox, SnapshotChunk};
use super::quota::{MAX_QUOTA_US, MIN_QUOTA_US, quota_update_us};

const CONTAINER_RUNNING: i32 = 3;
const CONTAINERD_PREFIX: &str = "containerd://";
const CPU: &str = "cpu";
const MILLICORES_PER_CPU: i64 = 1_000;
const RESIZE_PENDING: &str = "PodResizePending";
const RESIZE_IN_PROGRESS: &str = "PodResizeInProgress";

/// Compare a single NRI v0.11 Synchronize sequence with fresh Pods for this node.
/// Return only changed finite quotas in microseconds, keyed by container ID.
/// Each running container needs a matching Pod status for the current generation.
/// The plan does not read or modify the runtime or establish readiness.
///
/// # Errors
/// Reject incomplete snapshots, ambiguous identity, unsettled resizes and
/// conflicting limits rather than returning a partial plan.
pub fn plan_existing_quotas<'a>(
    node: &str,
    ratio: &CpuRatio,
    pods: &[Pod],
    chunks: impl IntoIterator<Item = &'a [u8]>,
) -> Result<BTreeMap<String, i64>, &'static str> {
    let mut sandboxes = BTreeMap::new();
    let mut containers = BTreeMap::new();
    let mut more = true;
    for payload in chunks {
        if !more {
            return Err("unexpected chunk after final NRI snapshot");
        }
        let chunk = SnapshotChunk::decode(payload).map_err(|_| "invalid NRI snapshot")?;
        more = chunk.more;
        for pod in chunk.pods {
            if pod.id.is_empty() || sandboxes.insert(pod.id.clone(), pod).is_some() {
                return Err("missing or duplicate NRI sandbox ID");
            }
        }
        for container in chunk.containers {
            if container.id.is_empty()
                || containers.insert(container.id.clone(), container).is_some()
            {
                return Err("missing or duplicate NRI container ID");
            }
        }
    }
    if more {
        return Err("incomplete NRI snapshot");
    }

    let mut by_uid = BTreeMap::new();
    for pod in pods {
        if let Some(uid) = &pod.metadata.uid
            && by_uid.insert(uid, pod).is_some()
        {
            return Err("duplicate Kubernetes Pod UID");
        }
    }
    // Pod sandboxes and containers can arrive in different chunks.
    let mut changes = BTreeMap::new();
    for (id, container) in containers {
        if container.state != CONTAINER_RUNNING {
            continue;
        }
        let sandbox = sandboxes
            .get(&container.pod_sandbox_id)
            .ok_or("missing NRI sandbox")?;
        let pod = by_uid.get(&sandbox.uid).ok_or("missing Kubernetes Pod")?;
        let spec = running_container(node, pod, sandbox, &container)
            .ok_or("cannot confirm current Pod and container identity")?;
        if let Some(target) = compare_quota(ratio, spec, container)? {
            changes.insert(id, target);
        }
    }
    Ok(changes)
}

fn compare_quota(
    ratio: &CpuRatio,
    spec: &PodContainer,
    container: Container,
) -> Result<Option<i64>, &'static str> {
    let cpu = container
        .linux
        .and_then(|l| l.resources)
        .and_then(|r| r.cpu);
    let observed = cpu.as_ref().and_then(|c| c.quota);
    let limit = spec
        .resources
        .as_ref()
        .and_then(|r| r.limits.as_ref())
        .and_then(|l| l.get(CPU))
        .map(Quantity::try_from)
        .transpose()
        .map_err(|_| "invalid CPU limit")?
        .filter(|q| *q != Quantity::default());
    let Some(limit) = limit else {
        if matches!(observed, None | Some(-1 | 0)) {
            return Ok(None);
        }
        return Err("finite quota without a declared container CPU limit");
    };
    let Some(current @ MIN_QUOTA_US..=MAX_QUOTA_US) = observed else {
        return Err("missing or invalid finite CPU quota");
    };
    let period_us = cpu.and_then(|c| c.period).ok_or("missing CPU period")?;
    let declared = declared_quota_us(limit, period_us)?;
    quota_update_us(ratio, declared, current)
}

fn running_container<'a>(
    node: &str,
    pod: &'a Pod,
    sandbox: &PodSandbox,
    container: &Container,
) -> Option<&'a PodContainer> {
    if node.is_empty()
        || sandbox.uid.is_empty()
        || sandbox.name.is_empty()
        || sandbox.namespace.is_empty()
        || container.name.is_empty()
    {
        return None;
    }
    let spec = pod.spec.as_ref()?;
    let status = pod.status.as_ref()?;
    if pod.metadata.deletion_timestamp.is_some()
        || pod.metadata.name.as_ref() != Some(&sandbox.name)
        || pod.metadata.namespace.as_ref() != Some(&sandbox.namespace)
        || spec.node_name.as_deref() != Some(node)
        || pod.metadata.generation? <= 0
        || status.observed_generation != pod.metadata.generation
        || status.resize.as_ref().is_some_and(|s| !s.is_empty())
        || status.conditions.iter().flatten().any(|c| {
            matches!(c.type_.as_str(), RESIZE_PENDING | RESIZE_IN_PROGRESS) && c.status != "False"
        })
    {
        return None;
    }
    let mut statuses = status
        .container_statuses
        .iter()
        .flatten()
        .chain(status.init_container_statuses.iter().flatten())
        .filter(|s| s.name == container.name);
    let active = statuses.next()?;
    active.state.as_ref()?.running.as_ref()?;
    let runtime_id = active
        .container_id
        .as_deref()?
        .strip_prefix(CONTAINERD_PREFIX)?;
    if statuses.next().is_some() || runtime_id != container.id {
        return None;
    }
    let mut declarations = spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten())
        .filter(|c| c.name == container.name);
    let declared = declarations.next()?;
    declarations.next().is_none().then_some(declared)
}

// Match kubelet's MilliValue and MilliCPUToQuota before applying the Node ratio.
fn declared_quota_us(limit: Quantity, period_us: u64) -> Result<i64, &'static str> {
    let milli = BigDecimal::from(limit) * MILLICORES_PER_CPU;
    if !(1_000..=1_000_000).contains(&period_us) || milli <= 0 || milli > i64::MAX {
        return Err("invalid CPU limit or period");
    }
    let milli = milli
        .with_scale_round(0, RoundingMode::Up)
        .to_i64()
        .ok_or("CPU limit overflow")?;
    let quota = milli
        .checked_mul(period_us as i64)
        .ok_or("CPU quota overflow")?
        / MILLICORES_PER_CPU;
    Ok(quota.max(MIN_QUOTA_US))
}
