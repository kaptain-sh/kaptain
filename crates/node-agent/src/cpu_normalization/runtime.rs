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

//! Observe committed OCI quotas without changing what CRI reports to kubelet.

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::error::Error;
use std::io;
use std::path::Path;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::core::v1alpha1::common::LABEL_REGISTERED;
use kaptain_api::cpu::{CPU_NORMALIZATION_RATIO, CpuRatio};
use kube::{Api, ResourceExt};
use prost::Message;
use tokio::net::UnixStream;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use super::cgroup::{self, Quota};
use super::protocol::{RUNNING, Snapshot, StateChange};
use super::readiness;
use crate::nri;

const RECHECK_MS: [u64; 5] = [60, 180, 650, 1500, 3000];
const RETRY: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Reconcile CPU quotas for the local Node until the caller cancels the task.
/// Reload the Node's ratio on each connection attempt.
pub async fn run(nodes: &Api<Node>, name: &str, socket: &Path) {
    run_with_readiness(nodes, name, socket, "").await;
}

/// Additionally report bootstrap readiness when running in the agent DaemonSet.
pub async fn run_with_readiness(nodes: &Api<Node>, name: &str, socket: &Path, baseline: &str) {
    loop {
        if let Err(error) = session(nodes, name, socket, baseline).await {
            tracing::warn!(node = name, %error, "CPU normalization unavailable, retrying");
        }
        sleep(RETRY).await;
    }
}

async fn session(
    nodes: &Api<Node>,
    name: &str,
    socket: &Path,
    baseline: &str,
) -> Result<(), Box<dyn Error>> {
    let node = nodes.get(name).await?;
    if node.metadata.name.as_deref() != Some(name)
        || node.metadata.deletion_timestamp.is_some()
        || node.labels().get(LABEL_REGISTERED).map(String::as_str) != Some("true")
    {
        return Ok(());
    }
    let Some(value) = node.annotations().get(CPU_NORMALIZATION_RATIO) else {
        return Ok(());
    };
    let ratio = value.parse::<CpuRatio>()?;
    let root = Path::new(cgroup::ROOT);
    cgroup::check_mount(root)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", root.display())))?;
    let socket = timeout(CONNECT_TIMEOUT, UnixStream::connect(socket)).await??;
    tracing::info!(
        node = name,
        ratio = value,
        "Connecting CPU normalization to NRI"
    );
    let report = readiness::report(&node, baseline, value);
    drop(node);
    let mut snapshot = Snapshot::default();
    let mut retries = Retries::default();
    let ratio = &ratio;
    nri::observe(
        socket,
        |chunk, more| {
            snapshot.merge(chunk)?;
            if !more {
                reconcile_snapshot(std::mem::take(&mut snapshot), ratio, root)?;
            }
            Ok(())
        },
        move |payload| {
            let change = StateChange::decode(payload).map_err(|_| "invalid NRI state change")?;
            if matches!(change.event, nri::POST_START | nri::POST_UPDATE) {
                retries.schedule(change, ratio, root);
            }
            Ok(())
        },
        |stop| readiness::publish(nodes, name, report, stop),
    )
    .await?;
    Ok(())
}

// Pods and their containers may arrive in different chunks. Reconcile running
// containers before reporting readiness, including after a runtime reconnect.
fn reconcile_snapshot(snapshot: Snapshot, ratio: &CpuRatio, root: &Path) -> io::Result<()> {
    let pods: HashMap<_, _> = snapshot.pods.iter().map(|p| (&p.id, p)).collect();
    for container in snapshot.containers {
        if container.state != RUNNING {
            continue;
        }
        let Some(pod) = pods.get(&container.pod_sandbox_id) else {
            continue;
        };
        if let Some(quota) = Quota::new(root, pod, &container, ratio) {
            quota.apply()?;
        }
    }
    Ok(())
}

// One outstanding check per container. A new event (even an unlimited one)
// invalidates all retries for the previous resource configuration.
#[derive(Default)]
struct Retries(HashMap<String, JoinHandle<()>>);

impl Retries {
    fn schedule(&mut self, change: StateChange, ratio: &CpuRatio, root: &Path) {
        let container = change.container;
        if let Some(old) = self.0.remove(&container.id) {
            old.abort();
        }
        let Some(quota) = Quota::new(root, &change.pod, &container, ratio) else {
            return;
        };
        self.0.retain(|_, task| !task.is_finished());
        self.0.insert(container.id, tokio::spawn(reconcile(quota)));
    }
}

// Kubelet may rewrite the Pod quota after the runtime reports success.
async fn reconcile(quota: Quota) {
    for delay in std::iter::once(0).chain(RECHECK_MS) {
        if delay > 0 {
            sleep(Duration::from_millis(delay)).await;
        }
        if let Err(error) = quota.apply()
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(%error, path = %quota.leaf.display(), "Cannot normalize CPU quota");
            break;
        }
    }
}

impl Drop for Retries {
    fn drop(&mut self) {
        for task in self.0.values() {
            task.abort();
        }
    }
}
