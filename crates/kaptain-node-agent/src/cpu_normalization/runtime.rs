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

//! CPU quota adjustments for Kubernetes containers on this node.

#[cfg(test)]
mod tests;

use std::error::Error;
use std::path::Path;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use kaptain_api::cpu::{CPU_NORMALIZATION_RATIO, CpuRatio};
use kaptain_api::v1alpha1::common::LABEL_REGISTERED;
use kube::{Api, ResourceExt};
use prost::Message;
use tokio::net::UnixStream;
use tokio::time::{sleep, timeout};

use super::protocol::{
    ContainerAdjustment, ContainerRequest, ContainerUpdate, CreateResponse, LinuxAdjustment,
    LinuxCpu, LinuxResources, LinuxUpdate, UpdateResponse,
};
use super::quota_update_us;
use crate::nri::{self, ContainerEvent};

const RETRY: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Serve CPU quota requests for the local Node until the caller cancels the task.
/// Reload the Node's ratio on each connection attempt.
pub async fn run(nodes: &Api<Node>, name: &str, socket: &Path) {
    loop {
        if let Err(error) = session(nodes, name, socket).await {
            tracing::warn!(node = name, %error, "CPU normalization unavailable, retrying");
        }
        sleep(RETRY).await;
    }
}

async fn session(nodes: &Api<Node>, name: &str, socket: &Path) -> Result<(), Box<dyn Error>> {
    let node = nodes.get_metadata(name).await?;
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
    let socket = timeout(CONNECT_TIMEOUT, UnixStream::connect(socket)).await??;
    tracing::info!(
        node = name,
        ratio = value,
        "Connecting CPU normalization to NRI"
    );
    nri::serve(socket, |event, payload| {
        let result = adjust(&ratio, event, payload);
        if let Err(error) = result {
            tracing::warn!(node = name, error, "Rejected NRI CPU adjustment");
        }
        result
    })
    .await?;
    Ok(())
}

fn adjust(
    ratio: &CpuRatio,
    event: ContainerEvent,
    payload: &[u8],
) -> Result<Vec<u8>, &'static str> {
    let ContainerRequest {
        pod,
        container,
        linux_resources,
    } = ContainerRequest::decode(payload).map_err(|_| "invalid NRI container request")?;
    if pod.uid.is_empty()
        || pod.namespace.is_empty()
        || pod.id.is_empty()
        || pod.id != container.pod_sandbox_id
        || container.id.is_empty()
    {
        return Ok(Vec::new());
    }
    let pending = match event {
        ContainerEvent::Create => container.linux.and_then(|linux| linux.resources),
        ContainerEvent::Update => linux_resources,
    };
    let Some(quota) = pending.and_then(|r| r.cpu).and_then(|cpu| cpu.quota) else {
        return Ok(Vec::new());
    };
    // Even a retry replaces the current quota with the incoming declaration.
    // Compare against that pending value, never the previous container snapshot.
    let Some(target) = quota_update_us(ratio, quota, quota)? else {
        return Ok(Vec::new());
    };
    let resources = LinuxResources {
        cpu: Some(LinuxCpu {
            quota: Some(target),
            period: None,
        }),
    };
    if event == ContainerEvent::Create {
        Ok(CreateResponse {
            adjust: ContainerAdjustment {
                linux: LinuxAdjustment { resources },
            },
        }
        .encode_to_vec())
    } else {
        Ok(UpdateResponse {
            update: vec![ContainerUpdate {
                container_id: container.id,
                linux: LinuxUpdate { resources },
            }],
        }
        .encode_to_vec())
    }
}
