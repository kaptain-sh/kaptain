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

//! CPU fields of containerd/nri v0.11 pkg/api/api.proto (nri.pkg.api.v1alpha1).
//! Decode only the inputs we use and send sparse adjustments. NRI merges them
//! with the pending resources, so we never echo unrelated fields or claim ownership.

use prost::Message;

#[derive(Message)]
pub(super) struct SnapshotChunk {
    #[prost(message, repeated, tag = "1")]
    pub pods: Vec<PodSandbox>,
    #[prost(message, repeated, tag = "2")]
    pub containers: Vec<Container>,
    #[prost(bool, tag = "3")]
    pub more: bool,
}

// CreateContainer and UpdateContainer share the first two fields.
// Only UpdateContainer supplies the new Linux resources in field 3.
#[derive(Message)]
pub(super) struct ContainerRequest {
    #[prost(message, required, tag = "1")]
    pub pod: PodSandbox,
    #[prost(message, required, tag = "2")]
    pub container: Container,
    #[prost(message, optional, tag = "3")]
    pub linux_resources: Option<LinuxResources>,
}

#[derive(Message)]
pub(super) struct PodSandbox {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub uid: String,
    #[prost(string, tag = "4")]
    pub namespace: String,
}

#[derive(Message)]
pub(super) struct Container {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub pod_sandbox_id: String,
    #[prost(string, tag = "3")]
    pub name: String,
    #[prost(int32, tag = "4")]
    pub state: i32,
    #[prost(message, optional, tag = "11")]
    pub linux: Option<LinuxContainer>,
}

#[derive(Message)]
pub(super) struct LinuxContainer {
    #[prost(message, optional, tag = "3")]
    pub resources: Option<LinuxResources>,
}

#[derive(Message)]
pub(super) struct LinuxResources {
    #[prost(message, optional, tag = "2")]
    pub cpu: Option<LinuxCpu>,
}

#[derive(Message)]
pub(super) struct LinuxCpu {
    // NRI OptionalInt64 uses the protobuf Int64Value wire format.
    #[prost(message, optional, tag = "2")]
    pub quota: Option<i64>,
    #[prost(message, optional, tag = "3")]
    pub period: Option<u64>,
}

#[derive(Message)]
pub(super) struct CreateResponse {
    #[prost(message, required, tag = "1")]
    pub adjust: ContainerAdjustment,
}

#[derive(Message)]
pub(super) struct ContainerAdjustment {
    #[prost(message, required, tag = "6")]
    pub linux: LinuxAdjustment,
}

#[derive(Message)]
pub(super) struct LinuxAdjustment {
    #[prost(message, required, tag = "2")]
    pub resources: LinuxResources,
}

#[derive(Message)]
pub(super) struct UpdateResponse {
    #[prost(message, repeated, tag = "1")]
    pub update: Vec<ContainerUpdate>,
}

#[derive(Message)]
pub(super) struct ContainerUpdate {
    #[prost(string, tag = "1")]
    pub container_id: String,
    #[prost(message, required, tag = "2")]
    pub linux: LinuxUpdate,
}

#[derive(Message)]
pub(super) struct LinuxUpdate {
    #[prost(message, required, tag = "1")]
    pub resources: LinuxResources,
}
