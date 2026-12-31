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
//! Only the snapshot and post-event fields used for cgroup reconciliation.

use prost::Message;

pub(super) const RUNNING: i32 = 3;

#[derive(Message)]
pub(super) struct Snapshot {
    #[prost(message, repeated, tag = "1")]
    pub pods: Vec<PodSandbox>,
    #[prost(message, repeated, tag = "2")]
    pub containers: Vec<Container>,
}

#[derive(Message)]
pub(super) struct StateChange {
    #[prost(int32, tag = "1")]
    pub event: i32,
    #[prost(message, required, tag = "2")]
    pub pod: PodSandbox,
    #[prost(message, required, tag = "3")]
    pub container: Container,
}

#[derive(Message)]
pub(super) struct PodSandbox {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "3")]
    pub uid: String,
    #[prost(string, tag = "4")]
    pub namespace: String,
    #[prost(message, optional, tag = "8")]
    pub linux: Option<LinuxPod>,
}

#[derive(Message)]
pub(super) struct LinuxPod {
    #[prost(string, tag = "3")]
    pub cgroup_parent: String,
}

#[derive(Message)]
pub(super) struct Container {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub pod_sandbox_id: String,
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
