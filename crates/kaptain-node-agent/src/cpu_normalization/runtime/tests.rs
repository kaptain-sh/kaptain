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

use std::convert::Infallible;
use std::io;

use http::Response;
use kube::Client;
use kube::client::Body;
use serde_json::json;

use super::*;
use crate::cpu_normalization::protocol::{Container, LinuxContainer, PodSandbox};

fn resources(quota: i64) -> LinuxResources {
    LinuxResources {
        cpu: Some(LinuxCpu {
            quota: Some(quota),
            period: None,
        }),
    }
}

fn container(current: i64, pending: Option<i64>) -> ContainerRequest {
    ContainerRequest {
        pod: PodSandbox {
            id: "sandbox".into(),
            name: "pod".into(),
            namespace: "default".into(),
            uid: "uid".into(),
        },
        container: Container {
            id: "app".into(),
            name: "app".into(),
            state: 0,
            pod_sandbox_id: "sandbox".into(),
            linux: Some(LinuxContainer {
                resources: Some(resources(current)),
            }),
        },
        linux_resources: pending.map(resources),
    }
}

fn call(
    ratio: &CpuRatio,
    event: ContainerEvent,
    req: ContainerRequest,
) -> Result<Vec<u8>, &'static str> {
    adjust(ratio, event, &req.encode_to_vec())
}

#[test]
fn create_scales_the_pending_spec_and_update_replaces_it_from_the_new_request() {
    for (ratio, target, resized) in [("1.25", 80_000, 20_000), ("0.8", 125_000, 31_250)] {
        let ratio = ratio.parse().unwrap();
        let create = call(&ratio, ContainerEvent::Create, container(100_000, None)).unwrap();
        let adjust = CreateResponse::decode(&*create).unwrap().adjust;
        assert_eq!(adjust.linux.resources.cpu.unwrap().quota, Some(target));
        // On a retry the runtime still intends to apply the unscaled 25000.
        for previous in [target, resized] {
            let reply = call(
                &ratio,
                ContainerEvent::Update,
                container(previous, Some(25_000)),
            )
            .unwrap();
            let changes = UpdateResponse::decode(&*reply).unwrap().update;
            assert_eq!(changes.len(), 1);
            assert_eq!(changes[0].container_id, "app");
            assert_eq!(
                changes[0].linux.resources.cpu.as_ref().unwrap().quota,
                Some(resized)
            );
        }
    }
}

#[test]
fn no_patch_preserves_unlimited_updates_and_missing_quota() {
    let ratio = "1.25".parse().unwrap();
    for quota in [None, Some(-1), Some(0), Some(1000)] {
        assert!(
            call(&ratio, ContainerEvent::Update, container(80_000, quota))
                .unwrap()
                .is_empty()
        );
    }
    assert!(
        call(
            &"1".parse().unwrap(),
            ContainerEvent::Create,
            container(100_000, None)
        )
        .unwrap()
        .is_empty()
    );
    let mut unrelated = container(100_000, None);
    unrelated.pod.id = "other".into();
    assert!(
        call(&ratio, ContainerEvent::Create, unrelated)
            .unwrap()
            .is_empty()
    );
    assert!(call(&ratio, ContainerEvent::Update, container(10_000, Some(500))).is_err());
}

#[tokio::test]
async fn only_connects_for_the_registered_local_node_with_a_valid_ratio() {
    for (name, registered, value, connect) in [
        ("worker", "true", Some("1.25"), true),
        ("worker", "false", Some("1.25"), false),
        ("other", "true", Some("1.25"), false),
        ("worker", "true", None, false),
        ("worker", "true", Some("0"), false),
    ] {
        let nodes = Api::all(Client::new(
            tower::service_fn(move |req: http::Request<Body>| async move {
                assert_eq!(req.uri().path(), "/api/v1/nodes/worker");
                let metadata = json!({
                    "name": name, "labels": {"kaptain.sh/registered": registered},
                    "annotations": value.map(|ratio| json!({CPU_NORMALIZATION_RATIO: ratio}))
                });
                let body = json!({"kind":"Node","apiVersion":"v1","metadata": metadata});
                Ok::<_, Infallible>(Response::new(Body::from(body.to_string().into_bytes())))
            }),
            "default",
        ));
        let result = session(&nodes, "worker", Path::new("/dev/null/nri.sock")).await;
        if connect {
            assert!(result.unwrap_err().is::<io::Error>());
        } else if value == Some("0") {
            assert_eq!(
                result.unwrap_err().to_string(),
                "invalid CPU normalization ratio"
            );
        } else {
            result.unwrap();
        }
    }
}

// Encoded independently with github.com/containerd/nri/pkg/api v0.11.0.
// The requests include memory, shares and period. Only quota may be returned.
#[test]
fn matches_containerd_nri_wire_examples() {
    let create = [
        10, 10, 10, 1, 112, 26, 1, 117, 34, 2, 110, 115, 18, 36, 10, 1, 99, 18, 1, 112, 90, 28, 26,
        26, 10, 5, 10, 3, 8, 128, 8, 18, 17, 10, 3, 8, 128, 4, 18, 4, 8, 160, 141, 6, 26, 4, 8,
        160, 141, 6,
    ];
    let update = [
        10, 10, 10, 1, 112, 26, 1, 117, 34, 2, 110, 115, 18, 36, 10, 1, 99, 18, 1, 112, 90, 28, 26,
        26, 10, 5, 10, 3, 8, 128, 8, 18, 17, 10, 3, 8, 128, 4, 18, 4, 8, 128, 241, 4, 26, 4, 8,
        160, 141, 6, 26, 26, 10, 5, 10, 3, 8, 128, 8, 18, 17, 10, 3, 8, 128, 4, 18, 4, 8, 168, 195,
        1, 26, 4, 8, 160, 141, 6,
    ];
    let ratio = "1.25".parse().unwrap();
    // Create at 100000 us, then resize the same container from 80000 to 25000 us.
    assert_eq!(
        adjust(&ratio, ContainerEvent::Create, &create).unwrap(),
        [10, 12, 50, 10, 18, 8, 18, 6, 18, 4, 8, 128, 241, 4]
    );
    assert_eq!(
        adjust(&ratio, ContainerEvent::Update, &update).unwrap(),
        [
            10, 15, 10, 1, 99, 18, 10, 10, 8, 18, 6, 18, 4, 8, 160, 156, 1
        ]
    );
}
