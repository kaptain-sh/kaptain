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
        let result = session(
            &nodes,
            "worker",
            Path::new("/dev/null/nri.sock"),
            "m5.large",
        )
        .await;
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

fn notification(quota: i64) -> StateChange {
    use crate::cpu_normalization::protocol::{
        Container, LinuxContainer, LinuxCpu, LinuxPod, LinuxResources, PodSandbox,
    };

    StateChange {
        event: nri::POST_UPDATE,
        pod: PodSandbox {
            id: "sandbox".into(),
            uid: "abcd".into(),
            namespace: "default".into(),
            linux: Some(LinuxPod {
                cgroup_parent: "/kubepods.slice/kubepods-podabcd.slice".into(),
            }),
        },
        container: Container {
            id: "a".repeat(64),
            pod_sandbox_id: "sandbox".into(),
            state: RUNNING,
            linux: Some(LinuxContainer {
                resources: Some(LinuxResources {
                    cpu: Some(LinuxCpu {
                        quota: Some(quota),
                        period: Some(100_000),
                    }),
                }),
            }),
        },
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_limit_or_disconnect_cancels_the_previous_rechecks() {
    let ratio = "0.5".parse().unwrap();
    let root = Path::new("/dev/null");
    let mut retries = Retries::default();
    retries.schedule(notification(100_000), &ratio, root);
    let id = "a".repeat(64);
    let old = retries.0[&id].abort_handle();
    retries.schedule(notification(50_000), &ratio, root);
    let resized = retries.0[&id].abort_handle();
    retries.schedule(notification(-1), &ratio, root);
    assert!(retries.0.is_empty());
    retries.schedule(notification(100_000), &ratio, root);
    let last = retries.0[&id].abort_handle();
    drop(retries);
    tokio::task::yield_now().await;
    assert!(old.is_finished() && resized.is_finished() && last.is_finished());
}

#[test]
fn snapshot_matches_across_chunks_and_propagates_initial_write_errors() {
    let change = notification(100_000);
    let ratio = "0.5".parse().unwrap();
    let mut snapshot = Snapshot::default();
    for chunk in [
        Snapshot {
            containers: vec![change.container],
            ..Default::default()
        },
        Snapshot {
            pods: vec![change.pod],
            ..Default::default()
        },
    ] {
        snapshot.merge(chunk.encode_to_vec().as_slice()).unwrap();
    }
    assert!(reconcile_snapshot(snapshot, &ratio, Path::new("/dev/null")).is_err());
    let mut stopped = notification(100_000);
    stopped.container.state = 4;
    let snapshot = Snapshot {
        pods: vec![stopped.pod],
        containers: vec![stopped.container],
    };
    reconcile_snapshot(snapshot, &ratio, Path::new("/dev/null")).unwrap();
}
