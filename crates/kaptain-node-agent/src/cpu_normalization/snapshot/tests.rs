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

use serde_json::json;

use super::*;

// Independent github.com/containerd/nri v0.11.0 SynchronizeRequest bytes.
// The sandbox arrives first. The running container includes memory and shares.
const SANDBOX: &[u8] = &[
    10, 13, 10, 1, 115, 18, 1, 112, 26, 1, 117, 34, 2, 110, 115, 24, 1,
];
const RUNNING: &[u8] = &[
    18, 43, 10, 1, 99, 18, 1, 115, 26, 3, 97, 112, 112, 32, 3, 90, 28, 26, 26, 10, 5, 10, 3, 8,
    128, 8, 18, 17, 10, 3, 8, 128, 4, 18, 4, 8, 160, 141, 6, 26, 4, 8, 160, 141, 6,
];

fn pod(limit: &str) -> Pod {
    serde_json::from_value(json!({
        "apiVersion":"v1", "kind":"Pod",
        "metadata":{"name":"p","uid":"u","namespace":"ns","generation":2},
        "spec":{"nodeName":"worker","containers":[
            {"name":"app","resources":{"limits":{"cpu":limit}}}
        ]},
        "status":{"observedGeneration":2,"containerStatuses":[
            {"name":"app","containerID":"containerd://c","state":{"running":{}}}
        ]}
    }))
    .unwrap()
}

fn observed(quota: Option<i64>, period: Option<u64>) -> Vec<u8> {
    let mut chunk = SnapshotChunk::decode(RUNNING).unwrap();
    let resources = chunk.containers[0]
        .linux
        .as_mut()
        .unwrap()
        .resources
        .as_mut()
        .unwrap();
    let cpu = resources.cpu.as_mut().unwrap();
    cpu.quota = quota;
    cpu.period = period;
    chunk.encode_to_vec()
}

fn plan(pod: Pod, ratio: &str, last: &[u8]) -> Result<BTreeMap<String, i64>, &'static str> {
    plan_existing_quotas("worker", &ratio.parse().unwrap(), &[pod], [SANDBOX, last])
}

#[test]
fn snapshot_is_an_observation_never_a_second_declaration() {
    let target = |us| BTreeMap::from([("c".into(), us)]);
    let normalized = observed(Some(80_000), Some(100_000));
    assert_eq!(plan(pod("1"), "1.25", RUNNING).unwrap(), target(80_000));
    assert!(plan(pod("1000m"), "1.25", &normalized).unwrap().is_empty());
    assert!(plan(pod("1"), "1", RUNNING).unwrap().is_empty());
    assert_eq!(plan(pod("1"), "0.8", RUNNING).unwrap(), target(125_000));
    assert_eq!(
        plan(pod("250m"), "1.25", &normalized).unwrap(),
        target(20_000)
    );
    let custom = observed(Some(60_000), Some(50_000));
    assert_eq!(plan(pod("1.2"), "1.25", &custom).unwrap(), target(48_000));
    // Kubelet floors to 1ms before the slow-node adjustment.
    assert_eq!(plan(pod("1m"), "0.8", &custom).unwrap(), target(1_250));
}

#[test]
fn unlimited_and_uncertain_limits_never_produce_an_unsafe_change() {
    let mut unbounded = pod("1");
    unbounded.spec.as_mut().unwrap().containers[0].resources = None;
    for quota in [None, Some(-1), Some(0)] {
        let current = observed(quota, None);
        assert!(plan(pod("0"), "1.25", &current).unwrap().is_empty());
        assert!(
            plan(unbounded.clone(), "1.25", &current)
                .unwrap()
                .is_empty()
        );
        assert!(plan(pod("1"), "1.25", &current).is_err());
    }
    assert!(plan(unbounded, "1.25", RUNNING).is_err());
    for limit in ["0", "-1", "invalid", "999999999999999999999"] {
        assert!(plan(pod(limit), "1.25", RUNNING).is_err());
    }
    for period in [None, Some(999), Some(1_000_001)] {
        assert!(plan(pod("1"), "1.25", &observed(Some(80_000), period)).is_err());
    }
}

#[test]
fn matches_two_containers_by_identity_across_chunks_in_either_order() {
    let mut first = SnapshotChunk::decode(RUNNING).unwrap();
    first.more = true;
    let mut last = SnapshotChunk::decode(SANDBOX).unwrap();
    last.more = false;
    last.merge(RUNNING).unwrap();
    last.containers[0].name = "worker".into();
    last.containers[0].id = "d".into();
    let mut data = serde_json::to_value(pod("1")).unwrap();
    data["spec"]["containers"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "name":"worker","resources":{"limits":{"cpu":"250m"}}
        }));
    data["status"]["containerStatuses"]
        .as_array_mut()
        .unwrap()
        .insert(
            0,
            json!({
                "name":"worker","containerID":"containerd://d","state":{"running":{}}
            }),
        );
    let p: Pod = serde_json::from_value(data).unwrap();
    let first = first.encode_to_vec();
    let last = last.encode_to_vec();
    let check = |pods: &[Pod]| {
        plan_existing_quotas(
            "worker",
            &"1.25".parse().unwrap(),
            pods,
            [first.as_slice(), last.as_slice()],
        )
    };
    assert_eq!(
        check(std::slice::from_ref(&p)).unwrap(),
        BTreeMap::from([("c".into(), 80_000), ("d".into(), 20_000)])
    );
    assert!(check(&[p.clone(), p]).is_err());
}

#[test]
fn stale_or_ambiguous_identity_and_in_flight_resizes_block_the_plan() {
    let original = serde_json::to_value(pod("1")).unwrap();
    for (path, value) in [
        ("/metadata/name", json!("other")),
        ("/metadata/namespace", json!("other")),
        ("/metadata/uid", json!("replaced")),
        ("/spec/nodeName", json!("other")),
        ("/spec/containers/0/name", json!("other")),
        ("/status/observedGeneration", json!(1)),
        ("/status/observedGeneration", json!(null)),
        (
            "/status/containerStatuses/0/containerID",
            json!("containerd://new"),
        ),
        (
            "/status/containerStatuses/0/containerID",
            json!("other://c"),
        ),
        (
            "/status/containerStatuses/0/state",
            json!({"terminated":{}}),
        ),
    ] {
        let mut stale = original.clone();
        *stale.pointer_mut(path).unwrap() = value;
        assert!(
            plan(serde_json::from_value(stale).unwrap(), "1.25", RUNNING).is_err(),
            "{path}"
        );
    }
    for condition in ["PodResizePending", "PodResizeInProgress"] {
        let mut resizing = original.clone();
        resizing["status"]["conditions"] = json!([{"type":condition,"status":"True"}]);
        assert!(plan(serde_json::from_value(resizing).unwrap(), "1.25", RUNNING).is_err());
    }
}

#[test]
fn accepts_running_init_containers_and_skips_stopped_containers() {
    let mut p = pod("500m");
    let spec = p.spec.as_mut().unwrap();
    spec.init_containers = Some(std::mem::take(&mut spec.containers));
    let status = p.status.as_mut().unwrap();
    status.init_container_statuses = status.container_statuses.take();
    assert_eq!(plan(p, "1.25", RUNNING).unwrap()["c"], 40_000);
    let mut stopped = SnapshotChunk::decode(RUNNING).unwrap();
    stopped.containers[0].state = 4;
    assert!(
        plan(pod("1"), "1.25", &stopped.encode_to_vec())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn only_complete_unambiguous_snapshots_can_produce_changes() {
    let ratio = "1.25".parse().unwrap();
    let check = |chunks: Vec<&[u8]>| plan_existing_quotas("worker", &ratio, &[pod("1")], chunks);
    for chunks in [
        vec![],
        vec![SANDBOX],
        vec![RUNNING],
        vec![SANDBOX, SANDBOX, RUNNING],
        vec![SANDBOX, RUNNING, RUNNING],
        vec![SANDBOX, &[255]],
    ] {
        assert!(check(chunks).is_err());
    }
    let mut batch = SnapshotChunk::decode(RUNNING).unwrap();
    batch.merge(RUNNING).unwrap();
    assert!(check(vec![SANDBOX, &batch.encode_to_vec()]).is_err());
    batch.containers[1].id = "other".into();
    assert!(check(vec![SANDBOX, &batch.encode_to_vec()]).is_err());
    assert!(check(vec![&[]]).unwrap().is_empty());
}
