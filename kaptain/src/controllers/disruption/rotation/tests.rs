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

use http::Method;
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::AWSNodeTemplate;
use serde_json::json;

use super::super::tests::{controller, marked_node, pool, rotation, worker};
use super::super::{Activity, REASON, VALIDATION_DELAY, Waiting, active_pools};
use super::*;
use crate::controllers::conditions::{STATUS_TRUE, set_condition, set_ready};
use crate::controllers::tests::synced;
use crate::providers::aws::{AWSProvider, drift_fixture, test_provider};
use crate::providers::drift::DRIFTED;

fn workload() -> Pod {
    serde_json::from_value(json!({
        "metadata":{"namespace":"default","name":"api","labels":{"app":"api"},
            "ownerReferences":[{"kind":"ReplicaSet","name":"api","uid":"rs","apiVersion":"apps/v1","controller":true}]},
        "spec":{"nodeName":"node","containers":[{"name":"api","resources":{"requests":{"cpu":"1"}}}]}
    })).unwrap()
}

fn budget(allowed: i32) -> PodDisruptionBudget {
    serde_json::from_value(json!({
        "metadata":{"namespace":"default","generation":1},
        "spec":{"selector":{"matchLabels":{"app":"api"}}},
        "status":{"observedGeneration":1, "disruptionsAllowed":allowed, "currentHealthy":2,
            "desiredHealthy":1, "expectedPods":2}
    }))
    .unwrap()
}

#[test]
fn eviction_requires_one_available_slot_and_a_single_current_budget() {
    let pod = workload();
    let mut pdb = budget(1);
    assert!(EvictionLimits::new(vec![pdb.clone()]).allows(&pod));
    assert!(!EvictionLimits::new(vec![pdb.clone(), budget(1)]).allows(&pod));
    pdb.metadata.generation = Some(2);
    assert!(!EvictionLimits::new(vec![pdb]).allows(&pod));
}

#[test]
fn always_allow_only_exempts_explicitly_unready_pods() {
    let mut pod = workload();
    let mut pdb = budget(0);
    pdb.spec.as_mut().unwrap().unhealthy_pod_eviction_policy = Some("AlwaysAllow".into());
    let limits = EvictionLimits::new(vec![pdb]);
    assert!(!limits.allows(&pod));
    pod.status = Some(
        serde_json::from_value(json!({
            "phase":"Running", "conditions":[{"type":"Ready","status":"False"}]
        }))
        .unwrap(),
    );
    assert!(limits.allows(&pod));
    assert!(!EvictionLimits::new(vec![budget(0)]).allows(&pod));
}

fn ready_pool() -> NodePool {
    let mut pool = pool();
    pool.metadata.generation = Some(1);
    pool.spec.disruption_rules[0].reasons = vec![Drifted::REASON];
    set_ready(
        &mut pool.status.get_or_insert_default().conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    pool
}

fn destination(name: &str) -> Node {
    serde_json::from_value(json!({
        "metadata":{"name":name}, "spec":{},
        "status":{"conditions":[{"type":"Ready","status":"True"}],
        "allocatable":{"cpu":"2","memory":"4Gi","pods":"10"}}
    }))
    .unwrap()
}

fn drifted_worker() -> (NodeInstance, Node) {
    let (mut ni, node) = worker();
    set_condition(
        &mut ni.status.as_mut().unwrap().conditions,
        DRIFTED,
        STATUS_TRUE,
        "RoleChanged",
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    (ni, node)
}

fn source() -> (NodeInstance, Node, AWSProvider, AWSNodeTemplate) {
    let (mut ni, node) = drifted_worker();
    let (provider, mut template) = drift_fixture(&mut ni);
    let status = template.status.as_mut().unwrap();
    status.subnets[0].zone = "us-east-1a".into();
    set_ready(
        &mut status.conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    template.spec.role = "new-role".into();
    (ni, node, provider, template)
}

#[test]
fn candidate_filter_allows_sequential_eviction_but_skips_blocked_nodes() {
    let (ni, node) = drifted_worker();
    let instances = [Arc::new(ni)];
    let nodes = [Arc::new(node)];
    let mut second = workload();
    second.metadata.name = Some("api-2".into());
    let pods = [Arc::new(workload()), Arc::new(second)];
    let snapshot = Snapshot::new(&instances, &nodes, &pods);
    let pools = [Arc::new(ready_pool())];
    let active = active_pools(&pools);
    let mut waiting = Waiting::default();
    let now = Timestamp::now();
    let activity = Activity::default();
    snapshot.select(&active, &activity, &mut waiting, now);
    let mut candidates = snapshot
        .select(&active, &activity, &mut waiting, now + VALIDATION_DELAY)
        .drifted
        .remove("workers")
        .unwrap()
        .into_iter()
        .map(|c| (pools[0].as_ref(), c))
        .collect();
    EvictionLimits::new(vec![budget(1)]).filter_candidates(&mut candidates, &pods);
    assert_eq!(candidates.len(), 1);
    EvictionLimits::new(vec![budget(0)]).filter_candidates(&mut candidates, &pods);
    assert!(candidates.is_empty());
}

#[test]
fn empty_and_drifted_keep_independent_validation_times() {
    let (ni, node) = drifted_worker();
    let nodes = [Arc::new(node)];
    let instances = [Arc::new(ni)];
    let mut pool = ready_pool();
    pool.spec.consolidate_after = "0s".into();
    pool.spec.disruption_rules[0]
        .reasons
        .push(super::super::Empty::REASON);
    let pools = [Arc::new(pool)];
    let active = active_pools(&pools);
    let activity = Activity::default();
    let mut waiting = Waiting::default();
    let now = Timestamp::now();
    let pods = [Arc::new(workload())];
    Snapshot::new(&instances, &nodes, &pods).select(&active, &activity, &mut waiting, now);
    let snapshot = Snapshot::new(&instances, &nodes, &[]);
    let selected = snapshot.select(&active, &activity, &mut waiting, now + VALIDATION_DELAY);
    assert!(selected.empty.is_empty());
    assert_eq!(selected.drifted["workers"].len(), 1);
    assert_eq!(waiting.empty.len(), 1);
}

#[tokio::test]
async fn planning_a_drifted_source_only_reads_cluster_state() {
    let (ni, node, provider, template) = source();
    let c = controller(move |method, path, _| match (method, path) {
        (Method::GET, "/apis/kaptain.sh/v1alpha1/awsnodetemplates/default") => Ok(json!(template)),
        (Method::GET, "/api/v1/pods") => Ok(json!({"items":[]})),
        other => panic!("unexpected request {other:?}"),
    });
    let pools = [Arc::new(ready_pool())];
    let nodes = [Arc::new(node)];
    let instances = [Arc::new(ni)];
    let snapshot = Snapshot::new(&instances, &nodes, &[]);
    let active = active_pools(&pools);
    let mut waiting = Waiting::default();
    let now = Timestamp::now();
    snapshot.select(&active, &c.activity, &mut waiting, now);
    let candidates = snapshot
        .select(&active, &c.activity, &mut waiting, now + VALIDATION_DELAY)
        .drifted;
    let mut rotation = rotation(&c, provider);
    let Some((_, DisruptionPlan::Drifted { remove })) = rotation
        .plan(&c, &pools, &snapshot, candidates)
        .await
        .unwrap()
    else {
        panic!("expected a drift plan");
    };
    assert_eq!(remove.ni.name_any(), "worker");
}

#[tokio::test]
async fn exhausted_budget_skips_pdb_lookup() {
    let (ni, node) = drifted_worker();
    let mut pool = ready_pool();
    pool.spec.disruption_rules[0].node_budget = 0;
    let mut c = controller(|_, _, _| panic!("no API requests without a slot"));
    c.pools = synced([pool]);
    c.nodes = synced([node]);
    c.pods = synced([workload()]);
    let mut waiting = Waiting::default();
    waiting
        .drifted
        .insert(ni.uid().unwrap(), Timestamp::now() - VALIDATION_DELAY);
    c.instances = synced([ni]);
    let mut rotation = rotation(&c, test_provider());
    c.scan(&mut waiting, &mut rotation).await.unwrap();
    assert_eq!(waiting.drifted.len(), 1);
}

#[tokio::test]
async fn draining_pods_take_capacity_before_the_next_rotation() {
    let mut c = controller(|_, _, _| panic!("simulation must not write"));
    c.nodes = synced([destination("other")]);
    c.pods = synced([workload()]);
    let mut simulator = rotation(&c, test_provider()).simulator;
    let mut next = workload();
    next.metadata.name = Some("next".into());
    next.spec.as_mut().unwrap().node_name = Some("second".into());
    next.spec.as_mut().unwrap().containers[0].resources =
        Some(serde_json::from_value(json!({"requests":{"cpu":"2"}})).unwrap());
    assert!(simulator.simulate("second", vec![next.clone()]).await);
    c.activity.retire("node");
    assert!(!simulator.simulate("second", vec![next]).await);
}

#[tokio::test]
async fn retire_only_when_other_ready_nodes_can_take_the_workload() {
    for fits in [false, true] {
        let (ni, node, provider, template) = source();
        let instance = ni.clone();
        let mut marked = marked_node(&node);
        marked
            .annotations_mut()
            .insert(REASON.into(), DRIFTED.into());
        let (tx, mut deletes) = tokio::sync::mpsc::unbounded_channel();
        let mut c = controller(move |method, path, body| match (method, path) {
            (Method::GET, "/apis/kaptain.sh/v1alpha1/awsnodetemplates/default") => {
                Ok(json!(template))
            }
            (Method::GET, "/api/v1/pods") => Ok(json!({"items":[workload()]})),
            (Method::GET, "/apis/policy/v1/poddisruptionbudgets") => Ok(json!({"items":[]})),
            (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodepools/workers/status") if fits => {
                let mut pool = json!(ready_pool());
                pool["status"]["disruptions"] = body["status"]["disruptions"].clone();
                Ok(pool)
            }
            (Method::PATCH, "/api/v1/nodes/node") if fits => Ok(json!(marked)),
            (Method::GET, "/api/v1/nodes/node") => Ok(json!(marked)),
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodepools/workers") => Ok(json!(ready_pool())),
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => Ok(json!(instance)),
            (Method::DELETE, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => {
                tx.send(body["preconditions"].clone()).unwrap();
                Ok(json!(instance))
            }
            other => panic!("unexpected request {other:?}"),
        });
        c.pools = synced([ready_pool()]);
        c.nodes = synced(std::iter::once(node).chain(fits.then(|| destination("other"))));
        c.pods = synced([workload()]);
        c.instances = synced([ni.clone()]);
        let mut rotation = rotation(&c, provider);
        let mut waiting = Waiting::default();
        waiting
            .drifted
            .insert(ni.uid().unwrap(), Timestamp::now() - VALIDATION_DELAY);
        c.scan(&mut waiting, &mut rotation).await.unwrap();
        if fits {
            assert_eq!(
                deletes.try_recv().unwrap(),
                json!({"uid":ni.uid(),"resourceVersion":ni.resource_version()})
            );
        }
        assert!(deletes.try_recv().is_err());
    }
}
