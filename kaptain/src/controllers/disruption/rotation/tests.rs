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

use std::collections::HashMap;

use http::Method;
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::node_pool::DisruptionRecord;
use serde_json::json;

use super::super::candidate::id;
use super::super::execution::REPLACEMENTS;
use super::super::tests::{controller, marked_node, pool, rotation, worker};
use super::super::{Activity, REASON, VALIDATION_DELAY, Waiting, active_pools, history};
use super::*;
use crate::controllers::conditions::{FAILED, STATUS_TRUE, set_condition, set_ready};
use crate::controllers::nomination::NOMINATED_PODS;
use crate::controllers::tests::synced;
use crate::model::node::disrupting;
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
    let live_template = template.clone();
    let mut c = controller(move |method, path, _| match (method, path) {
        (Method::GET, "/apis/kaptain.sh/v1alpha1/awsnodetemplates/default") => {
            Ok(json!(live_template))
        }
        (Method::GET, "/api/v1/pods") => Ok(json!({"items":[workload()]})),
        (Method::GET, "/apis/policy/v1/poddisruptionbudgets") => Ok(json!({"items":[]})),
        other => panic!("unexpected request {other:?}"),
    });
    c.pools = synced([ready_pool()]);
    c.nodes = synced([node.clone()]);
    c.pods = synced([workload()]);
    let pools = [Arc::new(ready_pool())];
    let nodes = [Arc::new(node)];
    let instances = [Arc::new(ni)];
    let pods = [Arc::new(workload())];
    let snapshot = Snapshot::new(&instances, &nodes, &pods);
    let active = active_pools(&pools);
    let mut waiting = Waiting::default();
    let now = Timestamp::now();
    snapshot.select(&active, &c.activity, &mut waiting, now);
    let candidates = snapshot
        .select(&active, &c.activity, &mut waiting, now + VALIDATION_DELAY)
        .drifted;
    let mut rotation = rotation(&c, provider, Some(template));
    let Some((_, DisruptionPlan::Drifted { remove, create })) = rotation
        .plan(&c, &pools, &snapshot, candidates)
        .await
        .unwrap()
    else {
        panic!("expected a drift plan");
    };
    assert_eq!(remove.ni.name_any(), "worker");
    assert_eq!(create.len(), 1);
    assert_eq!(create[0].annotations()[NOMINATED_PODS], "default/api");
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
    let mut rotation = rotation(&c, test_provider(), None);
    c.scan(&mut waiting, &mut rotation).await.unwrap();
    assert_eq!(waiting.drifted.len(), 1);
}

#[tokio::test]
async fn simulation_excludes_the_source_and_rejects_partial_placement() {
    let (_, _, provider, template) = source();
    let mut c = controller(|_, _, _| panic!("simulation must not write"));
    c.pools = synced([ready_pool()]);
    c.nodes = synced([destination("node")]);
    let mut simulator = rotation(&c, provider, Some(template)).scheduler;
    let plan = simulator.simulate("node", vec![workload()]).await.unwrap();
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].annotations()[NOMINATED_PODS], "default/api");
    let mut blocked = workload();
    blocked.spec.as_mut().unwrap().node_selector =
        Some([("missing".into(), "label".into())].into());
    assert!(
        simulator
            .simulate("node", vec![workload(), blocked])
            .await
            .is_none()
    );
}

#[tokio::test]
async fn draining_pods_take_capacity_before_the_next_rotation() {
    let mut c = controller(|_, _, _| panic!("simulation must not write"));
    c.nodes = synced([destination("other")]);
    c.pods = synced([workload()]);
    let mut simulator = rotation(&c, test_provider(), None).scheduler;
    let mut next = workload();
    next.metadata.name = Some("next".into());
    next.spec.as_mut().unwrap().node_name = Some("second".into());
    next.spec.as_mut().unwrap().containers[0].resources =
        Some(serde_json::from_value(json!({"requests":{"cpu":"2"}})).unwrap());
    assert!(
        simulator
            .simulate("second", vec![next.clone()])
            .await
            .unwrap()
            .is_empty()
    );
    c.activity.retire("node");
    assert!(simulator.simulate("second", vec![next]).await.is_none());
}

#[tokio::test]
async fn interrupted_rotation_waits_for_the_replacement_or_refunds_a_failed_launch() {
    let (ni, node) = drifted_worker();
    let mut node = marked_node(&node);
    node.annotations_mut().insert(REASON.into(), DRIFTED.into());
    node.annotations_mut()
        .insert(REPLACEMENTS.into(), "new".into());
    let mut pool = ready_pool();
    let record = DisruptionRecord {
        provider_id: id(&ni).unwrap().into(),
        reason: Drifted::REASON,
        started_at: Time(Timestamp::now()),
    };
    pool.status
        .as_mut()
        .unwrap()
        .disruptions
        .push(record.clone());
    // A deleting instance in another pool must not block this reservation.
    let mut other = ready_pool();
    other.metadata.name = Some("other".into());
    other.metadata.uid = Some("other".into());
    let mut draining = ni.clone();
    draining.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    draining.metadata.owner_references.as_mut().unwrap()[0].uid = "other".into();
    draining.status.as_mut().unwrap().provider_id = Some("example:///draining".into());
    other
        .status
        .as_mut()
        .unwrap()
        .disruptions
        .push(DisruptionRecord {
            provider_id: id(&draining).unwrap().into(),
            ..record.clone()
        });
    let pools = [Arc::new(other), Arc::new(pool)];
    let instances = [Arc::new(draining), Arc::new(ni.clone())];
    let snapshot = Snapshot::new(&instances, &[], &[]);
    let provider = Arc::new(test_provider());
    for failed in [false, true] {
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        let mut replacement = ni.clone();
        replacement.status = None;
        if failed {
            set_condition(
                &mut replacement.status.get_or_insert_default().conditions,
                FAILED,
                STATUS_TRUE,
                "Failed",
                String::new(),
                1,
                &Time(Timestamp::UNIX_EPOCH),
            );
        }
        let source = ni.clone();
        let node = node.clone();
        let c = controller(move |method, path, patch| match (method, path) {
            (Method::GET, "/api/v1/nodes/node") => Ok(json!(node)),
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/new") => Ok(json!(replacement)),
            (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => {
                let mut updated = json!(source);
                updated["metadata"]["annotations"] = patch["metadata"]["annotations"].clone();
                Ok(updated)
            }
            (Method::PATCH, "/api/v1/nodes/node") => {
                tx.send(patch["metadata"]["annotations"][REASON].clone())
                    .unwrap();
                Ok(json!(node))
            }
            (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodepools/workers/status") => {
                tx.send(patch["status"]["disruptions"].clone()).unwrap();
                Ok(json!(ready_pool()))
            }
            other => panic!("unexpected request {other:?}"),
        });
        let mut rotation = rotation(&c, provider.clone(), None);
        assert_eq!(
            c.resume_rotations(&mut rotation, &pools, &snapshot, &mut HashMap::new())
                .await
                .contains("workers"),
            failed
        );
        if failed {
            assert!(writes.try_recv().unwrap().is_null());
            assert_eq!(writes.try_recv().unwrap(), json!([]));
        }
        assert!(writes.try_recv().is_err());
    }
}

#[tokio::test]
async fn retire_in_one_scan_when_existing_nodes_fit_all_workloads() {
    let (ni, node, provider, template) = source();
    assert_retired(ni, node, ready_pool(), Arc::new(provider), template, None).await;
}

#[tokio::test]
async fn reserve_before_create_then_delete_only_the_source_after_revalidation() {
    let (ni, node, provider, template) = source();
    let live_template = template.clone();
    let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
    let mut c = controller(move |method, path, body| match (method, path) {
        (Method::GET, "/apis/kaptain.sh/v1alpha1/awsnodetemplates/default") => {
            Ok(json!(live_template))
        }
        (Method::GET, "/api/v1/pods") => Ok(json!({"items":[workload()]})),
        (Method::GET, "/apis/policy/v1/poddisruptionbudgets") => Ok(json!({"items":[]})),
        (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodepools/workers/status") => {
            let mut saved = json!(ready_pool());
            saved["status"]["disruptions"] = body["status"]["disruptions"].clone();
            tx.send(saved.clone()).unwrap();
            Ok(saved)
        }
        (Method::PATCH, "/api/v1/nodes/node") => {
            let mut marked = json!(worker().1);
            marked["spec"]["taints"] = body["spec"]["taints"].clone();
            marked["metadata"]["annotations"] = body["metadata"]["annotations"].clone();
            tx.send(marked.clone()).unwrap();
            Ok(marked)
        }
        (Method::POST, "/apis/kaptain.sh/v1alpha1/nodeinstances") => {
            tx.send(body.clone()).unwrap();
            Ok(body)
        }
        other => panic!("unexpected request {other:?}"),
    });
    c.pools = synced([ready_pool()]);
    c.nodes = synced([node]);
    c.pods = synced([workload()]);
    c.instances = synced([ni.clone()]);
    let mut rotation = rotation(&c, provider, Some(template.clone()));
    let mut waiting = Waiting::default();
    waiting
        .drifted
        .insert(ni.uid().unwrap(), Timestamp::now() - VALIDATION_DELAY);
    c.scan(&mut waiting, &mut rotation).await.unwrap();
    let pool: NodePool = serde_json::from_value(writes.try_recv().unwrap()).unwrap();
    let marked: Node = serde_json::from_value(writes.try_recv().unwrap()).unwrap();
    let request: NodeInstance = serde_json::from_value(writes.try_recv().unwrap()).unwrap();
    assert_eq!(history(&pool)[0].reason, Drifted::REASON);
    assert!(disrupting(&marked));
    assert_eq!(marked.annotations()[REPLACEMENTS], request.name_any());
    assert!(writes.try_recv().is_err());
    assert_retired(ni, marked, pool, rotation.provider, template, Some(request)).await;
}

async fn assert_retired(
    ni: NodeInstance,
    node: Node,
    pool: NodePool,
    provider: Arc<AWSProvider>,
    template: AWSNodeTemplate,
    mut replacement: Option<NodeInstance>,
) {
    let mut target = destination("other");
    let mut marked = node.clone();
    if let Some(request) = &mut replacement {
        let (ready, mut other) = worker();
        request.metadata.generation = Some(1);
        request.metadata.finalizers = ready.metadata.finalizers;
        request.status = ready.status;
        let status = request.status.as_mut().unwrap();
        status.node_name = target.metadata.name.clone();
        status.provider_id = Some("example:///two".into());
        other.metadata.name = status.node_name.clone();
        other.spec.as_mut().unwrap().provider_id = status.provider_id.clone();
        other.spec.as_mut().unwrap().taints = None;
        other.status = target.status;
        target = other;
    } else {
        marked = marked_node(&node);
        marked
            .annotations_mut()
            .insert(REASON.into(), DRIFTED.into());
        marked
            .annotations_mut()
            .insert(REPLACEMENTS.into(), String::new());
    }
    let source = ni.clone();
    let current = pool.clone();
    let ready = replacement.clone();
    let destination = target.clone();
    let (tx, mut deletes) = tokio::sync::mpsc::unbounded_channel();
    let mut c = controller(move |method, path, body| match (method, path) {
        (Method::GET, "/apis/kaptain.sh/v1alpha1/awsnodetemplates/default") => Ok(json!(template)),
        (Method::GET, "/api/v1/pods") => Ok(json!({"items":[workload()]})),
        (Method::GET, "/apis/policy/v1/poddisruptionbudgets") => Ok(json!({"items":[]})),
        (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodepools/workers/status")
            if ready.is_none() =>
        {
            let mut saved = json!(current);
            saved["status"]["disruptions"] = body["status"]["disruptions"].clone();
            Ok(saved)
        }
        (Method::PATCH, "/api/v1/nodes/node") if ready.is_none() => {
            assert_eq!(body["metadata"]["annotations"][REPLACEMENTS], "");
            Ok(json!(marked))
        }
        (Method::GET, "/api/v1/nodes/node") => Ok(json!(marked)),
        (Method::GET, "/api/v1/nodes/other") => Ok(json!(destination)),
        (Method::GET, "/apis/kaptain.sh/v1alpha1/nodepools/workers") => Ok(json!(current)),
        (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => Ok(json!(source)),
        (Method::GET, path)
            if ready
                .as_ref()
                .is_some_and(|ni| path.ends_with(&ni.name_any())) =>
        {
            Ok(json!(ready))
        }
        (Method::DELETE, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => {
            tx.send(body["preconditions"].clone()).unwrap();
            Ok(json!(source))
        }
        other => panic!("unexpected request {other:?}"),
    });
    c.pools = synced([pool]);
    c.nodes = synced([node, target]);
    c.pods = synced([workload()]);
    c.instances = synced(std::iter::once(ni.clone()).chain(replacement));
    let mut rotation = rotation(&c, provider, None);
    let mut waiting = Waiting::default();
    waiting
        .drifted
        .insert(ni.uid().unwrap(), Timestamp::now() - VALIDATION_DELAY);
    c.scan(&mut waiting, &mut rotation).await.unwrap();
    assert_eq!(
        deletes.try_recv().unwrap(),
        json!({"uid":ni.uid(),"resourceVersion":ni.resource_version()})
    );
    assert!(deletes.try_recv().is_err());
}
