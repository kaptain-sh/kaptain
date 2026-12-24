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

use std::sync::Arc;

use http::{Method, StatusCode};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::node_pool::DisruptionReason::{Drifted, Empty};
use serde_json::Value;

use super::super::tests::{
    candidate, controller, destination, drift_waiting, drifted_worker, planner, pool, ready_pool,
    second_worker, source, worker, workload,
};
use super::*;
use crate::controllers::conditions::{FAILED, STATUS_TRUE, set_condition};
use crate::controllers::tests::synced;
use crate::labels::LABEL_NODE_POOL;
use crate::providers::aws::{AWSProvider, test_provider};
use crate::providers::drift::DRIFTED;

fn marked_node(node: &Node, reason: &str) -> Node {
    let mut marked = node.clone();
    marked.spec.as_mut().unwrap().taints = Some(disruption_taints(node, true));
    marked
        .annotations_mut()
        .insert(REASON.into(), reason.into());
    marked
}

fn patched_instance(ni: &NodeInstance, patch: &Value) -> Value {
    let mut updated = json!(ni);
    updated["metadata"]["annotations"] = patch["metadata"]["annotations"].clone();
    updated
}

#[tokio::test]
async fn late_pod_or_taint_conflict_refunds_the_slot_without_deleting() {
    let (ni, node) = worker();
    let now = Timestamp::now();
    let candidate = candidate(&ni, &node, now);
    for conflict in [false, true] {
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        let instance = ni.clone();
        let marked = marked_node(&node, "Empty");
        let c = controller(move |method, path, patch| match (method, path) {
            (Method::PATCH, "/api/v1/nodes/node") if conflict => Err(StatusCode::CONFLICT),
            (Method::PATCH, "/api/v1/nodes/node") => {
                tx.send(patch).unwrap();
                Ok(json!(marked))
            }
            (Method::GET, "/api/v1/nodes/node") => Ok(json!(marked)),
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => Ok(json!(instance)),
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodepools/workers") => Ok(json!(pool())),
            (Method::GET, "/api/v1/pods") => {
                Ok(json!({"items":[{"spec":{"nodeName":"node","containers":[]}}]}))
            }
            other => panic!("unexpected request {other:?}"),
        });
        assert_eq!(
            c.execute_empty(&pool(), &candidate, now, "Empty")
                .await
                .unwrap(),
            Reservation::Refund
        );
        if !conflict {
            let mark = writes.try_recv().unwrap();
            assert_eq!(mark["metadata"]["annotations"][REASON], "Empty");
            let rollback = writes.try_recv().unwrap();
            assert_eq!(
                rollback["spec"]["taints"],
                json!(node.spec.as_ref().unwrap().taints)
            );
        }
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
    let mut planner = planner(&c, provider, Some(template.clone()));
    let mut waiting = drift_waiting(&ni);
    c.scan(&mut waiting, &mut planner).await.unwrap();
    let pool: NodePool = serde_json::from_value(writes.try_recv().unwrap()).unwrap();
    let marked: Node = serde_json::from_value(writes.try_recv().unwrap()).unwrap();
    let request: NodeInstance = serde_json::from_value(writes.try_recv().unwrap()).unwrap();
    assert_eq!(history(&pool)[0].reason, Drifted);
    assert!(disrupting(&marked));
    assert_eq!(marked.annotations().len(), 1);
    assert_eq!(marked.annotations()[REASON], DRIFTED);
    let command = c.queue.remove(&pool.uid().unwrap()).unwrap();
    assert!(writes.try_recv().is_err());
    assert_retired(
        ni,
        marked,
        pool,
        planner.provider,
        template,
        Some((request, command)),
    )
    .await;
}

async fn assert_retired(
    ni: NodeInstance,
    node: Node,
    pool: NodePool,
    provider: Arc<AWSProvider>,
    template: AWSNodeTemplate,
    replacement: Option<(NodeInstance, Command)>,
) {
    let (mut replacement, command) = replacement.unzip();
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
        marked = marked_node(&node, DRIFTED);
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
            assert_eq!(body["metadata"]["annotations"], json!({REASON: DRIFTED}));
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
    if let Some(command) = command {
        c.queue.insert(pool.uid().unwrap(), command);
    }
    c.pools = synced([pool]);
    c.nodes = synced([node, target]);
    c.pods = synced([workload()]);
    c.instances = synced(std::iter::once(ni.clone()).chain(replacement));
    let mut planner = planner(&c, provider, None);
    let mut waiting = drift_waiting(&ni);
    c.scan(&mut waiting, &mut planner).await.unwrap();
    assert_eq!(
        deletes.try_recv().unwrap(),
        json!({"uid":ni.uid(),"resourceVersion":ni.resource_version()})
    );
    assert!(deletes.try_recv().is_err());
    assert!(c.queue.is_empty());
}

#[tokio::test]
async fn recovery_checks_the_owner_and_invalidates_the_delete_even_after_label_changes() {
    let (mut ni, node) = worker();
    ni.labels_mut().remove(LABEL_NODE_POOL);
    let record = DisruptionRecord {
        provider_id: id(&ni).unwrap().into(),
        reason: Empty,
        started_at: Time(Timestamp::UNIX_EPOCH),
    };
    let instances = [Arc::new(ni)];
    let snapshot = Snapshot::new(&instances, &[], &[]);
    for conflict in [false, true] {
        let mut updated = (*instances[0]).clone();
        let marked = marked_node(&node, "Empty");
        updated.metadata.resource_version = Some("10".into());
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        let c = controller(move |method, path, patch| match (method, path) {
            (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => {
                assert_eq!(patch["metadata"]["resourceVersion"], "7");
                if conflict {
                    return Err(StatusCode::CONFLICT);
                }
                Ok(patched_instance(&updated, &patch))
            }
            (Method::GET, "/api/v1/nodes/node") if !conflict => Ok(json!(marked)),
            (Method::PATCH, "/api/v1/nodes/node") if !conflict => {
                tx.send(patch).unwrap();
                Ok(json!(marked))
            }
            other => panic!("unexpected request {other:?}"),
        });
        let mut different_owner = pool();
        different_owner.metadata.uid = Some("replacement".into());
        assert_eq!(
            c.cancel(&different_owner, &snapshot, &record)
                .await
                .unwrap(),
            Reservation::Keep
        );
        let result = c.cancel(&pool(), &snapshot, &record).await;
        if conflict {
            assert!(matches!(result, Err(kube::Error::Api(s)) if s.is_conflict()));
        } else {
            assert_eq!(result.unwrap(), Reservation::Refund);
            let rollback = writes.try_recv().unwrap();
            assert_eq!(
                rollback["metadata"]["annotations"].get(REASON),
                Some(&Value::Null)
            );
            assert_eq!(
                rollback["spec"]["taints"],
                json!(node.spec.as_ref().unwrap().taints)
            );
        }
    }
}

#[tokio::test]
async fn only_queued_rotations_wait_for_replacements_after_a_scan() {
    let (ni, node) = drifted_worker();
    let node = marked_node(&node, DRIFTED);
    let (second, second_node) = second_worker(ni.clone(), node.clone());
    let mut pool = ready_pool();
    pool.spec.disruption_rules[0].node_budget = 2;
    let started = Time(Timestamp::now());
    let record = |ni| DisruptionRecord {
        provider_id: id(ni).unwrap().into(),
        reason: Drifted,
        started_at: started.clone(),
    };
    pool.status.as_mut().unwrap().disruptions = vec![record(&ni), record(&second)];
    // A deleting instance in another pool must not block this reservation.
    let mut other = ready_pool();
    other.metadata.name = Some("other".into());
    other.metadata.uid = Some("other".into());
    let mut draining = ni.clone();
    draining.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    draining.metadata.owner_references.as_mut().unwrap()[0].uid = "other".into();
    draining.status.as_mut().unwrap().provider_id = Some("example:///draining".into());
    other.status.as_mut().unwrap().disruptions = vec![record(&draining)];
    let provider = Arc::new(test_provider());
    // A fresh controller knows only the budget history. It must not resume the old command.
    for (queued, failed) in [(true, false), (true, true), (false, false)] {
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
        let instances = [draining.clone(), ni.clone(), second.clone()];
        let nodes = [node.clone(), second_node.clone()];
        let source = ni.clone();
        let second = second.clone();
        let second_node = second_node.clone();
        let node = node.clone();
        let mut c = controller(move |method, path, patch| match (method, path) {
            (Method::GET, "/api/v1/nodes/node-b") => Ok(json!(second_node)),
            (Method::GET, "/api/v1/nodes/node") => Ok(json!(node)),
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/new") if queued => {
                Ok(json!(replacement))
            }
            (Method::PATCH, path)
                if path.starts_with("/apis/kaptain.sh/v1alpha1/nodeinstances/") =>
            {
                let ni = if path.ends_with("worker-b") {
                    &second
                } else {
                    &source
                };
                Ok(patched_instance(ni, &patch))
            }
            (Method::PATCH, "/api/v1/nodes/node" | "/api/v1/nodes/node-b") => {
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
        if queued {
            c.queue.insert(
                pool.uid().unwrap(),
                Command {
                    reservations: history(&pool).to_vec(),
                    replacements: vec!["new".into()],
                },
            );
        }
        c.pools = synced([other.clone(), pool.clone()]);
        c.instances = synced(instances);
        c.nodes = synced(nodes);
        let mut planner = planner(&c, provider.clone(), None);
        c.scan(&mut Waiting::default(), &mut planner).await.unwrap();
        assert_eq!(c.queue.is_empty(), !queued || failed);
        if !queued || failed {
            assert!(writes.try_recv().unwrap().is_null());
            assert!(writes.try_recv().unwrap().is_null());
            assert_eq!(writes.try_recv().unwrap(), json!([]));
        }
        assert!(writes.try_recv().is_err());
    }
}

#[tokio::test]
async fn orphan_cleanup_preserves_a_source_that_started_terminating() {
    let (ni, node) = worker();
    let mut pool = pool();
    pool.spec.disruption_rules.clear();
    for terminating in [false, true] {
        let mut live = ni.clone();
        if terminating {
            live.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
        }
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        let mut c = controller(move |method, path, patch| match (method, path) {
            (Method::GET, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => Ok(json!(live)),
            (Method::PATCH, "/api/v1/nodes/node") if !terminating => {
                tx.send(patch).unwrap();
                Ok(json!(worker().1))
            }
            other => panic!("unexpected request {other:?}"),
        });
        c.nodes = synced([marked_node(&node, "Empty")]);
        c.instances = synced([ni.clone()]);
        c.pools = synced([pool.clone()]);
        let mut planner = planner(&c, test_provider(), None);
        c.scan(&mut Waiting::default(), &mut planner).await.unwrap();
        if !terminating {
            let patch = writes.try_recv().unwrap();
            assert_eq!(patch["metadata"]["annotations"][REASON], Value::Null);
            assert_eq!(
                patch["spec"]["taints"],
                json!(node.spec.as_ref().unwrap().taints)
            );
        }
        assert!(writes.try_recv().is_err());
    }
}

#[tokio::test]
async fn interrupted_empty_reservation_is_refunded_before_drift_planning() {
    let (ni, node) = drifted_worker();
    let mut pool = ready_pool();
    pool.spec.disruption_rules[0].node_budget = 2;
    let recent = DisruptionRecord {
        provider_id: "example:///retired".into(),
        reason: Drifted,
        started_at: Time(Timestamp::now()),
    };
    pool.status.as_mut().unwrap().disruptions = vec![
        recent.clone(),
        DisruptionRecord {
            provider_id: id(&ni).unwrap().into(),
            reason: Empty,
            started_at: Time(Timestamp::UNIX_EPOCH),
        },
    ];
    let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
    let instance = ni.clone();
    let live_node = node.clone();
    let mut c = controller(move |method, path, patch| match (method, path) {
        (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => {
            Ok(patched_instance(&instance, &patch))
        }
        (Method::GET, "/api/v1/nodes/node") => Ok(json!(live_node)),
        (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodepools/workers/status") => {
            tx.send(patch["status"]["disruptions"].clone()).unwrap();
            Ok(json!(ready_pool()))
        }
        other => panic!("unexpected request before the refund is observed: {other:?}"),
    });
    let mut waiting = drift_waiting(&ni);
    c.pools = synced([pool]);
    c.instances = synced([ni]);
    c.nodes = synced([node]);
    let mut planner = planner(&c, test_provider(), None);
    c.scan(&mut waiting, &mut planner).await.unwrap();
    assert_eq!(writes.try_recv().unwrap(), json!([recent]));
    assert!(writes.try_recv().is_err());
}
