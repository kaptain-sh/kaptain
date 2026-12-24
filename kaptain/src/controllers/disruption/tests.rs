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

use std::collections::HashSet;
use std::convert::Infallible;

use http::{Method, StatusCode};
use k8s_openapi::api::core::v1::Pod;
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kube::client::Body;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use serde_json::Value;

use super::execution::Reservation;
use super::*;
use crate::controllers::instance_type::CandidateResolver;
use crate::controllers::nomination::FINALIZER;
use crate::controllers::provisioning::test_simulator;
use crate::controllers::tests::synced;
use crate::labels::LABEL_NODE_POOL;
use crate::model::node::disruption_taints;
use crate::providers::aws::{AWSProvider, test_provider};

pub(super) fn pool() -> NodePool {
    serde_json::from_value(json!({
        "metadata": {"name": "workers", "uid": "pool", "resourceVersion": "9"},
        "spec": {"templateRef": {"kind": "AWSNodeTemplate", "name": "default"}}
    }))
    .unwrap()
}

#[test]
fn budgets_count_recent_and_unfinished_starts_across_maintenance_windows() {
    let rules = serde_json::from_value::<Vec<_>>(json!([
        {"reasons":["Empty","Drifted"], "nodeBudget":3, "window":"1h"},
        {"reasons":["Empty"], "nodeBudget":1, "window":"30m",
         "schedule":"0 9 * * 1-5", "timeZone":"Asia/Shanghai", "duration":"8h"}
    ]))
    .unwrap();
    let mut records = serde_json::from_value::<Vec<DisruptionRecord>>(json!([
        {"providerID":"old", "reason":"Empty", "startedAt":"2026-12-21T23:00:00Z"},
        {"providerID":"recent", "reason":"Drifted", "startedAt":"2026-12-22T00:45:00Z"},
        {"providerID":"last", "reason":"Empty", "startedAt":"2026-12-22T00:50:00Z"}
    ]))
    .unwrap();
    let now = "2026-12-22T01:10:00Z".parse().unwrap();
    assert_eq!(
        budget::remaining(&Empty::REASON, &rules, &mut records.clone(), |_| false, now).unwrap(),
        0
    );
    let later = "2026-12-22T01:20:00Z".parse().unwrap();
    assert_eq!(
        budget::remaining(
            &Empty::REASON,
            &rules,
            &mut records,
            |id| id == "old",
            later
        )
        .unwrap(),
        0
    );
    assert_eq!(
        budget::remaining(&Empty::REASON, &rules, &mut records, |_| false, later).unwrap(),
        1
    );
    assert_eq!(records.len(), 2);
    let end = "2026-12-22T09:00:00Z".parse().unwrap();
    assert_eq!(
        budget::remaining(&Empty::REASON, &rules[1..], &mut records, |_| false, end).unwrap(),
        0
    );
    assert!(records.is_empty());
}

#[test]
fn invalid_maintenance_schedule_identifies_the_rule_and_field() {
    let mut rules = pool().spec.disruption_rules;
    let mut scheduled = rules[0].clone();
    scheduled.duration = Some("1h".into());
    scheduled.schedule = Some("0 9 * * *".into());
    scheduled.time_zone = "unknown".into();
    rules.push(scheduled);
    let error = |rules: &[_]| {
        budget::remaining(
            &Empty::REASON,
            rules,
            &mut Vec::new(),
            |_| false,
            Timestamp::now(),
        )
        .unwrap_err()
    };
    assert!(matches!(error(&rules), (1, budget::RuleError::TimeZone(_))));
    rules[1].time_zone = "UTC".into();
    rules[1].schedule = Some("0 99 * * *".into());
    assert!(matches!(error(&rules), (1, budget::RuleError::Schedule(_))));
}

#[test]
fn only_active_delete_pools_can_reclaim_empty_nodes() {
    let enabled = |pool: &NodePool| Empty::active(pool).is_some();
    let mut pool = pool();
    assert!(enabled(&pool));
    pool.spec.reuse_ttl = "6h".into();
    assert!(!enabled(&pool));
    pool.spec.reuse_ttl = "0s".into();
    pool.spec.coordinated_disruption = true;
    assert!(!enabled(&pool));
    pool.spec.coordinated_disruption = false;
    pool.spec.disruption_rules.clear();
    assert!(!enabled(&pool));
}

#[test]
fn pod_activity_tracks_short_jobs_without_counting_heartbeats() {
    let activity = Activity::default();
    let (store, mut writer) = reflector::store();
    let mut pod: Pod = serde_json::from_value(json!({
        "metadata":{"name":"worker","namespace":"default"},
        "spec":{"nodeName":"node","containers":[]}
    }))
    .unwrap();
    let mut apply = |event: Event<Pod>| {
        activity.observe(&store, &Ok(event.clone()));
        writer.apply_watcher_event(&event);
    };
    apply(Event::Apply(pod.clone()));
    let time = activity.last("node").unwrap();
    pod.status.get_or_insert_default().phase = Some("Running".into());
    apply(Event::Apply(pod.clone()));
    assert_eq!(activity.last("node"), Some(time));
    let before_delete = Timestamp::now();
    apply(Event::Delete(pod));
    let last = activity.last("node").unwrap();
    assert!(last >= before_delete);

    let (mut ni, _) = worker();
    let mut registering = ni.clone();
    registering.status.as_mut().unwrap().conditions.clear();
    assert_eq!(activity.pending_update(&registering), None);
    assert_eq!(activity.pending_update(&ni), Some(last));
    ni.status.as_mut().unwrap().last_pod_event_time = Some(Time(last));
    assert_eq!(activity.pending_update(&ni), None);
}

pub(super) fn worker() -> (NodeInstance, Node) {
    let ni: NodeInstance = serde_json::from_value(json!({
        "metadata":{"name":"worker", "uid":"worker-uid","resourceVersion":"7","generation":1, "finalizers":[FINALIZER],
            "ownerReferences":[{"apiVersion":"kaptain.sh/v1alpha1","kind":"NodePool",
                "controller":true,"name":"workers","uid":"pool"}],
            "labels":{LABEL_NODE_POOL:"workers"}},
        "spec":{"templateRef":{"kind":"AWSNodeTemplate","name":"default"},"requirements":[]},
        "status":{"nodeName":"node","providerID":"example:///one","powerState":"Running",
            "conditions": (["Initialized","Ready"].map(|kind| json!({
                "type":kind,"status":"True","reason":kind,"observedGeneration":1,
                "lastTransitionTime":"2026-01-01T00:00:00Z","message":""
            })))}
    }))
    .unwrap();
    let node: Node = serde_json::from_value(json!({
        "metadata":{"name":"node","uid":"node-uid","resourceVersion":"8","finalizers":[FINALIZER],"labels":{LABEL_NODE_POOL:"workers"}},
        "spec":{"providerID":"example:///one","taints":[{"key":"dedicated","effect":"NoSchedule"}]},
        "status":{"conditions":[{"type":"Ready","status":"True"}]}
    }))
    .unwrap();
    (ni, node)
}

pub(super) fn marked_node(node: &Node) -> Node {
    let mut marked = node.clone();
    marked.spec.as_mut().unwrap().taints = Some(disruption_taints(node, true));
    marked
        .annotations_mut()
        .insert(REASON.into(), "Empty".into());
    marked
}

#[test]
fn scheduler_and_provisioner_nominations_block_validation() {
    let (ni, node) = worker();
    let instances = [Arc::new(ni)];
    let nodes = [Arc::new(node)];
    let pools = [Arc::new(pool())];
    let active = active_pools(&pools);
    let activity = Activity::default();
    let mut waiting = Waiting::default();
    let mut pod = Pod {
        spec: Some(Default::default()),
        ..Default::default()
    };
    pod.status.get_or_insert_default().nominated_node_name = Some("node".into());
    let pods = [Arc::new(pod)];
    let busy = Snapshot::new(&instances, &nodes, &pods);
    busy.select(&active, &activity, &mut waiting, Timestamp::now());
    assert!(waiting.empty.is_empty());

    let empty = Snapshot::new(&instances, &nodes, &[]);
    empty.select(&active, &activity, &mut waiting, Timestamp::now());
    assert_eq!(waiting.empty.len(), 1);
    activity.nominate(HashSet::from(["node".into()]));
    empty.select(&active, &activity, &mut waiting, Timestamp::now());
    assert!(waiting.empty.is_empty());
}

#[test]
fn short_job_restarts_validation_even_with_zero_idle_delay() {
    let (mut ni, node) = worker();
    let nodes = [Arc::new(node)];
    let mut pool = pool();
    pool.spec.consolidate_after = "0s".into();
    let pools = [Arc::new(pool)];
    let active = active_pools(&pools);
    let activity = Activity::default();
    let mut waiting = Waiting::default();
    let mut validated = |ni: &NodeInstance, now: Timestamp| {
        let instances = [Arc::new(ni.clone())];
        Snapshot::new(&instances, &nodes, &[])
            .select(&active, &activity, &mut waiting, now)
            .empty
            .get("workers")
            .map_or(0, Vec::len)
    };
    let start: Timestamp = "2026-01-01T00:10:00Z".parse().unwrap();
    assert_eq!(validated(&ni, start), 0);
    ni.status.as_mut().unwrap().last_pod_event_time = Some(Time(start + Duration::from_secs(10)));
    let next = start + VALIDATION_DELAY;
    assert_eq!(validated(&ni, next), 0);
    assert_eq!(validated(&ni, next + VALIDATION_DELAY), 1);
}

pub(super) fn controller(
    reply: impl Fn(Method, &str, Value) -> Result<Value, StatusCode> + Send + Sync + 'static,
) -> Controller {
    let reply = Arc::new(reply);
    let service = tower::service_fn(move |request: http::Request<Body>| {
        let reply = reply.clone();
        async move {
            let (parts, body) = request.into_parts();
            let data = body.collect_bytes().await.unwrap();
            let input = if data.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&data).unwrap()
            };
            let (status, value) = match reply(parts.method, parts.uri.path(), input) {
                Ok(value) => (StatusCode::OK, value),
                Err(code) => (
                    code,
                    json!({"kind":"Status","status":"Failure","code":code.as_u16()}),
                ),
            };
            let mut response = http::Response::new(Body::from(value.to_string().into_bytes()));
            *response.status_mut() = status;
            Ok::<_, Infallible>(response)
        }
    });
    let client = Client::new(service, "default");
    Controller {
        pools: synced([]),
        instances: synced([]),
        nodes: synced([]),
        pods: synced([]),
        pool_api: Api::all(client.clone()),
        instance_api: Api::all(client.clone()),
        node_api: Api::all(client.clone()),
        pod_api: Api::all(client),
        activity: Activity::default(),
        kind: "AWSNodeTemplate".into(),
    }
}

pub(super) fn rotation(
    c: &Controller,
    provider: impl Into<Arc<AWSProvider>>,
    template: Option<AWSNodeTemplate>,
) -> Rotation<AWSProvider, impl Simulator + ReplacementWriter> {
    let provider = provider.into();
    let scheduler = test_simulator(
        CandidateResolver::new(provider.clone(), synced(template)),
        c.pods.clone(),
        c.nodes.clone(),
        c.pools.clone(),
        c.instances.clone(),
        c.instance_api.clone(),
        c.activity.clone(),
    );
    let client = c.node_api.clone().into_client();
    Rotation::new(client.clone(), Api::all(client), provider, scheduler)
}

#[tokio::test]
async fn rejected_node_revalidates_while_the_next_node_uses_the_slot() {
    let (first, node) = worker();
    let (mut second, mut other) = worker();
    second.metadata.name = Some("worker-b".into());
    second.metadata.uid = Some("worker-b-uid".into());
    other.metadata.name = Some("node-b".into());
    other.metadata.uid = Some("node-b-uid".into());
    other.spec.as_mut().unwrap().provider_id = Some("example:///two".into());
    let status = second.status.as_mut().unwrap();
    status.node_name = other.metadata.name.clone();
    status.provider_id = other.spec.as_ref().unwrap().provider_id.clone();

    let (tx, mut attempts) = tokio::sync::mpsc::unbounded_channel();
    let mut c = controller(move |method, path, patch| match (method, path) {
        (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodepools/workers/status") => {
            tx.send(patch["status"]["disruptions"].clone()).unwrap();
            let mut updated = json!(pool());
            updated["status"] = patch["status"].clone();
            Ok(updated)
        }
        (Method::PATCH, path) if path.starts_with("/api/v1/nodes/") => {
            tx.send(json!(path)).unwrap();
            Err(StatusCode::FORBIDDEN)
        }
        other => panic!("unexpected request {other:?}"),
    });
    c.pools = synced([pool()]);
    c.nodes = synced([node, other]);
    c.instances = synced([first, second]);
    let mut rotation = rotation(&c, test_provider(), None);
    let mut waiting = Waiting::default();
    c.scan(&mut waiting, &mut rotation).await.unwrap();
    for start in waiting.empty.values_mut() {
        *start = Timestamp::now() - VALIDATION_DELAY;
    }
    for path in ["/api/v1/nodes/node", "/api/v1/nodes/node-b"] {
        c.scan(&mut waiting, &mut rotation).await.unwrap();
        let reserved = attempts.try_recv().unwrap();
        assert_eq!(reserved.as_array().unwrap().len(), 1);
        assert_eq!(attempts.try_recv().unwrap(), path);
        assert_eq!(attempts.try_recv().unwrap(), json!([]));
        assert!(attempts.try_recv().is_err());
    }
}

#[tokio::test]
async fn late_pod_or_taint_conflict_refunds_the_slot_without_deleting() {
    let (ni, node) = worker();
    let now = Timestamp::now();
    let candidate = Candidate {
        ni: &ni,
        node: &node,
        id: candidate::id(&ni).unwrap(),
        idle: now,
        busy: false,
        last_activity: now,
        validating_since: now,
    };
    for conflict in [false, true] {
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        let instance = ni.clone();
        let marked = marked_node(&node);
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
            c.execute_empty(&pool(), &candidate, now).await.unwrap(),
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
async fn recovery_checks_the_owner_and_invalidates_the_delete_even_after_label_changes() {
    let (mut ni, node) = worker();
    ni.labels_mut().remove(LABEL_NODE_POOL);
    let record = DisruptionRecord {
        provider_id: candidate::id(&ni).unwrap().into(),
        reason: DisruptionReason::Empty,
        started_at: Time(Timestamp::UNIX_EPOCH),
    };
    let instances = [Arc::new(ni)];
    let snapshot = Snapshot::new(&instances, &[], &[]);
    for conflict in [false, true] {
        let mut updated = (*instances[0]).clone();
        let marked = marked_node(&node);
        updated.metadata.resource_version = Some("10".into());
        let (tx, mut writes) = tokio::sync::mpsc::unbounded_channel();
        let c = controller(move |method, path, patch| match (method, path) {
            (Method::PATCH, "/apis/kaptain.sh/v1alpha1/nodeinstances/worker") => {
                assert_eq!(patch["metadata"]["resourceVersion"], "7");
                if conflict {
                    return Err(StatusCode::CONFLICT);
                }
                let mut result = json!(updated);
                result["metadata"]["annotations"] = patch["metadata"]["annotations"].clone();
                Ok(result)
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
            c.recover(&different_owner, &snapshot, &record)
                .await
                .unwrap(),
            Reservation::Keep
        );
        let result = c.recover(&pool(), &snapshot, &record).await;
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
