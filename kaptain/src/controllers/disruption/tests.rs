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
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::node_pool::DisruptionReason::{Drifted, Empty};
use kaptain_api::v1alpha1::node_pool::DisruptionRuleReason;
use kube::client::Body;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use serde_json::Value;

use super::budget::{RuleError, prune, remaining};
use super::*;
use crate::controllers::conditions::{STATUS_TRUE, set_condition, set_ready};
use crate::controllers::instance_type::CandidateResolver;
use crate::controllers::nomination::FINALIZER;
use crate::controllers::provisioning::test_simulator;
use crate::controllers::tests::synced;
use crate::labels::LABEL_NODE_POOL;

use crate::providers::aws::{AWSProvider, drift_fixture, test_provider};
use crate::providers::drift::DRIFTED;

pub(super) fn pool() -> NodePool {
    serde_json::from_value(json!({
        "metadata": {"name": "workers", "uid": "pool", "resourceVersion": "9"},
        "spec": {"templateRef": {"kind": "AWSNodeTemplate", "name": "default"}}
    }))
    .unwrap()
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

pub(super) fn second_worker(mut second: NodeInstance, mut other: Node) -> (NodeInstance, Node) {
    second.metadata.name = Some("worker-b".into());
    second.metadata.uid = Some("worker-b-uid".into());
    other.metadata.name = Some("node-b".into());
    other.metadata.uid = Some("node-b-uid".into());
    other.spec.as_mut().unwrap().provider_id = Some("example:///two".into());
    let status = second.status.as_mut().unwrap();
    status.node_name = other.metadata.name.clone();
    status.provider_id = other.spec.as_ref().unwrap().provider_id.clone();
    (second, other)
}

pub(super) fn drift_waiting(ni: &NodeInstance) -> Waiting {
    let since = Timestamp::now() - VALIDATION_DELAY;
    Waiting::from([(Drifted, HashMap::from([(ni.uid().unwrap(), since)]))])
}

pub(super) fn candidate<'a>(ni: &'a NodeInstance, node: &'a Node, now: Timestamp) -> Candidate<'a> {
    Candidate {
        ni,
        node,
        node_name: node.metadata.name.as_deref().unwrap(),
        id: candidate::id(ni).unwrap(),
        idle: now,
        busy: false,
        last_activity: now,
        validating_since: now,
    }
}

pub(super) fn workload() -> Pod {
    serde_json::from_value(json!({
        "metadata":{"namespace":"default","name":"api","labels":{"app":"api"},
            "ownerReferences":[{"kind":"ReplicaSet","name":"api","uid":"rs","apiVersion":"apps/v1","controller":true}]},
        "spec":{"nodeName":"node","containers":[{"name":"api","resources":{"requests":{"cpu":"1"}}}]}
    })).unwrap()
}

pub(super) fn ready_pool() -> NodePool {
    let mut pool = pool();
    pool.metadata.generation = Some(1);
    pool.spec.disruption_rules[0].reasons = vec![Drifted.into()];
    set_ready(
        &mut pool.status.get_or_insert_default().conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    pool
}

pub(super) fn destination(name: &str) -> Node {
    serde_json::from_value(json!({
        "metadata":{"name":name}, "spec":{},
        "status":{"conditions":[{"type":"Ready","status":"True"}],
        "allocatable":{"cpu":"2","memory":"4Gi","pods":"10"}}
    }))
    .unwrap()
}

pub(super) fn drifted_worker() -> (NodeInstance, Node) {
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

pub(super) fn source() -> (NodeInstance, Node, AWSProvider, AWSNodeTemplate) {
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

pub(super) fn controller(
    reply: impl Fn(Method, &str, Value) -> Result<Value, StatusCode> + Send + Sync + 'static,
) -> Controller {
    controller_with_uri(move |method, uri, body| reply(method, uri.path(), body))
}

pub(super) fn controller_with_uri(
    reply: impl Fn(Method, &http::Uri, Value) -> Result<Value, StatusCode> + Send + Sync + 'static,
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
            let (status, value) = match reply(parts.method, &parts.uri, input) {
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
        queue: HashMap::new(),
        kind: "AWSNodeTemplate".into(),
    }
}

pub(super) fn planner(
    c: &Controller,
    provider: impl Into<Arc<AWSProvider>>,
    template: Option<AWSNodeTemplate>,
) -> Planner<AWSProvider, impl Simulator + ReplacementWriter> {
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
    Planner::new(client.clone(), Api::all(client), provider, scheduler)
}

#[tokio::test]
async fn rejected_node_revalidates_while_the_next_node_uses_the_slot() {
    let (first, node) = worker();
    let (second, other) = second_worker(first.clone(), node.clone());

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
    let mut planner = planner(&c, test_provider(), None);
    let mut waiting = Waiting::default();
    c.scan(&mut waiting, &mut planner).await.unwrap();
    for start in waiting.get_mut(&Empty).unwrap().values_mut() {
        *start = Timestamp::now() - VALIDATION_DELAY;
    }
    for path in ["/api/v1/nodes/node", "/api/v1/nodes/node-b"] {
        c.scan(&mut waiting, &mut planner).await.unwrap();
        let reserved = attempts.try_recv().unwrap();
        assert_eq!(reserved.as_array().unwrap().len(), 1);
        assert_eq!(attempts.try_recv().unwrap(), path);
        assert_eq!(attempts.try_recv().unwrap(), json!([]));
        assert!(attempts.try_recv().is_err());
    }
}

#[test]
fn pod_activity_tracks_short_jobs_without_counting_heartbeats() {
    let activity = Activity::default();
    let (store, mut writer) = reflector::store();
    let mut pod = workload();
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
    assert!(!waiting.contains_key(&Empty));

    let empty = Snapshot::new(&instances, &nodes, &[]);
    empty.select(&active, &activity, &mut waiting, Timestamp::now());
    assert_eq!(waiting[&Empty].len(), 1);
    activity.nominate(HashSet::from(["node".into()]));
    empty.select(&active, &activity, &mut waiting, Timestamp::now());
    assert!(!waiting.contains_key(&Empty));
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
            .take(Empty)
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

#[test]
fn empty_and_drifted_keep_independent_validation_times() {
    let (ni, node) = drifted_worker();
    let nodes = [Arc::new(node)];
    let instances = [Arc::new(ni)];
    let mut pool = ready_pool();
    pool.spec.consolidate_after = "0s".into();
    pool.spec.disruption_rules[0].reasons.push(Empty.into());
    let pools = [Arc::new(pool)];
    let active = active_pools(&pools);
    let activity = Activity::default();
    let mut waiting = Waiting::default();
    let now = Timestamp::now();
    let pods = [Arc::new(workload())];
    Snapshot::new(&instances, &nodes, &pods).select(&active, &activity, &mut waiting, now);
    let snapshot = Snapshot::new(&instances, &nodes, &[]);
    let mut selected = snapshot.select(&active, &activity, &mut waiting, now + VALIDATION_DELAY);
    assert!(selected.take(Empty).is_empty());
    assert_eq!(selected.take(Drifted)["workers"].len(), 1);
    assert_eq!(waiting[&Empty].len(), 1);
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
        remaining(&Empty, &rules, &records, |_| false, now).unwrap(),
        0
    );
    let later = "2026-12-22T01:20:00Z".parse().unwrap();
    assert_eq!(
        remaining(&Empty, &rules, &records, |id| id == "old", later).unwrap(),
        0
    );
    assert_eq!(
        remaining(&Empty, &rules, &records, |_| false, later).unwrap(),
        1
    );
    prune(&rules, &mut records, |_| false, later);
    assert_eq!(records.len(), 2);
    let end = "2026-12-22T09:00:00Z".parse().unwrap();
    assert_eq!(
        remaining(&Empty, &rules[1..], &records, |_| false, end).unwrap(),
        0
    );
    prune(&rules[1..], &mut records, |_| false, end);
    assert!(records.is_empty());
}

#[test]
fn all_enables_every_strategy_and_shares_one_budget() {
    let mut pool = ready_pool();
    let rule = &mut pool.spec.disruption_rules[0];
    rule.reasons = vec![DisruptionRuleReason::All];
    rule.node_budget = 3;
    for reason in strategy::ORDER {
        assert!(
            strategy::Strategy::active(reason, &pool).is_some(),
            "{reason:?}"
        );
    }
    let rules = &pool.spec.disruption_rules;
    let mut records = serde_json::from_value::<Vec<DisruptionRecord>>(json!([
        {"providerID":"empty", "reason":"Empty", "startedAt":"2026-12-22T01:00:00Z"},
        {"providerID":"drifted", "reason":"Drifted", "startedAt":"2026-12-22T01:01:00Z"}
    ]))
    .unwrap();
    let now = "2026-12-22T01:02:00Z".parse().unwrap();
    for reason in strategy::ORDER {
        let slots = remaining(&reason, rules, &records, |_| false, now).unwrap();
        assert_eq!(slots, 1, "{reason:?}");
    }
    prune(rules, &mut records, |_| false, now);
    assert_eq!(records.len(), 2);
}

#[test]
fn invalid_maintenance_schedule_identifies_the_rule_and_field() {
    let mut rules = pool().spec.disruption_rules;
    let mut scheduled = rules[0].clone();
    scheduled.duration = Some("1h".into());
    scheduled.schedule = Some("0 9 * * *".into());
    scheduled.time_zone = "unknown".into();
    rules.push(scheduled);
    let error =
        |rules: &[_]| remaining(&Empty, rules, &[], |_| false, Timestamp::now()).unwrap_err();
    assert!(matches!(error(&rules), (1, RuleError::TimeZone(_))));
    rules[1].time_zone = "UTC".into();
    rules[1].schedule = Some("0 99 * * *".into());
    assert!(matches!(error(&rules), (1, RuleError::Schedule(_))));
}

#[test]
fn a_rotation_requires_budget_for_every_source() {
    let mut pool = pool();
    pool.spec.disruption_rules[0].reasons = vec![Empty.into(), Drifted.into()];
    let (ni, node) = worker();
    let (second, other) = second_worker(ni.clone(), node.clone());
    let now = Timestamp::now();
    let snapshot = Snapshot::new(&[], &[], &[]);
    let candidates = vec![candidate(&ni, &node, now), candidate(&second, &other, now)];
    let plan = |pool: &NodePool, reason| budget::plan(pool, reason, candidates.clone(), &snapshot);
    assert_eq!(plan(&pool, Empty).candidates.len(), 1);
    assert!(plan(&pool, Drifted).reservations.is_empty());
    pool.spec.disruption_rules[0].node_budget = 2;
    assert_eq!(plan(&pool, Drifted).reservations.len(), 2);
}
