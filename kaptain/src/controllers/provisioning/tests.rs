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
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_instance::PowerState;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodeInstance, NodePool};
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher::Event;
use kube::runtime::{reflector, watcher};
use kube::{Api, Client, ResourceExt};
use tokio::sync::{Mutex, OnceCell, mpsc};
use tokio::time::{Instant, interval};

use super::submission::{Pending, acknowledge, build, current_nominations};
use super::{
    Activity, CandidateResolver, Capacity, InstanceCatalog, PlacementMode, PodRequests,
    Provisioner, ReplacementWriter, Scheduler, Simulator, Writer, batcher, capacity, pod,
    selection,
};
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::conditions::{
    FAILED, INITIALIZED, LAUNCHED, REGISTERED, STATUS_FALSE, STATUS_TRUE, set_condition, set_ready,
};
use crate::controllers::instance_type::PoolResources;
use crate::controllers::nomination::{ATTEMPT, FINALIZER, NOMINATED_PODS};
use crate::controllers::tests::synced;
use crate::labels::LABEL_NODE_POOL;
use crate::model::instance_type::InstanceType;
use crate::model::resources::{RESOURCE_CPU, RESOURCE_MEMORY, RESOURCE_PODS};
use crate::runtime::{SharedStore, WatchedResource};
use crate::scheduling::{PlannedNode, PoolView};

pub(in crate::controllers) fn test_simulator<C: InstanceCatalog>(
    resolver: CandidateResolver<C>,
    pods: SharedStore<Pod>,
    nodes: SharedStore<Node>,
    pools: SharedStore<NodePool>,
    instances: SharedStore<NodeInstance>,
    api: Api<NodeInstance>,
    activity: Activity,
) -> impl Simulator + ReplacementWriter {
    Scheduler {
        resolver,
        provisioner: Arc::new(Provisioner {
            pods,
            nodes,
            pools,
            instances,
            activity,
            daemon_sets: synced([]),
            writer: Mutex::new(Writer::new(api)),
        }),
    }
}

fn unschedulable(name: &str) -> Pod {
    let mut pod: Pod = serde_saphyr::from_str(
        r#"
metadata:
  namespace: default
spec:
  containers: []
status:
  phase: Pending
  conditions:
    - type: PodScheduled
      status: "False"
      reason: Unschedulable
"#,
    )
    .unwrap();
    pod.metadata.name = Some(name.into());
    pod
}

#[test]
fn only_current_unschedulable_pods_survive_batching() {
    let (store, mut writer) = reflector::store();
    let mut batch = Vec::new();
    for name in [
        "pending",
        "bound",
        "deleted",
        "gated",
        "nominated",
        "daemon",
        "mirror",
        "new",
    ] {
        let mut pod = unschedulable(name);
        batch.push(ObjectRef::from_obj(&pod));
        match name {
            "bound" => pod.spec.as_mut().unwrap().node_name = Some("node".into()),
            "deleted" => continue,
            "gated" => pod.spec.as_mut().unwrap().scheduling_gates = Some(vec![Default::default()]),
            "nominated" => pod.status.as_mut().unwrap().nominated_node_name = Some("node".into()),
            "daemon" => {
                pod.metadata.owner_references = Some(vec![OwnerReference {
                    controller: Some(true),
                    kind: "DaemonSet".into(),
                    ..Default::default()
                }])
            }
            "mirror" => {
                pod.metadata.annotations =
                    Some([("kubernetes.io/config.mirror".into(), "hash".into())].into())
            }
            "new" => pod.status.as_mut().unwrap().conditions = None,
            _ => {}
        }
        writer.apply_watcher_event(&Event::Apply(pod));
    }
    let pods = store.state();
    let selection = selection::select(&pods, &[], batch, Timestamp::UNIX_EPOCH);
    assert_eq!(selection.pending.len(), 1);
    assert_eq!(
        selection.pending[0].metadata.name.as_deref(),
        Some("pending")
    );
}

async fn collect_batch(keys: impl IntoIterator<Item = ObjectRef<Pod>>) -> (usize, Duration) {
    let (tx, mut rx) = mpsc::channel(super::TRIGGER_BUFFER);
    let start = Instant::now();
    let send = async {
        let mut arrivals = interval(Duration::from_millis(500));
        for key in keys {
            arrivals.tick().await;
            tx.send(key).await.unwrap();
        }
    };
    let (batch, ()) = tokio::join!(batcher::next(&mut rx), send);
    (batch.unwrap().len(), start.elapsed())
}

#[tokio::test(start_paused = true)]
async fn only_new_namespaced_names_extend_the_idle_window() {
    let keys = ["default", "ci", "ci"].map(|ns| ObjectRef::new("worker").within(ns));
    let batch = collect_batch(keys).await;
    assert_eq!(batch, (2, Duration::from_millis(1500)));
}

#[tokio::test(start_paused = true)]
async fn continuous_arrivals_cannot_starve_a_batch() {
    let batch = collect_batch((0..20).map(|n| ObjectRef::new(&n.to_string()).within("ci"))).await;
    assert_eq!(batch, (20, Duration::from_secs(10)));
}

fn in_flight(names: &str) -> NodeInstance {
    let mut instance: NodeInstance = serde_saphyr::from_str(
        r#"
metadata:
  name: worker
  generation: 1
spec:
  templateRef: {kind: AWSNodeTemplate, name: default}
  requirements: []
"#,
    )
    .unwrap();
    instance.metadata.creation_timestamp = Some(Time(Timestamp::UNIX_EPOCH));
    instance.metadata.annotations =
        Some([("kaptain.sh/nominated-pods".into(), names.into())].into());
    instance
}

#[tokio::test]
async fn pod_watch_recovery_discards_stale_triggers() {
    let pod = unschedulable("job");
    let key = ObjectRef::from_obj(&pod);
    let (store, writer) = reflector::store();
    let (pods, observe) = SharedStore::track(store);
    let events = stream::iter([
        Ok(Event::Init),
        Ok(Event::InitApply(pod)),
        Ok(Event::InitDone),
        Err(watcher::Error::NoResourceVersion),
        Ok(Event::Init),
        Ok(Event::InitDone),
    ]);
    let mut watch = pin!(reflector(writer, events).inspect(observe));
    for _ in 0..3 {
        watch.next().await.unwrap().unwrap();
    }
    assert!(
        pods.ready()
            .await
            .unwrap()
            .get(&key)
            .is_some_and(|pod| pod::provisionable(&pod))
    );
    assert!(watch.next().await.unwrap().is_err());
    assert!(pods.ready().await.is_err());
    watch.next().await.unwrap().unwrap();
    assert!(pods.ready().await.is_err());
    watch.next().await.unwrap().unwrap();
    assert!(pods.ready().await.unwrap().get(&key).is_none());
}

#[test]
fn competing_nominations_block_creation_but_have_no_unique_reservation() {
    let (pods, mut writer) = reflector::store();
    let mut keys = Vec::new();
    for (ns, name) in [("default", "job-1"), ("ci", "job-2"), ("ci", "job-1")] {
        let mut pod = unschedulable(name);
        pod.metadata.namespace = Some(ns.into());
        keys.push(ObjectRef::from_obj(&pod));
        writer.apply_watcher_event(&Event::Apply(pod));
    }
    let (instances, mut writer) = reflector::store();
    let pods = pods.state();
    let select = |instances: &[Arc<NodeInstance>]| {
        let selection = selection::select(&pods, instances, keys.clone(), Timestamp::UNIX_EPOCH);
        (
            selection
                .pending
                .iter()
                .map(|pod| ObjectRef::from_obj(*pod))
                .collect::<Vec<_>>(),
            selection.nominated,
        )
    };
    let mut node = in_flight("default/job-1,ci/job-2,ci/job-2");
    writer.apply_watcher_event(&Event::Init);
    writer.apply_watcher_event(&Event::InitApply(node.clone()));
    writer.apply_watcher_event(&Event::InitDone);
    let (pending, nominated) = select(&instances.state());
    assert_eq!(pending, keys[2..]);
    assert_eq!(nominated, 2);

    node.metadata.name = Some("other".into());
    writer.apply_watcher_event(&Event::Apply(node.clone()));
    let job = unschedulable("job-1");
    let current = instances.state();
    assert_eq!(select(&current), (keys[2..].to_vec(), 2));
    assert_eq!(
        selection::reservations(&current, Timestamp::UNIX_EPOCH).reservation(&job),
        None
    );
    writer.apply_watcher_event(&Event::Delete(node));
    assert_eq!(
        selection::reservations(&instances.state(), Timestamp::UNIX_EPOCH).reservation(&job),
        Some("worker")
    );
    writer.apply_watcher_event(&Event::Init);
    writer.apply_watcher_event(&Event::InitDone);
    assert_eq!(select(&instances.state()).0.len(), 3);
}

#[test]
fn uncertain_status_keeps_the_nomination_until_confirmed_or_expired() {
    let (pods, mut writer) = reflector::store();
    let pod = unschedulable("job");
    let key = ObjectRef::from_obj(&pod);
    writer.apply_watcher_event(&Event::Apply(pod));
    let (instances, mut writer) = reflector::store();
    let mut node = in_flight("default/job");
    let mut nominated = |node: &NodeInstance, elapsed| {
        let now = Timestamp::from_second(elapsed).unwrap();
        writer.apply_watcher_event(&Event::Apply(node.clone()));
        selection::select(&pods.state(), &instances.state(), vec![key.clone()], now).nominated
    };
    assert_eq!(nominated(&node, 0), 1);
    node.status.get_or_insert_default().power_state = Some(PowerState::Unknown);
    assert_eq!(nominated(&node, 10), 1);
    for (condition, status, generation, count) in [
        (LAUNCHED, STATUS_FALSE, Some(1), 1),
        (REGISTERED, STATUS_FALSE, Some(1), 1),
        (FAILED, STATUS_TRUE, None, 1),
        (FAILED, STATUS_TRUE, Some(0), 1),
        (FAILED, STATUS_TRUE, Some(1), 0),
        (INITIALIZED, STATUS_TRUE, Some(1), 0),
    ] {
        let conditions = &mut node.status.as_mut().unwrap().conditions;
        conditions.clear();
        set_condition(
            conditions,
            condition,
            status,
            condition,
            String::new(),
            1,
            &Time(Timestamp::UNIX_EPOCH),
        );
        conditions[0].observed_generation = generation;
        assert_eq!(nominated(&node, 20), count);
    }
    node.status = None;
    assert_eq!(nominated(&node, 900), 0);
    // Preparing templates spans the deadline, before a Fleet attempt exists.
    node.finalizers_mut().push(FINALIZER.into());
    assert_eq!(nominated(&node, 901), 1);

    node.annotations_mut()
        .insert(ATTEMPT.into(), "pending".into());
    node.metadata.deletion_timestamp = Some(Time(Timestamp::UNIX_EPOCH));
    assert_eq!(nominated(&node, 901), 1);
    node.metadata.deletion_timestamp = None;
    set_condition(
        &mut node.status.get_or_insert_default().conditions,
        LAUNCHED,
        STATUS_TRUE,
        LAUNCHED,
        String::new(),
        1,
        &Time(Timestamp::from_second(1000).unwrap()),
    );
    assert_eq!(nominated(&node, 1001), 1);
    assert_eq!(nominated(&node, 1900), 0);
    set_condition(
        &mut node.status.as_mut().unwrap().conditions,
        REGISTERED,
        STATUS_TRUE,
        REGISTERED,
        String::new(),
        1,
        &Time(Timestamp::from_second(1300).unwrap()),
    );
    assert_eq!(nominated(&node, 1900), 1);
    assert_eq!(nominated(&node, 3100), 0);
}

fn worker() -> Arc<Node> {
    Arc::new(
        serde_saphyr::from_str(
            r#"
metadata:
  name: registered
  labels: {kaptain.sh/nodepool: workers}
spec: {providerID: test://worker}
status:
  conditions: [{type: Ready, status: "True"}]
  allocatable: {cpu: 1800m, memory: 7Gi, pods: "10"}
"#,
        )
        .unwrap(),
    )
}

fn job() -> Pod {
    let mut job = unschedulable("job");
    job.spec = Some(
        serde_saphyr::from_str(
            "containers: [{name: app, resources: {requests: {cpu: 500m, memory: 1Gi}}}]",
        )
        .unwrap(),
    );
    job
}

#[tokio::test]
async fn registration_keeps_daemon_reservation_until_binding() {
    let now = Timestamp::UNIX_EPOCH;
    let mut instance = in_flight("default/job,default/job");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    instance.status = Some(serde_saphyr::from_str(
        "providerID: test://worker\ncapacity: {cpu: '2', memory: 8Gi}\nallocatable: {cpu: 1900m, memory: 7Gi, pods: '10'}"
    ).unwrap());
    instance.spec.requests = serde_saphyr::from_str("{cpu: 600m, memory: 1Gi, pods: '2'}").unwrap();
    let instances = [Arc::new(instance)];
    let pods = [Arc::new(job())];
    let selection = selection::select(&pods, &instances, vec![], now);
    let mut cache = PodRequests::default();
    let before = Capacity::snapshot(&[], &instances, &selection, now, &[], &mut cache).await;
    let free = &before.in_flight["worker"];
    assert_eq!(
        (
            free[RESOURCE_CPU],
            free[RESOURCE_MEMORY],
            free[RESOURCE_PODS]
        ),
        (1300, 6 << 30, 8)
    );

    let ds: DaemonSet = serde_saphyr::from_str(
        r#"
metadata: {namespace: system, name: agent}
spec:
  selector: {}
  template:
    spec:
      nodeSelector: {kaptain.sh/nodepool: workers}
      containers: [{name: agent, resources: {requests: {cpu: 100m}}}]
"#,
    )
    .unwrap();
    let mut other = ds.clone();
    other.metadata.name = Some("other".into());
    other
        .spec
        .as_mut()
        .unwrap()
        .template
        .spec
        .as_mut()
        .unwrap()
        .node_name = Some("elsewhere".into());
    let sets = [Arc::new(ds), Arc::new(other)];
    let agent: Pod = serde_saphyr::from_str(r#"
metadata:
  namespace: system
  name: agent-a
  ownerReferences: [{apiVersion: apps/v1, kind: DaemonSet, name: agent, controller: true, uid: ignored}]
spec:
  nodeName: registered
  containers: [{name: agent, resources: {requests: {cpu: 150m}}}]
"#).unwrap();
    let nodes = [worker()];
    let with_agent = [pods[0].clone(), Arc::new(agent)];
    for (snapshot, cpu) in [(pods.as_slice(), 1200), (with_agent.as_slice(), 1150)] {
        let selection = selection::select(snapshot, &instances, vec![], now);
        let capacity =
            Capacity::snapshot(&nodes, &instances, &selection, now, &sets, &mut cache).await;
        assert_eq!(capacity.pools, before.pools);
        assert!(capacity.in_flight.is_empty());
        let free = &capacity.nodes["registered"];
        assert_eq!((free[RESOURCE_CPU], free[RESOURCE_PODS]), (cpu, 8));
    }
}

#[tokio::test]
async fn binding_during_a_batch_charges_the_pod_once_and_refreshes_requests() {
    let now = Timestamp::UNIX_EPOCH;
    let (pods, mut writer) = reflector::store();
    let mut job = job();
    writer.apply_watcher_event(&Event::Apply(job.clone()));
    let pending = pods.state();
    let mut failed = job.clone();
    failed.status.as_mut().unwrap().phase = Some("Failed".into());
    let mut instance = in_flight("default/job");
    instance.status.get_or_insert_default().node_name = Some("registered".into());
    let instances = [Arc::new(instance)];
    let nodes = [worker()];
    let mut cache = PodRequests::default();

    job.spec.as_mut().unwrap().node_name = Some("registered".into());
    writer.apply_watcher_event(&Event::Apply(job.clone()));
    let bound = pods.state();
    job.spec.as_mut().unwrap().resources =
        Some(serde_saphyr::from_str("requests: {cpu: 800m}").unwrap());
    writer.apply_watcher_event(&Event::Apply(job.clone()));
    let resized = pods.state();
    job.status.as_mut().unwrap().phase = Some("Succeeded".into());
    writer.apply_watcher_event(&Event::Apply(job));

    for (snapshot, expected) in [
        (pending, (1300, 9)),
        (vec![Arc::new(failed)], (1800, 10)),
        (bound.clone(), (1300, 9)),
        (bound, (1300, 9)),
        (resized, (1000, 9)),
        (pods.state(), (1800, 10)),
    ] {
        let selection = selection::select(&snapshot, &instances, vec![], now);
        let capacity =
            Capacity::snapshot(&nodes, &instances, &selection, now, &[], &mut cache).await;
        let free = &capacity.nodes["registered"];
        assert_eq!((free[RESOURCE_CPU], free[RESOURCE_PODS]), expected);
    }
}

#[tokio::test]
async fn planned_quota_survives_a_restart_until_actual_capacity_is_known() {
    let mut instance = in_flight("default/job");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    instance.spec.requirements = serde_saphyr::from_str(
        "[{key: kaptain.sh/instance-memory, operator: Lte, values: ['8192']}]",
    )
    .unwrap();
    let limits = serde_saphyr::from_str("{cpu: '4', memory: 16Gi}").unwrap();
    let mut reservations = capacity::ReservationCache::default();
    let mut remaining = async |instance: &NodeInstance| {
        let pools =
            capacity::pool_usage(&[], &[Arc::new(instance.clone())], &mut reservations).await;
        let budget = pools["workers"].remaining(Some(&limits)).unwrap();
        (budget.cores, budget.memory_mib)
    };
    assert_eq!(remaining(&instance).await, (0, 0));
    for (value, expected) in [
        ("invalid", (0, 0)),
        (r#"{"cpu":"0","memory":"4Gi"}"#, (0, 12288)),
        (r#"{"cpu":"2","memory":"-1Mi"}"#, (2, 0)),
        (r#"{"cpu":"2","memory":"7577Mi"}"#, (2, 16384 - 7577)),
    ] {
        instance
            .annotations_mut()
            .insert(capacity::PLANNED_CAPACITY.into(), value.into());
        assert_eq!(remaining(&instance).await, expected);
    }
    instance.status.get_or_insert_default().capacity =
        serde_saphyr::from_str("{cpu: '1', memory: 4Gi}").unwrap();
    assert_eq!(remaining(&instance).await, (3, 12288));
}

#[tokio::test]
async fn next_window_counts_new_pool_usage_without_double_charging_registration() {
    let limits = serde_saphyr::from_str("{nodes: 2, cpu: '4'}").unwrap();
    let mut instance = in_flight("default/job");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    instance
        .annotations_mut()
        .insert(capacity::PLANNED_CAPACITY.into(), r#"{"cpu":"2"}"#.into());
    let mut instances = [Arc::new(instance)];
    let remaining = |usage: &PoolResources| {
        let budget = usage.remaining(Some(&limits)).unwrap();
        (budget.nodes, budget.cores)
    };
    let mut reservations = capacity::ReservationCache::default();
    let first = capacity::pool_usage(&[], &instances, &mut reservations).await;
    assert_eq!(remaining(&first["workers"]), (1, 2));
    let mut nodes = [worker()];
    Arc::make_mut(&mut nodes[0])
        .status
        .as_mut()
        .unwrap()
        .capacity = Some(serde_saphyr::from_str("{cpu: '1'}").unwrap());
    let next = capacity::pool_usage(&nodes, &instances, &mut reservations).await;
    assert_eq!(remaining(&next["workers"]), (0, 1));

    Arc::make_mut(&mut instances[0])
        .status
        .get_or_insert_default()
        .node_name = Some("registered".into());
    let registered = capacity::pool_usage(&nodes, &instances, &mut reservations).await;
    assert_eq!(remaining(&registered["workers"]), (1, 3));
}

#[tokio::test]
async fn stopped_and_deleting_instances_hold_quota_until_release() {
    let mut instance = in_flight("");
    instance.metadata.labels = Some([(LABEL_NODE_POOL.into(), "workers".into())].into());
    for (state, counted) in [
        (PowerState::Stopped, true),
        (PowerState::Terminating, true),
        (PowerState::Terminated, false),
    ] {
        instance.status.get_or_insert_default().power_state = Some(state);
        if state == PowerState::Terminating {
            instance.metadata.deletion_timestamp = Some(Time(Timestamp::UNIX_EPOCH));
        }
        let snapshot = Capacity::snapshot(
            &[],
            &[Arc::new(instance.clone())],
            &selection::Selection::default(),
            Timestamp::UNIX_EPOCH,
            &[],
            &mut PodRequests::default(),
        )
        .await;
        assert_eq!(snapshot.pools.contains_key("workers"), counted);
        assert!(snapshot.in_flight.is_empty());
    }
}

#[tokio::test]
async fn resident_anti_affinity_applies_across_the_domain_even_after_cordon() {
    let mut cordoned = worker();
    let node = Arc::make_mut(&mut cordoned);
    node.metadata.name = Some("cordoned".into());
    node.spec = Some(serde_saphyr::from_str("unschedulable: true").unwrap());
    let nodes = [cordoned, worker()];
    let resident: Pod = serde_saphyr::from_str(
        r#"
metadata: {name: resident, namespace: default}
spec:
  nodeName: cordoned
  containers: []
  affinity:
    podAntiAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - topologyKey: kaptain.sh/nodepool
          namespaces: [default]
          namespaceSelector: {matchLabels: {team: backend}}
          labelSelector: {matchLabels: {app: web}}
"#,
    )
    .unwrap();
    let mut web = unschedulable("web");
    web.metadata.labels = Some([("app".into(), "web".into())].into());
    let mut other = web.clone();
    other.metadata.namespace = Some("other".into());
    let api = unschedulable("api");
    let pods = [Arc::new(resident)];
    let now = Timestamp::UNIX_EPOCH;
    let selection = selection::select(&pods, &[], vec![], now);
    let mut capacity = Capacity::snapshot(
        &nodes,
        &[],
        &selection,
        now,
        &[],
        &mut PodRequests::default(),
    )
    .await;
    let result = capacity.place(&[&web, &other, &api], &nodes, &[]).await;
    assert_eq!(
        (result.ready, result.deferred, result.unplaced.len()),
        (1, 1, 1)
    );
    assert_eq!(result.unplaced[0].0, &web);
    assert_eq!(capacity.nodes["registered"][RESOURCE_PODS], 9);
}

fn watched<K: WatchedResource>(
    initial: impl IntoIterator<Item = K>,
) -> (SharedStore<K>, impl FnMut(Event<K>)) {
    let (store, mut writer) = reflector::store();
    let (store, mut observe) = SharedStore::track(store);
    let mut apply = move |event| {
        writer.apply_watcher_event(&event);
        observe(&Ok(event));
    };
    apply(Event::Init);
    for obj in initial {
        apply(Event::InitApply(obj));
    }
    apply(Event::InitDone);
    (store, apply)
}

#[tokio::test]
async fn recheck_rejects_changed_requests_binding_and_new_nominations() {
    let pod = job();
    let (store, mut apply) = watched([pod.clone()]);
    let empty = HashMap::new();
    let key = "default/job";
    assert_eq!(
        current_nominations(&store, &[&pod], &empty)
            .await
            .as_deref(),
        Some(key)
    );
    let reserved = HashMap::from([(key.into(), i64::MAX)]);
    assert!(
        current_nominations(&store, &[&pod], &reserved)
            .await
            .is_none()
    );

    let mut changed = pod.clone();
    changed.spec.as_mut().unwrap().containers[0].resources =
        Some(serde_saphyr::from_str("{requests: {cpu: '2'}}").unwrap());
    apply(Event::Apply(changed));
    assert!(current_nominations(&store, &[&pod], &empty).await.is_none());
    let mut bound = pod.clone();
    bound.spec.as_mut().unwrap().node_name = Some("worker".into());
    apply(Event::Apply(bound));
    assert!(current_nominations(&store, &[&pod], &empty).await.is_none());
}

#[test]
fn node_status_changes_only_invalidate_usage_when_quota_inputs_change() {
    let before = worker();
    let mut after = (*before).clone();
    after.metadata.resource_version = Some("2".into());
    after.status.as_mut().unwrap().conditions = None;
    assert!(capacity::same_node_usage(&before, &after));
    after.status.as_mut().unwrap().capacity = Some(serde_saphyr::from_str("{cpu: '2'}").unwrap());
    assert!(!capacity::same_node_usage(&before, &after));
}

#[tokio::test]
async fn submission_retries_stale_preparation_and_rechecks_quota_between_windows() {
    let pool: NodePool = serde_saphyr::from_str(
        "metadata: {name: workers}\nspec:\n  templateRef: {kind: AWSNodeTemplate, name: default}\n  limits: {cpu: '18'}",
    ).unwrap();
    let pools = [PoolView {
        pool: &pool,
        types: &[InstanceType::test_machine()],
        budget: Default::default(),
        indices: &[(0, 0)],
        index: &OnceCell::new(),
        overhead: None,
    }];
    let (pods, _) = watched((0..18).map(|i| unschedulable(&format!("job-{i}"))));
    let jobs = pods.ready().await.unwrap().state();
    let plans: Vec<_> = jobs
        .iter()
        .map(|pod| PlannedNode::single_pod(pools[0], pod))
        .collect();

    let (pool_store, mut pool_writer) = reflector::store();
    pool_writer.apply_watcher_event(&Event::Init);
    pool_writer.apply_watcher_event(&Event::InitApply(pool.clone()));
    let (instances, mut apply_instance) = watched([]);
    let mut node = (*worker()).clone();
    node.status.as_mut().unwrap().capacity = Some(serde_saphyr::from_str("{cpu: '1'}").unwrap());
    let (nodes, mut apply_node) = watched([node.clone()]);

    // Release one core during the first window. Only one more plan can fit in the second.
    let mut release = Some(Event::Delete(node));
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        if let Some(event) = release.take() {
            apply_node(event);
        }
        let response = http::Response::new(request.into_body());
        std::future::ready(Ok::<_, std::convert::Infallible>(response))
    });
    let mut provisioner = Provisioner {
        pods,
        daemon_sets: watched([]).0,
        pools: SharedStore::track(pool_store).0,
        instances,
        nodes,
        activity: Activity::default(),
        writer: Mutex::new(Writer::new(Api::all(Client::new(service, "default")))),
    };
    {
        // Pause prepare at the pool lookup. Another writer takes two cores, leaving 15.
        let mut submit = pin!(provisioner.submit(&plans, &pools));
        assert!(futures_util::poll!(&mut submit).is_pending());
        let mut other = in_flight("");
        other
            .labels_mut()
            .insert(LABEL_NODE_POOL.into(), "workers".into());
        other
            .annotations_mut()
            .insert(capacity::PLANNED_CAPACITY.into(), r#"{"cpu":"2"}"#.into());
        apply_instance(Event::Apply(other));
        pool_writer.apply_watcher_event(&Event::InitDone);
        submit.await;
    }
    let next = format!("default/{}", plans[16].pods[0].name_any());
    let snapshot = serde_json::to_string(&pool.spec).unwrap();
    let pending = &provisioner.writer.get_mut().pending;
    assert_eq!(pending.len(), 16);
    assert!(pending.values().any(|p| matches!(p,
        Pending::Created(ni, _) if ni.annotations()[NOMINATED_PODS] == next
            && ni.annotations()[NODE_POOL_SNAPSHOT] == snapshot
    )));
}

#[tokio::test]
async fn relocation_requires_ready_instances_even_before_node_name_is_recorded() {
    let nodes = [worker()];
    let mut instance = in_flight("");
    instance.status.get_or_insert_default().provider_id = Some("test://worker".into());
    let now = Timestamp::UNIX_EPOCH;
    let instances = [Arc::new(instance)];
    let mut selection = selection::reservations(&instances, now);
    let mut cache = PodRequests::default();
    let normal = Capacity::snapshot(&nodes, &instances, &selection, now, &[], &mut cache).await;
    assert!(normal.nodes.contains_key("registered"));
    selection.mode = PlacementMode::Relocate {
        sources: &["other"],
    };
    let moving = Capacity::snapshot(&nodes, &instances, &selection, now, &[], &mut cache).await;
    assert!(moving.nodes.is_empty());
    assert_eq!(normal.pools, moving.pools);
}

#[tokio::test]
async fn relocation_requires_room_for_every_draining_workload() {
    let mut source = worker();
    let node = Arc::make_mut(&mut source);
    node.metadata.name = Some("source".into());
    node.spec.as_mut().unwrap().provider_id = None;
    let nodes = [source, worker()];
    let mut deleting = in_flight("");
    deleting.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    deleting.status.get_or_insert_default().node_name = Some("draining".into());
    let instances = [Arc::new(deleting)];
    let now = Timestamp::UNIX_EPOCH;
    let mut selection = selection::reservations(&instances, now);
    selection.mode = PlacementMode::Relocate {
        sources: &["source"],
    };
    let mut capacity = Capacity::snapshot(
        &nodes,
        &instances,
        &selection,
        now,
        &[],
        &mut PodRequests::default(),
    )
    .await;
    let mut moving = job();
    moving.spec.as_mut().unwrap().node_name = Some("draining".into());
    let pods = [Arc::new(moving)];
    assert!(!capacity.nodes.contains_key("source"));
    assert!(capacity.reserve_draining(&nodes, &pods).await.is_some());
    assert_eq!(capacity.nodes["registered"][RESOURCE_CPU], 1300);
    capacity
        .nodes
        .get_mut("registered")
        .unwrap()
        .insert(RESOURCE_CPU.into(), 100);
    assert!(capacity.reserve_draining(&nodes, &pods).await.is_none());
}

#[tokio::test]
async fn provisioning_and_rotation_share_the_last_slot_before_the_watch_catches_up() {
    let mut pool: NodePool = serde_saphyr::from_str(
        "metadata: {name: workers, uid: pool, generation: 1}\nspec:\n  templateRef: {kind: AWSNodeTemplate, name: default}",
    ).unwrap();
    set_ready(
        &mut pool.status.get_or_insert_default().conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    let pending = unschedulable("pending");
    let mut bound = unschedulable("bound");
    bound.spec.as_mut().unwrap().node_name = Some("source".into());
    for (limit, rotation_first) in [
        ("nodes: 1", true),
        ("nodes: 1", false),
        ("cpu: '1'", false),
        ("memory: 1Gi", false),
    ] {
        pool.spec.limits = Some(serde_saphyr::from_str(limit).unwrap());
        let pools = [PoolView {
            pool: &pool,
            types: &[InstanceType::test_machine()],
            budget: Default::default(),
            indices: &[(0, 0)],
            index: &OnceCell::new(),
            overhead: None,
        }];
        let plans = [PlannedNode::single_pod(pools[0], &pending)];
        let replacement = build(&plans[0], &pools, "default/bound".into(), |_| false);
        let service = tower::service_fn(|request: http::Request<kube::client::Body>| {
            std::future::ready(Ok::<_, std::convert::Infallible>(http::Response::new(
                request.into_body(),
            )))
        });
        let mut provisioner = Provisioner {
            pods: synced([pending.clone(), bound.clone()]),
            nodes: synced([]),
            instances: synced([]),
            pools: synced([pool.clone()]),
            daemon_sets: synced([]),
            activity: Activity::default(),
            writer: Mutex::new(Writer::new(Api::all(Client::new(service, "default")))),
        };
        let replace =
            provisioner.submit_replacements::<AWSNodeTemplate>(&["source"], vec![replacement]);
        let provision = provisioner.submit(&plans, &pools);
        let accepted = if rotation_first {
            tokio::join!(biased; replace, provision).0
        } else {
            tokio::join!(biased; provision, replace).1
        };
        assert_eq!(accepted, rotation_first);
        assert_eq!(provisioner.writer.get_mut().pending.len(), 1);
    }
}

#[test]
fn only_own_confirmed_writes_preserve_the_submission_snapshot() {
    let (store, mut apply) = watched([]);
    let mut changes = store.changes();
    let mut instance = in_flight("default/job");
    instance.metadata.resource_version = Some("1".into());
    let created = Pending::Created(Arc::new(instance.clone()), Instant::now());
    let mut pending = HashMap::from([(instance.name_any(), created)]);
    apply(Event::Apply(instance.clone()));
    assert!(changes.all_known(|key| acknowledge(&mut pending, key)));
    assert!(pending.is_empty());

    pending.insert(
        instance.name_any(),
        Pending::Created(Arc::new(instance.clone()), Instant::now()),
    );
    instance.metadata.resource_version = Some("2".into());
    apply(Event::Apply(instance));
    assert!(!changes.all_known(|key| acknowledge(&mut pending, key)));
    apply(Event::InitDone);
    assert!(!changes.all_known(|_| true));
}
