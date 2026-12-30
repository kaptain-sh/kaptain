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
use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::aws::v1alpha1::AWSNodeTemplate;
use kaptain_api::core::v1alpha1::node_instance::PowerState;
use kaptain_api::core::v1alpha1::node_pool::PoolLifecycle;
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher::Event;
use kube::runtime::{reflector, watcher};
use kube::{Api, Client, Resource, ResourceExt};
use tokio::sync::{Mutex, OnceCell, mpsc};
use tokio::time::{Instant, interval};

use super::submission::{Pending, acknowledge, build, current_nominations};
use super::volume::VolumeStores;
use super::{
    Activity, CandidateResolver, InstanceCatalog, Provisioner, ReplacementWriter, Scheduler,
    Simulator, Writer, batcher, capacity, pod, selection,
};
use crate::controllers::NODE_POOL_SNAPSHOT;
use crate::controllers::conditions::{
    FAILED, INITIALIZED, LAUNCHED, REGISTERED, STATUS_FALSE, STATUS_TRUE, set_condition, set_ready,
};
use crate::controllers::nomination::{ATTEMPT, FINALIZER, NOMINATED_PODS};
use crate::controllers::tests::synced;
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_ZONE};
use crate::model::instance_type::{
    Capacity as MachineCapacity, CapacityType, HourlyPrice, InstanceType, Offering,
};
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
            cpu_baseline: None,
            pods,
            nodes,
            pools,
            instances,
            activity,
            daemon_sets: synced([]),
            volumes: VolumeStores::default(),
            writer: Mutex::new(Writer::new(api)),
        }),
    }
}

pub(super) fn unschedulable(name: &str) -> Pod {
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
    let pools = reflector::store().0;
    let selection = selection::select(&pods, &[], &pools, batch, Timestamp::UNIX_EPOCH);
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

pub(super) fn in_flight(names: &str) -> NodeInstance {
    let mut instance: NodeInstance = serde_saphyr::from_str(
        r#"
metadata:
  name: worker
  generation: 1
spec:
  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}
  requirements: []
"#,
    )
    .unwrap();
    instance.metadata.creation_timestamp = Some(Time(Timestamp::UNIX_EPOCH));
    instance.metadata.annotations = Some([(NOMINATED_PODS.into(), names.into())].into());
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
    let pools = reflector::store().0;
    let select = |instances: &[Arc<NodeInstance>]| {
        let selection = selection::select(
            &pods,
            instances,
            &pools,
            keys.clone(),
            Timestamp::UNIX_EPOCH,
        );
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
    assert!(
        selection::reservations(&current, &pools, Timestamp::UNIX_EPOCH)
            .reservation(&job)
            .is_none()
    );
    writer.apply_watcher_event(&Event::Delete(node));
    assert_eq!(
        selection::reservations(&instances.state(), &pools, Timestamp::UNIX_EPOCH)
            .reservation(&job)
            .and_then(|ni| ni.metadata.name.as_deref()),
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
    let pools = reflector::store().0;
    let mut nominated = |node: &NodeInstance, elapsed| {
        let now = Timestamp::from_second(elapsed).unwrap();
        writer.apply_watcher_event(&Event::Apply(node.clone()));
        selection::select(
            &pods.state(),
            &instances.state(),
            &pools,
            vec![key.clone()],
            now,
        )
        .nominated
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

pub(super) fn worker() -> Arc<Node> {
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

pub(super) fn job() -> Pod {
    let mut job = unschedulable("job");
    job.spec = Some(
        serde_saphyr::from_str(
            "containers: [{name: app, resources: {requests: {cpu: 500m, memory: 1Gi}}}]",
        )
        .unwrap(),
    );
    job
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

#[tokio::test]
async fn submission_retries_stale_preparation_and_rechecks_quota_between_windows() {
    let pool: NodePool = serde_saphyr::from_str(
        "metadata: {name: workers}\nspec:\n  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}\n  limits: {cpu: '18'}",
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
        cpu_baseline: Some("m5.large".into()),
        pods,
        daemon_sets: watched([]).0,
        volumes: VolumeStores::default(),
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
            && ni.spec.cpu_normalization_baseline.as_deref() == Some("m5.large")
    )));
}

fn ready_pool() -> NodePool {
    let mut pool: NodePool = serde_saphyr::from_str(
        "metadata: {name: workers, uid: pool, generation: 1}\nspec:\n  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}",
    ).unwrap();
    set_ready(
        &mut pool.status.get_or_insert_default().conditions,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    pool
}

fn test_provisioner(
    pods: impl IntoIterator<Item = Pod>,
    pools: SharedStore<NodePool>,
) -> Provisioner {
    let service = tower::service_fn(|request: http::Request<kube::client::Body>| {
        std::future::ready(Ok::<_, std::convert::Infallible>(http::Response::new(
            request.into_body(),
        )))
    });
    Provisioner {
        cpu_baseline: None,
        pods: synced(pods),
        nodes: synced([]),
        instances: synced([]),
        pools,
        daemon_sets: synced([]),
        volumes: VolumeStores::default(),
        activity: Activity::default(),
        writer: Mutex::new(Writer::new(Api::all(Client::new(service, "default")))),
    }
}

#[tokio::test]
async fn retiring_nomination_allows_one_launch_in_an_active_pool() {
    let pod = unschedulable("job");
    let active = ready_pool();
    let mut old = active.clone();
    old.metadata.name = Some("old".into());
    old.metadata.uid = Some("old-uid".into());
    let mut launching = in_flight("default/job");
    launching
        .owner_references_mut()
        .extend(old.controller_owner_ref(&()));
    let now = Timestamp::now();
    launching.metadata.creation_timestamp = Some(Time(now));
    let (pools, mut update) = watched([old.clone(), active.clone()]);
    let key = ObjectRef::from_obj(&pod);
    let mut provisioner = test_provisioner([pod], pools);
    provisioner.instances = synced([launching]);
    let pods = provisioner.pods.ready().await.unwrap().state();
    let instances = provisioner.instances().await.unwrap();
    let pools = provisioner.pools.ready().await.unwrap();
    let select = || selection::select(&pods, &instances, pools, vec![key.clone()], now);
    assert_eq!(select().nominated, 1);
    old.spec.lifecycle = PoolLifecycle::Retiring;
    update(Event::Apply(old));
    let selected = select();
    assert_eq!(selected.pending.len(), 1);

    let views = [PoolView {
        pool: &active,
        types: &[InstanceType::test_machine()],
        budget: Default::default(),
        indices: &[(0, 0)],
        index: &OnceCell::new(),
        overhead: None,
    }];
    let plans = [PlannedNode::single_pod(views[0], selected.pending[0])];
    // Retry before the watch sees the new instance. Its nomination must still win.
    provisioner.submit(&plans, &views).await;
    provisioner.submit(&plans, &views).await;
    assert_eq!(provisioner.writer.lock().await.pending.len(), 1);
}

#[tokio::test]
async fn provisioning_and_rotation_share_the_last_slot_before_the_watch_catches_up() {
    let mut pool = ready_pool();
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
        let provisioner =
            test_provisioner([pending.clone(), bound.clone()], synced([pool.clone()]));
        let replace =
            provisioner.submit_replacements::<AWSNodeTemplate>(&["source"], vec![replacement]);
        let provision = provisioner.submit(&plans, &pools);
        let accepted = if rotation_first {
            tokio::join!(biased; replace, provision).0
        } else {
            tokio::join!(biased; provision, replace).1
        };
        assert_eq!(accepted, rotation_first);
        assert_eq!(provisioner.writer.lock().await.pending.len(), 1);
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

struct PricedCatalog {
    types: Arc<[InstanceType]>,
    prices: HashMap<(&'static str, &'static str, CapacityType), HourlyPrice>,
}

impl InstanceCatalog for PricedCatalog {
    type Template = AWSNodeTemplate;
    type Snapshot = (
        Arc<[InstanceType]>,
        HashMap<(&'static str, &'static str, CapacityType), HourlyPrice>,
    );
    type Cached = ();

    async fn snapshot(&self, _: Option<&str>) -> Option<Self::Snapshot> {
        Some((self.types.clone(), self.prices.clone()))
    }

    fn resolve(
        snapshot: &Self::Snapshot,
        _: &Self::Template,
        _: Option<()>,
    ) -> Option<((), Arc<[InstanceType]>)> {
        Some(((), snapshot.0.clone()))
    }

    fn price(
        snapshot: &Self::Snapshot,
        instance_type: &str,
        zone: &str,
        capacity_type: CapacityType,
    ) -> Option<HourlyPrice> {
        snapshot
            .1
            .iter()
            .find(|&(&(m, z, c), _)| m == instance_type && z == zone && c == capacity_type)
            .map(|(_, &price)| price)
    }

    async fn record_interruption(&self, _: &str, _: &str, _: CapacityType) {}
}

fn priced_scheduler(pods: Vec<Pod>, source: &NodeInstance) -> Scheduler<PricedCatalog> {
    let mut template: AWSNodeTemplate = serde_saphyr::from_str(
        "metadata: {name: default, generation: 1}\nspec:\n  amiFamily: AL2023\n  amiSelectorTerms: [{id: ami-1}]\n  role: r\n  subnetSelectorTerms: [{id: s}]\n  securityGroupSelectorTerms: [{id: sg}]",
    )
    .unwrap();
    let mut ready = Vec::new();
    set_condition(
        &mut ready,
        "Ready",
        STATUS_TRUE,
        "",
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    template.status.get_or_insert_default().conditions = ready.clone();

    let mut pool: NodePool = serde_saphyr::from_str(
        "metadata: {name: workers, generation: 1}\nspec:\n  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}\n  requirements: [{key: kaptain.sh/capacity-type, operator: In, values: [spot]}]",
    )
    .unwrap();
    pool.status.get_or_insert_default().conditions = ready;

    let priced = |name: &str, cores: i32, memory_gib: i64, pods: i64, price: u64| InstanceType {
        name: name.into(),
        labels: [(LABEL_INSTANCE_TYPE.into(), name.into())].into(),
        capacity: MachineCapacity::new(cores, memory_gib * 1024),
        allocatable: [
            (RESOURCE_CPU.into(), i64::from(cores) * 1000),
            (RESOURCE_MEMORY.into(), memory_gib << 30),
            (RESOURCE_PODS.into(), pods),
        ]
        .into(),
        offerings: vec![Offering {
            zone: "us-east-1a".into(),
            capacity_type: CapacityType::Spot,
            price: Some(HourlyPrice(price)),
        }],
    };
    let catalog = Arc::new(PricedCatalog {
        types: Arc::from([
            priced("m5.2xlarge", 8, 32, 20, 180_000),
            priced("m5.4xlarge", 16, 64, 40, 510_000),
        ]),
        prices: HashMap::from([
            (
                ("m5.4xlarge", "us-east-1a", CapacityType::Spot),
                HourlyPrice(510_000),
            ),
            (
                ("m5.2xlarge", "us-east-1a", CapacityType::Spot),
                HourlyPrice(180_000),
            ),
        ]),
    });
    let mut provisioner = test_provisioner(pods, synced([pool]));
    provisioner.cpu_baseline = Some("m5.large".into());
    provisioner.nodes = synced([(*worker()).clone()]);
    provisioner.instances = synced([source.clone()]);
    Scheduler {
        resolver: CandidateResolver::new(catalog, synced([template])),
        provisioner: Arc::new(provisioner),
    }
}

#[tokio::test]
async fn cheaper_simulation_handles_ready_capacity_splits_and_missing_or_cheapest_sources() {
    let mut source = in_flight("");
    source.metadata.name = Some("source-ni".into());
    source.status.get_or_insert_default().node_name = Some("source".into());
    source.labels_mut().extend([
        (LABEL_INSTANCE_TYPE.into(), "m5.4xlarge".into()),
        (LABEL_ZONE.into(), "us-east-1a".into()),
        (LABEL_CAPACITY_TYPE.into(), "spot".into()),
    ]);

    let make_pod = |name: &str, cpu: &str| {
        let mut p = job();
        p.metadata.name = Some(name.into());
        p.spec.as_mut().unwrap().node_name = Some("source".into());
        p.spec.as_mut().unwrap().containers[0].resources =
            Some(serde_saphyr::from_str(&format!("{{requests: {{cpu: '{cpu}'}}}}")).unwrap());
        p
    };
    let pods: Vec<_> = (0..4).map(|i| make_pod(&format!("p-{i}"), "3")).collect();
    let mut scheduler = priced_scheduler(pods.clone(), &source);

    // 1 -> 2 split: 4 x 3-core pods on m5.4xlarge ($0.51) split onto two m5.2xlarge ($0.36).
    let replacements = scheduler
        .simulate_cheaper(&[(&source, "source")], pods)
        .await
        .unwrap();
    assert_eq!(replacements.len(), 2);
    assert!(
        replacements
            .iter()
            .all(|ni| ni.spec.cpu_normalization_baseline.as_deref() == Some("m5.large"))
    );

    // 1 -> 0: small pod fits on the existing Ready worker node without provisioning.
    let small_pod = make_pod("tiny", "500m");
    assert!(
        scheduler
            .simulate_cheaper(&[(&source, "source")], vec![small_pod])
            .await
            .unwrap()
            .is_empty()
    );

    // Already cheapest source ($0.18) rejects replacement when a new node would cost $0.18.
    source
        .labels_mut()
        .insert(LABEL_INSTANCE_TYPE.into(), "m5.2xlarge".into());
    let big_pod = make_pod("big", "3");
    assert!(
        scheduler
            .simulate_cheaper(&[(&source, "source")], vec![big_pod.clone()])
            .await
            .is_none()
    );

    // Missing source price skips Cheaper when new nodes would be needed.
    source
        .labels_mut()
        .insert(LABEL_INSTANCE_TYPE.into(), "unknown.xlarge".into());
    assert!(
        scheduler
            .simulate_cheaper(&[(&source, "source")], vec![big_pod])
            .await
            .is_none()
    );
}

#[tokio::test]
async fn zone_spread_relocation_excludes_the_source_replica_from_counts() {
    let mut source = in_flight("");
    source.metadata.name = Some("source-ni".into());
    source.status.get_or_insert_default().node_name = Some("source".into());
    let mut pod = job();
    pod.labels_mut().insert("app".into(), "web".into());
    let spec = pod.spec.as_mut().unwrap();
    spec.node_name = Some("source".into());
    spec.topology_spread_constraints = Some(
        serde_saphyr::from_str(
            r#"
- topologyKey: topology.kubernetes.io/zone
  whenUnsatisfiable: DoNotSchedule
  maxSkew: 1
  minDomains: 2
  labelSelector: {matchLabels: {app: web}}
"#,
        )
        .unwrap(),
    );
    // One eligible zone and minDomains=2 permit exactly one replica.
    let mut scheduler = priced_scheduler(vec![pod.clone()], &source);
    let mut node = (*worker()).clone();
    node.metadata.name = Some("source".into());
    node.labels_mut()
        .insert(LABEL_ZONE.into(), "us-east-1a".into());
    Arc::get_mut(&mut scheduler.provisioner).unwrap().nodes = synced([node]);
    let replacements = scheduler.simulate(&["source"], vec![pod]).await.unwrap();
    assert_eq!(replacements.len(), 1);
    let zone = replacements[0]
        .spec
        .requirements
        .iter()
        .find(|r| r.key == LABEL_ZONE)
        .unwrap();
    assert_eq!(zone.values, ["us-east-1a"]);
}

#[tokio::test]
async fn relocation_respects_earlier_drains_without_launching_for_them() {
    let mut deleting = in_flight("");
    deleting.metadata.deletion_timestamp = Some(Time(Timestamp::now()));
    deleting.status.get_or_insert_default().node_name = Some("draining".into());
    let mut web = job();
    web.labels_mut().insert("app".into(), "web".into());
    web.spec.as_mut().unwrap().node_name = Some("draining".into());
    let mut api = unschedulable("api");
    let spec = api.spec.as_mut().unwrap();
    spec.node_name = Some("source".into());
    spec.affinity = Some(
        serde_saphyr::from_str(
            r#"
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: kubernetes.io/hostname
      labelSelector: {matchLabels: {app: web}}
"#,
        )
        .unwrap(),
    );
    let mut scheduler = priced_scheduler(vec![web, api.clone()], &deleting);
    let mut node = (*worker()).clone();
    node.labels_mut()
        .insert(crate::labels::LABEL_HOSTNAME.into(), "registered".into());
    Arc::get_mut(&mut scheduler.provisioner).unwrap().nodes = synced([node]);
    let plan = scheduler
        .simulate(&["source"], vec![api.clone()])
        .await
        .unwrap();
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].annotations()[NOMINATED_PODS], "default/api");

    // Without Ready capacity, even an otherwise viable new node cannot cover the earlier drain.
    Arc::get_mut(&mut scheduler.provisioner).unwrap().nodes = synced([]);
    assert!(scheduler.simulate(&["source"], vec![api]).await.is_none());
}
