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

use k8s_openapi::api::apps::v1::DaemonSet;
use k8s_openapi::api::core::v1::Node;
use kaptain_api::v1alpha1::NodePool;
use tokio::sync::OnceCell;

use super::*;
use crate::labels::{
    LABEL_CAPACITY_TYPE, LABEL_INSTANCE_CPU, LABEL_INSTANCE_MEMORY, LABEL_INSTANCE_TYPE, LABEL_ZONE,
};
use crate::providers::instance_type::{
    Capacity, CapacityType, HourlyPrice, InstanceType, Offering, RESOURCE_CPU, RESOURCE_MEMORY,
    RESOURCE_PODS,
};
use crate::scheduling::requirements::satisfies;
use crate::scheduling::{DaemonOverhead, DaemonPod, OfferingIndex, required_anti_affinity};

fn pool(name: &str, priority: i32) -> NodePool {
    let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    pool.metadata.name = Some(name.into());
    pool.spec.priority = priority;
    pool
}

fn machine(zone: &str, cores: i32, price: Option<u64>) -> InstanceType {
    InstanceType {
        name: format!("type-{cores}"),
        labels: Default::default(),
        capacity: Capacity::new(cores, i64::from(cores) * 1024),
        allocatable: [
            (RESOURCE_CPU.into(), i64::from(cores) * 1000),
            (RESOURCE_PODS.into(), 8),
        ]
        .into(),
        offerings: vec![Offering {
            zone: zone.into(),
            capacity_type: CapacityType::Spot,
            price: price.map(HourlyPrice),
        }],
    }
}

fn view<'a>(
    pool: &'a NodePool,
    types: &'a [InstanceType],
    index: &'a OnceCell<OfferingIndex>,
) -> PoolView<'a> {
    PoolView {
        pool,
        types,
        index,
        overhead: None,
        indices: &[(0, 0), (1, 0)][..types.len()],
        budget: PoolBudget {
            nodes: 1,
            cores: 4,
            memory_mib: 4096,
        },
    }
}

fn pod(cpu: i64, extra: &str) -> Pod {
    let spec =
        format!("containers: [{{name: app, resources: {{requests: {{cpu: {cpu}m}}}}}}]\n{extra}");
    Pod {
        spec: Some(serde_saphyr::from_str(&spec).unwrap()),
        ..Default::default()
    }
}

fn demand(pod: &Pod) -> (&Pod, Demand<'_>) {
    (pod, Demand::from_pod(pod.spec.as_ref().unwrap()).unwrap())
}

#[tokio::test]
async fn packing_counts_daemons_once_and_preserves_only_real_offerings() {
    let pool = pool("a", 0);
    let types = [machine("east", 2, Some(10)), machine("west", 2, None)];
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    let daemon: DaemonSet = serde_saphyr::from_str(
        r#"
spec:
  selector: {}
  template:
    spec:
      nodeSelector: {topology.kubernetes.io/zone: east}
      containers: [{name: agent, resources: {requests: {cpu: 200m}}}]
"#,
    )
    .unwrap();
    let overhead = DaemonOverhead::for_pool(view, &[DaemonPod::new(&daemon).unwrap()]).await;
    view.overhead = Some(&overhead);
    let small = pod(900, "");
    let east = pod(900, "nodeSelector: {topology.kubernetes.io/zone: east}");
    let west = pod(100, "nodeSelector: {topology.kubernetes.io/zone: west}");
    let extra = pod(1, "");
    for cache in [0, usize::MAX] {
        let pools = [view];
        let pods = [&small, &east, &west, &extra].map(demand).into();
        let plan = BatchMatches::new(&pools, cache)
            .pack(pods, &AntiAffinity::default())
            .await;
        assert_eq!((plan.nodes.len(), plan.rejected), (1, 2));
        assert_eq!(plan.nodes[0].pods, [&small, &east]);
        let (spec, _) = plan.nodes[0].launch(&pools);
        assert_eq!(spec.requests[RESOURCE_CPU].0, "2000m");
        assert_eq!(spec.requests[RESOURCE_PODS].0, "3");
        assert_eq!(plan.nodes[0].options.ids.iter().collect::<Vec<_>>(), [0]);
    }
}

#[tokio::test]
async fn narrowing_a_plan_returns_spare_quota_without_charging_another_node() {
    let pool = pool("a", 0);
    let types = [machine("east", 2, Some(10)), machine("west", 4, Some(20))];
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    view.budget.nodes = 5;
    let first = pod(1000, "");
    let east = pod(1000, "nodeSelector: {topology.kubernetes.io/zone: east}");
    let pods = [&first, &east, &first, &first, &first].map(demand).into();
    let pools = [view];
    let plan = BatchMatches::new(&pools, usize::MAX)
        .pack(pods, &AntiAffinity::default())
        .await;
    assert_eq!((plan.nodes.len(), plan.rejected), (2, 1));
    let mut reduced = PoolBudget {
        cores: 3,
        ..view.budget
    };
    assert!(plan.nodes[0].try_reserve(&mut reduced));
    assert!(!plan.nodes[1].try_reserve(&mut reduced));
    assert!(
        plan.nodes
            .iter()
            .all(|node| node.pods.len() == 2 && node.options.ids.iter().eq([0]))
    );
}

fn zonal_types() -> [InstanceType; 2] {
    let mut types = [machine("east", 2, None), machine("east", 4, None)];
    types[0].capacity = Capacity::new(2, 8192);
    types[0]
        .offerings
        .extend(machine("west", 2, None).offerings);
    types
}

#[tokio::test]
async fn launch_constraints_never_recombine_unavailable_offerings() {
    let pool = pool("a", 0);
    let mut types = zonal_types();
    types[0].offerings[1].capacity_type = CapacityType::OnDemand;
    types[0].offerings[0].price = Some(HourlyPrice(10));
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    view.indices = &[(0, 0), (0, 1), (1, 0)];
    view.budget.memory_mib = 8192;
    let pools = [view];
    let job = pod(500, "");
    let plan = BatchMatches::new(&pools, usize::MAX)
        .pack(vec![demand(&job)], &AntiAffinity::default())
        .await;
    let (spec, reserved) = plan.nodes[0].launch(&pools);
    let values = |key: &str| {
        &spec
            .requirements
            .iter()
            .find(|r| r.key == key)
            .unwrap()
            .values
    };
    assert_eq!(values(LABEL_INSTANCE_TYPE).as_slice(), ["type-2", "type-4"]);
    assert_eq!(values(LABEL_ZONE).as_slice(), ["east"]);
    assert_eq!(values(LABEL_CAPACITY_TYPE).as_slice(), ["spot"]);
    assert!(
        spec.requirements
            .iter()
            .all(|r| !matches!(r.key.as_str(), LABEL_INSTANCE_CPU | LABEL_INSTANCE_MEMORY))
    );
    assert_eq!(reserved[RESOURCE_CPU].0, "4");
    assert_eq!(reserved[RESOURCE_MEMORY].0, "8192Mi");
}

#[tokio::test]
async fn launch_keeps_raw_memory_constraints_separate_from_node_capacity() {
    let mut pool = pool("a", 0);
    pool.spec.limits.as_mut().unwrap().cpu = None;
    pool.spec.requirements = serde_saphyr::from_str(
        "[{key: kaptain.sh/instance-memory, operator: Lte, values: ['8192']}]",
    )
    .unwrap();
    let mut m5 = machine("east", 2, None);
    m5.name = "m5.large".into();
    m5.labels = [
        (LABEL_INSTANCE_TYPE.into(), m5.name.clone()),
        (LABEL_INSTANCE_MEMORY.into(), "8192".into()),
    ]
    .into();
    m5.capacity = Capacity::new(2, 7577);
    let types = [m5];
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    view.budget.memory_mib = 8192;
    let pools = [view];
    let job = pod(500, "");
    let plan = BatchMatches::new(&pools, usize::MAX)
        .pack(vec![demand(&job)], &AntiAffinity::default())
        .await;
    let (spec, reserved) = plan.nodes[0].launch(&pools);
    assert!(
        spec.requirements
            .iter()
            .all(|r| satisfies(r, view.label(0, &r.key)))
    );
    assert!(
        spec.requirements
            .iter()
            .any(|r| r.key == LABEL_INSTANCE_MEMORY && !satisfies(r, Some("8193")))
    );
    assert_eq!(reserved[RESOURCE_MEMORY].0, "7577Mi");
    assert!(!reserved.contains_key(RESOURCE_CPU));
}

#[tokio::test]
async fn zonal_plans_share_the_pool_limit_in_either_order() {
    let pool = pool("a", 0);
    let types = zonal_types();
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    view.indices = &[(0, 0), (0, 1), (1, 0)];
    view.budget.nodes = 2;
    view.budget.memory_mib = 16384;
    let east = pod(1000, "nodeSelector: {topology.kubernetes.io/zone: east}");
    let west = pod(1000, "nodeSelector: {topology.kubernetes.io/zone: west}");
    for cache in [0, usize::MAX] {
        for (pods, expected) in [([&east, &west], [0, 1]), ([&west, &east], [1, 0])] {
            let pools = [view];
            let plan = BatchMatches::new(&pools, cache)
                .pack(pods.map(demand).into(), &AntiAffinity::default())
                .await;
            assert_eq!((plan.nodes.len(), plan.rejected), (2, 0));
            for (node, id) in plan.nodes.iter().zip(expected) {
                assert_eq!(node.options.ids.iter().collect::<Vec<_>>(), [id]);
            }
        }
    }
}

#[tokio::test]
async fn quota_fallback_must_fit_an_actual_machine_in_both_dimensions() {
    let pool = pool("a", 0);
    let types = zonal_types();
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    view.indices = &[(0, 0), (0, 1), (1, 0)];
    let east = pod(1000, "nodeSelector: {topology.kubernetes.io/zone: east}");
    let west = pod(1000, "nodeSelector: {topology.kubernetes.io/zone: west}");
    // West needs 2 cores and 8 GiB. East can use 2/8 or 4/4, never 2/4.
    for (cores, expected, ids) in [(6, 2, &[2][..]), (4, 1, &[0, 2][..])] {
        view.budget = PoolBudget {
            nodes: 2,
            cores,
            memory_mib: 12288,
        };
        let pools = [view];
        let plan = BatchMatches::new(&pools, usize::MAX)
            .pack([&east, &west].map(demand).into(), &AntiAffinity::default())
            .await;
        assert_eq!((plan.nodes.len(), plan.rejected), (expected, 2 - expected));
        assert_eq!(plan.nodes[0].options.ids.iter().collect::<Vec<_>>(), ids);
    }
}

#[tokio::test]
async fn new_nodes_follow_priority_then_known_cost_and_pool_name() {
    let pools = [
        pool("z", 1),
        pool("unknown", 0),
        pool("b", 0),
        pool("a", 0),
        pool("cheap", 0),
    ];
    let types =
        [Some(20), None, Some(10), Some(10), Some(5)].map(|price| [machine("east", 2, price)]);
    let indices = pools.each_ref().map(|_| OnceCell::new());
    let views: Vec<_> = (0..pools.len())
        .map(|i| view(&pools[i], &types[i], &indices[i]))
        .collect();
    let job = pod(2000, "");
    let pods = vec![demand(&job); 6];
    let plan = BatchMatches::new(&views, usize::MAX)
        .pack(pods, &AntiAffinity::default())
        .await;
    assert_eq!(
        plan.nodes.iter().map(|node| node.pool).collect::<Vec<_>>(),
        [0, 4, 3, 2, 1]
    );
    assert_eq!(plan.rejected, 1);
}

fn exclude_web_from_east() -> AntiAffinity {
    let node: Node =
        serde_saphyr::from_str("metadata: {labels: {topology.kubernetes.io/zone: east}}").unwrap();
    let resident = pod(
        1,
        r#"
affinity:
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - topologyKey: topology.kubernetes.io/zone
        namespaceSelector: {}
        labelSelector: {matchLabels: {app: web}}
"#,
    );
    let mut anti = AntiAffinity::default();
    anti.record(
        &resident,
        &node,
        required_anti_affinity(resident.spec.as_ref().unwrap()),
    );
    anti
}

#[tokio::test]
async fn resident_anti_affinity_and_unknown_identity_cannot_be_bypassed_by_cached_matches() {
    let pool = pool("a", 0);
    let types = [machine("east", 2, None), machine("west", 2, None)];
    let index = OnceCell::new();
    let pools = [view(&pool, &types, &index)];
    let anti = exclude_web_from_east();
    let any = pod(500, "");
    let mut web = any.clone();
    web.metadata.labels = Some([("app".into(), "web".into())].into());
    let pinned = pod(500, "nodeSelector: {kubernetes.io/hostname: fixed}");
    let pods = [&any, &web, &pinned].map(demand).into();
    let plan = BatchMatches::new(&pools, usize::MAX)
        .pack(pods, &anti)
        .await;
    assert_eq!(
        (plan.nodes.len(), plan.nodes[0].pods.len(), plan.deferred),
        (1, 2, 1)
    );
    assert_eq!(plan.nodes[0].options.ids.iter().collect::<Vec<_>>(), [1]);
}

#[tokio::test]
async fn unrelated_pod_indices_do_not_split_the_anti_affinity_cursor() {
    let pool = pool("a", 0);
    let types = [machine("east", 2, None)];
    let index = OnceCell::new();
    let mut view = view(&pool, &types, &index);
    view.budget = PoolBudget {
        nodes: 1000,
        cores: 2000,
        memory_mib: 2_048_000,
    };
    let pools = [view];
    let job = pod(2000, "");
    let replicas: Vec<_> = (0..1000)
        .map(|i| {
            let mut replica = job.clone();
            replica.metadata.labels =
                Some([("apps.kubernetes.io/pod-index".into(), i.to_string())].into());
            replica
        })
        .collect();
    let mut batch = BatchMatches::new(&pools, 16 * 1024 * 1024);
    let plan = batch
        .pack(
            replicas.iter().map(demand).collect(),
            &exclude_web_from_east(),
        )
        .await;
    assert_eq!(plan.nodes.len(), 1000);
    assert_eq!(batch.stats().plan_attempts, 999);
}
