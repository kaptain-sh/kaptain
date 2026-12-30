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
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, TopologySpreadConstraint};
use kaptain_api::core::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use tokio::sync::OnceCell;

use super::*;
use crate::labels::{LABEL_HOSTNAME, LABEL_ZONE};
use crate::model::instance_type::InstanceType;
use crate::model::resources::{Allocatable, RESOURCE_PODS};
use crate::scheduling::{AntiAffinity, PoolBudget};

fn replica(name: &str) -> Pod {
    let mut pod: Pod = serde_saphyr::from_str(
        r#"
metadata: {namespace: default, labels: {app: web, revision: v1}}
spec:
  containers: []
  topologySpreadConstraints:
    - topologyKey: topology.kubernetes.io/zone
      maxSkew: 1
      whenUnsatisfiable: DoNotSchedule
      labelSelector: {matchLabels: {app: web}}
      matchLabelKeys: [revision]
"#,
    )
    .unwrap();
    pod.metadata.name = Some(name.into());
    pod
}

fn worker(zone: &str) -> Arc<Node> {
    let mut node = Node::default();
    node.metadata.name = Some(zone.into());
    node.labels_mut().insert(LABEL_ZONE.into(), zone.into());
    node.labels_mut().insert(LABEL_HOSTNAME.into(), zone.into());
    Arc::new(node)
}

fn launching(name: &str) -> Arc<NodeInstance> {
    let mut ni: NodeInstance = serde_saphyr::from_str(
        r#"
metadata: {}
spec:
  templateRef: {group: aws.kaptain.sh, kind: AWSNodeTemplate, name: default}
  requirements: [{key: topology.kubernetes.io/zone, operator: In, values: [east]}]
"#,
    )
    .unwrap();
    ni.metadata.name = Some(name.into());
    Arc::new(ni)
}

fn slots(count: i64) -> HashMap<String, Allocatable> {
    ["east", "west"]
        .map(|name| (name.to_owned(), [(RESOURCE_PODS.into(), count)].into()))
        .into()
}

async fn place_in_zones<'a>(
    pods: &[&'a Pod],
    ready: &mut HashMap<String, Allocatable>,
    residents: &[(&Pod, Option<&NodeInstance>)],
    pools: &[PoolView<'_>],
    reserved: usize,
) -> (Placement<'a>, Plan<'a>) {
    let nodes: Vec<_> = ready.keys().map(|zone| worker(zone)).collect();
    PlacementBatch {
        hosts: &PodHosts::new(&nodes, &[]),
        reserved,
        ready,
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_topology(
        pods.iter().map(|&p| (p, None)),
        residents.iter().copied(),
        pools,
        usize::MAX,
        None,
        &[],
    )
    .await
    .unwrap()
    .unwrap()
}

fn rule(pod: &mut Pod) -> &mut TopologySpreadConstraint {
    &mut pod
        .spec
        .as_mut()
        .unwrap()
        .topology_spread_constraints
        .as_mut()
        .unwrap()[0]
}

#[tokio::test]
async fn zone_spread_pins_new_nodes_and_retries_a_pv_after_an_empty_zone_opens() {
    let pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    let mut machine = InstanceType::test_machine();
    machine.offerings[0].price = Some(HourlyPrice(1));
    let mut west = machine.offerings[0].clone();
    west.zone = "west".into();
    machine.offerings.push(west);
    let pools = [PoolView {
        pool: &pool,
        budget: PoolBudget {
            nodes: 2,
            cores: 2,
            memory_mib: 2048,
        },
        types: &[machine],
        index: &OnceCell::new(),
        overhead: None,
        indices: &[(0, 0), (0, 1)],
    }];
    let pv = VolumeTopology {
        selectors: serde_saphyr::from_str(
            "- nodeSelectorTerms: [{matchExpressions: [{key: disk.example.com/zone, operator: In, values: [east]}]}]",
        ).unwrap(),
        aliases: &[("disk.example.com/zone", LABEL_ZONE)],
    };
    let mut bound = replica("running");
    bound.spec.as_mut().unwrap().node_name = Some("east".into());
    let pinned = replica("pinned");
    let flexible = replica("flexible");
    // Shares the flexible pod's normalized key, but cannot launch on a new node.
    let mut fixed = replica("fixed");
    fixed.spec.as_mut().unwrap().node_selector =
        Some([(LABEL_HOSTNAME.into(), "existing".into())].into());
    rule(&mut fixed).node_affinity_policy = Some("Ignore".into());
    for limit in [None, Some(HourlyPrice(5))] {
        let (placement, plan) = PlacementBatch {
            hosts: &PodHosts::new(&[worker("east")], &[]),
            reserved: 0,
            ready: &mut HashMap::new(),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_topology(
            [(&pinned, Some(&pv)), (&fixed, None), (&flexible, None)].into_iter(),
            [(&bound, None)].into_iter(),
            &pools,
            usize::MAX,
            limit,
            &[],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(placement.deferred, 1);
        assert_eq!(plan.nodes.len(), 2);
        for node in plan.nodes {
            let (spec, _) = node.to_spec(&pools);
            let zone = spec
                .requirements
                .iter()
                .find(|r| r.key == LABEL_ZONE)
                .unwrap();
            assert_eq!(
                zone.values,
                [if node.pods == [&pinned] {
                    "east"
                } else {
                    "west"
                }]
            );
        }
    }
}

#[tokio::test]
async fn zone_spread_counts_nominations_and_ignores_other_revisions_and_namespaces() {
    let mut old = replica("old");
    old.labels_mut().insert("revision".into(), "v0".into());
    old.spec.as_mut().unwrap().node_name = Some("west".into());
    let mut foreign = replica("foreign");
    foreign.metadata.namespace = Some("other".into());
    foreign.spec.as_mut().unwrap().node_name = Some("west".into());
    let reserved = replica("nominated");
    // The node registered before status.nodeName. Only its provider ID
    // identifies the zone of the nomination.
    let mut east = worker("east");
    Arc::make_mut(&mut east)
        .spec
        .get_or_insert_default()
        .provider_id = Some("test://worker".into());
    let mut pending = launching("pending");
    let ni = Arc::make_mut(&mut pending);
    ni.spec.requirements.clear();
    ni.status.get_or_insert_default().provider_id = Some("test://worker".into());
    let mut job = replica("job");
    rule(&mut job).min_domains = Some(3);
    let mut missing = replica("missing");
    rule(&mut missing).topology_key = "example.com/rack".into();
    let nodes = [east, worker("west")];
    let instances = [pending];
    let batch = PlacementBatch {
        hosts: &PodHosts::new(&nodes, &instances),
        reserved: 0,
        ready: &mut slots(4),
        in_flight: &mut HashMap::from([("pending".to_owned(), [(RESOURCE_PODS.into(), 4)].into())]),
        anti_affinity: &AntiAffinity::default(),
    };
    let residents = [
        (&reserved, Some(instances[0].as_ref())),
        (&old, None),
        (&foreign, None),
    ];
    let (placement, _) = batch
        .place_with_topology(
            [&job, &missing].into_iter().map(|p| (p, None)),
            residents.into_iter(),
            &[],
            usize::MAX,
            None,
            &[],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((placement.ready, placement.deferred), (1, 1));
    assert!(placement.ready_nodes.contains("west"));
}

#[tokio::test]
async fn zone_spread_inclusion_policies_change_counts_without_relaxing_placement() {
    let mut west = worker("west");
    Arc::make_mut(&mut west).spec = Some(
        serde_saphyr::from_str("taints: [{key: dedicated, value: batch, effect: NoSchedule}]")
            .unwrap(),
    );
    let nodes = [worker("east"), west];
    let mut bound = replica("running");
    bound.spec.as_mut().unwrap().node_name = Some("east".into());
    for (affinity, taints, fits) in [
        (None, None, true),
        (Some("Ignore"), None, false),
        (Some("Ignore"), Some("Honor"), true),
    ] {
        let mut job = replica("job");
        job.spec.as_mut().unwrap().node_selector =
            Some([(LABEL_ZONE.into(), "east".into())].into());
        rule(&mut job).node_affinity_policy = affinity.map(str::to_owned);
        rule(&mut job).node_taints_policy = taints.map(str::to_owned);
        let batch = PlacementBatch {
            hosts: &PodHosts::new(&nodes, &[]),
            reserved: 0,
            ready: &mut slots(2),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        };
        let (result, _) = batch
            .place_with_topology(
                [(&job, None)].into_iter(),
                [(&bound, None)].into_iter(),
                &[],
                0,
                None,
                &[],
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.ready_nodes.contains("east"), fits);
        assert_eq!(result.deferred, usize::from(!fits));
    }
}

#[tokio::test]
async fn zone_spread_preserves_the_only_ready_slot_for_a_pinned_pod() {
    let mut ordinary = web_pod("ordinary");
    ordinary.labels_mut().clear();
    let mut pinned = replica("pinned");
    pinned.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "east".into())].into());
    let (result, plan) = place_in_zones(&[&ordinary, &pinned], &mut slots(1), &[], &[], 0).await;
    assert_eq!((result.ready, result.deferred), (2, 0));
    assert!(plan.nodes.is_empty());
}

struct ZonePool {
    pool: NodePool,
    machine: InstanceType,
    index: OnceCell<crate::scheduling::OfferingIndex>,
}

impl ZonePool {
    fn new(zone: &str, priority: i32, price: u64) -> Self {
        let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
        pool.metadata.name = Some(zone.into());
        pool.spec.priority = priority;
        let mut machine = InstanceType::test_machine();
        machine.allocatable.insert(RESOURCE_PODS.into(), 1);
        machine.offerings[0].zone = zone.into();
        machine.offerings[0].price = Some(HourlyPrice(price));
        Self {
            pool,
            machine,
            index: OnceCell::new(),
        }
    }

    fn view(&self) -> PoolView<'_> {
        PoolView {
            pool: &self.pool,
            types: std::slice::from_ref(&self.machine),
            index: &self.index,
            indices: &[(0, 0)],
            overhead: None,
            budget: PoolBudget {
                nodes: 1,
                cores: 1,
                memory_mib: 1024,
            },
        }
    }
}

async fn launch<'a>(pods: &[&'a Pod], limit: Option<HourlyPrice>) -> (Placement<'a>, Plan<'a>) {
    let east = ZonePool::new("east", 100, 12);
    let west = ZonePool::new("west", 50, 6);
    plan_replicas(pods, &[east.view(), west.view()], limit)
        .await
        .unwrap()
}

async fn plan_replicas<'a>(
    pods: &[&'a Pod],
    pools: &[PoolView<'_>],
    limit: Option<HourlyPrice>,
) -> Option<(Placement<'a>, Plan<'a>)> {
    PlacementBatch {
        hosts: &PodHosts::new(&[], &[]),
        reserved: 0,
        ready: &mut HashMap::new(),
        in_flight: &mut HashMap::new(),
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_topology(
        pods.iter().map(|&p| (p, None)),
        std::iter::empty(),
        pools,
        usize::MAX,
        limit,
        &[],
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn zone_spread_cheaper_ranks_cost_before_pool_priority() {
    let pod = replica("web");
    for (limit, pool) in [
        (None, 0),
        (Some(HourlyPrice(10)), 1),
        (Some(HourlyPrice(15)), 1),
    ] {
        let (_, plan) = launch(&[&pod], limit).await;
        assert_eq!(plan.nodes[0].pool, pool);
    }
}

#[tokio::test]
async fn zone_spread_quota_failure_does_not_defer_an_independent_group() {
    let mut east = replica("east");
    east.spec.as_mut().unwrap().node_selector = Some([(LABEL_ZONE.into(), "east".into())].into());
    let mut blocked = east.clone();
    blocked.metadata.name = Some("blocked".into());
    let mut other = replica("other");
    other.metadata.namespace = Some("other".into());
    let (result, plan) = launch(&[&east, &blocked, &other], None).await;
    assert_eq!(result.deferred, 1);
    assert_eq!(plan.nodes.len(), 2);
    assert_eq!(plan.nodes[1].pods, [&other]);
    assert_eq!(plan.nodes[1].pool, 1);
}

#[tokio::test]
async fn zone_and_rack_must_match_the_same_offering_through_packing() {
    const RACK: &str = "example.com/rack";
    let mut pod = replica("pending");
    let mut rack = rule(&mut pod).clone();
    rack.topology_key = RACK.into();
    pod.spec
        .as_mut()
        .unwrap()
        .topology_spread_constraints
        .as_mut()
        .unwrap()
        .push(rack);
    let mut resident = replica("resident");
    resident.spec.as_mut().unwrap().node_name = Some("east".into());
    let mut node = worker("east");
    Arc::make_mut(&mut node)
        .labels_mut()
        .insert(RACK.into(), "a".into());

    // Only (west, b) satisfies both rules. Each cheaper offering violates one.
    let make_pool = |zone: &str, rack: &str, price| {
        let mut pool = ZonePool::new(zone, 10, price);
        pool.pool.metadata.name = Some(format!("{zone}-{rack}"));
        pool.pool
            .spec
            .node
            .as_mut()
            .unwrap()
            .labels
            .insert(RACK.into(), rack.into());
        pool
    };
    let east_b = make_pool("east", "b", 1);
    let west_a = make_pool("west", "a", 2);
    let west_b = make_pool("west", "b", 3);
    let pools = [east_b.view(), west_a.view(), west_b.view()];
    for (count, limit) in [(2, None), (3, None), (3, Some(HourlyPrice(5)))] {
        let (result, plan) = PlacementBatch {
            hosts: &PodHosts::new(std::slice::from_ref(&node), &[]),
            reserved: 0,
            ready: &mut HashMap::new(),
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_topology(
            [(&pod, None)].into_iter(),
            [(&resident, None)].into_iter(),
            &pools[..count],
            usize::MAX,
            limit,
            &[],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.deferred, usize::from(count == 2));
        assert_eq!(plan.nodes.len(), usize::from(count == 3));
        if let Some(node) = plan.nodes.first() {
            assert_eq!(node.pool, 2);
        }
    }
}

#[tokio::test]
async fn hostname_spread_counts_selected_pods_without_their_own_rule() {
    let selected = web_pod("selected");
    let pod = spread_replica("pending", None);
    let (result, _) = place_in_zones(&[&selected, &pod], &mut slots(2), &[], &[], 0).await;
    assert_eq!(result.ready, 2);
    assert_eq!(result.ready_nodes.len(), 2);
}

fn spread_replica(name: &str, minimum: Option<i32>) -> Pod {
    let mut pod = replica(name);
    let constraint = rule(&mut pod);
    constraint.topology_key = LABEL_HOSTNAME.into();
    constraint.min_domains = minimum;
    pod
}

fn with_zone(name: &str, minimum: Option<i32>) -> Pod {
    let mut pod = replica(name);
    let spec = pod.spec.as_mut().unwrap();
    let rules = spec.topology_spread_constraints.as_mut().unwrap();
    let mut hostname = rules[0].clone();
    hostname.topology_key = LABEL_HOSTNAME.into();
    hostname.min_domains = minimum;
    rules.push(hostname);
    pod
}

#[tokio::test]
async fn hostname_spread_opens_only_needed_nodes_and_keeps_cheaper_placements_separate() {
    let mut pool = ZonePool::new("east", 10, 1);
    for (slots, minimum, quota, limit, expected, deferred) in [
        (8, None, 4, None, &[4][..], 0),
        (3, None, 2, None, &[2, 2], 0),
        (3, None, 2, Some(HourlyPrice(3)), &[2, 2], 0),
        (8, Some(3), 4, None, &[2, 1, 1], 0),
        (8, Some(3), 2, None, &[1, 1], 2),
        (8, Some(2), 4, Some(HourlyPrice(3)), &[2, 2], 0),
        (8, Some(2), 4, Some(HourlyPrice(2)), &[], 0),
    ] {
        pool.machine.allocatable.insert(RESOURCE_PODS.into(), slots);
        let pods = ["a", "b", "c", "d"].map(|name| with_zone(name, minimum));
        let pools = [PoolView {
            budget: PoolBudget {
                nodes: quota,
                cores: 4,
                memory_mib: 4096,
            },
            ..pool.view()
        }];
        let result = plan_replicas(&pods.each_ref(), &pools, limit).await;
        if expected.is_empty() {
            assert!(result.is_none(), "replacement price must be strictly lower");
            continue;
        }
        let (placement, plan) = result.unwrap();
        assert_eq!(placement.deferred, deferred);
        assert_eq!(
            plan.nodes.iter().map(|n| n.pods.len()).collect::<Vec<_>>(),
            expected
        );
        for node in plan.nodes {
            let (spec, _) = node.to_spec(&pools);
            assert!(spec.requirements.iter().all(|r| r.key != LABEL_HOSTNAME));
        }
    }
}

#[tokio::test]
async fn hostname_spread_distinguishes_in_flight_instances_and_counts_nominations() {
    let instances = ["first", "second"].map(launching);
    let mut free = ["first", "second"]
        .map(|name| (name.to_owned(), [(RESOURCE_PODS.into(), 4)].into()))
        .into();
    let mut node = worker("east");
    Arc::make_mut(&mut node)
        .labels_mut()
        .insert(LABEL_HOSTNAME.into(), "second".into());
    let mut resident = replica("resident");
    resident.spec.as_mut().unwrap().node_name = Some("east".into());
    let reserved = replica("reserved");
    let pods = ["a", "b"].map(|name| with_zone(name, Some(4)));
    // An instance name is never a real hostname selector value.
    let mut fixed = spread_replica("fixed", None);
    rule(&mut fixed).node_affinity_policy = Some("Ignore".into());
    fixed.spec.as_mut().unwrap().node_selector =
        Some([(LABEL_HOSTNAME.into(), "first".into())].into());
    let pool = ZonePool::new("east", 10, 1);
    let (placement, plan) = PlacementBatch {
        hosts: &PodHosts::new(&[node], &instances),
        reserved: 0,
        ready: &mut slots(4),
        in_flight: &mut free,
        anti_affinity: &AntiAffinity::default(),
    }
    .place_with_topology(
        pods.iter().chain([&fixed]).map(|p| (p, None)),
        [(&resident, None), (&reserved, Some(instances[0].as_ref()))].into_iter(),
        &[pool.view()],
        usize::MAX,
        None,
        &[],
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (placement.ready, placement.in_flight, placement.deferred),
        (0, 1, 1)
    );
    assert_eq!(free["second"][RESOURCE_PODS], 3);
    assert_eq!(plan.nodes.len(), 1);
}

#[tokio::test]
async fn hostname_spread_reuses_a_lower_priority_plan_when_skew_allows() {
    let east = ZonePool::new("east", 100, 12);
    let mut west = ZonePool::new("west", 50, 6);
    west.machine.allocatable.insert(RESOURCE_PODS.into(), 2);
    let pools = [east.view(), west.view()];
    for (minimum, limit, nodes) in [
        (None, None, 1),
        (Some(2), None, 2),
        (Some(2), Some(HourlyPrice(20)), 2),
    ] {
        let [mut pinned, flexible] =
            ["pinned", "flexible"].map(|name| spread_replica(name, minimum));
        pinned.spec.as_mut().unwrap().node_selector =
            Some([(LABEL_ZONE.into(), "west".into())].into());
        let (placement, plan) = plan_replicas(&[&flexible, &pinned], &pools, limit)
            .await
            .unwrap();
        assert_eq!(placement.deferred, 0);
        assert_eq!(plan.nodes.len(), nodes);
        let west = plan.nodes.iter().find(|node| node.pool == 1).unwrap();
        assert!(west.pods.contains(&&pinned));
    }
}

#[tokio::test]
async fn cheaper_rechecks_hostname_spread_for_each_candidate() {
    let pool = ZonePool::new("east", 10, 1);
    let types = [(1, 1), (3, 4), (4, 6)].map(|(slots, price)| {
        let mut machine = pool.machine.clone();
        machine.name = format!("size-{slots}");
        machine.allocatable.insert(RESOURCE_PODS.into(), slots);
        machine.offerings[0].price = Some(HourlyPrice(price));
        machine
    });
    let pools = [PoolView {
        types: &types,
        indices: &[(0, 0), (1, 0), (2, 0)],
        budget: PoolBudget {
            nodes: 2,
            cores: 2,
            memory_mib: 2048,
        },
        ..pool.view()
    }];
    let pods = ["a", "b", "c", "d"].map(|name| spread_replica(name, None));
    // Two small nodes beat one medium. For four pods the cheapest split (3/1)
    // violates skew. Its second domain must disappear before trying one large node.
    for (count, limit, expected) in [(2, 3, 2), (4, 7, 1)] {
        let (_, plan) = plan_replicas(&pods.each_ref()[..count], &pools, Some(HourlyPrice(limit)))
            .await
            .unwrap();
        assert_eq!(plan.nodes.len(), expected);
    }
}

#[tokio::test]
async fn hostname_spread_rechecks_ready_capacity_and_excludes_relocation_sources() {
    let mut pool = ZonePool::new("east", 10, 1);
    pool.machine.allocatable.insert(RESOURCE_PODS.into(), 4);
    let node = worker("old");
    let pods = ["a", "b", "c", "d"].map(|name| spread_replica(name, None));
    let limit = Some(HourlyPrice(3));
    // Provisioning first fills the ready node (3/1). Retry must restore its free
    // capacity. In Cheaper, a full node still counts unless it is the source.
    for (slots, price, sources, expected) in [
        (3, None, &[][..], Some((2, 2))),
        (0, limit, &[], None),
        (0, limit, &["old"], Some((0, 4))),
    ] {
        let mut ready = HashMap::from([("old".into(), [(RESOURCE_PODS.into(), slots)].into())]);
        let result = PlacementBatch {
            hosts: &PodHosts::new(std::slice::from_ref(&node), &[]),
            reserved: 0,
            ready: &mut ready,
            in_flight: &mut HashMap::new(),
            anti_affinity: &AntiAffinity::default(),
        }
        .place_with_topology(
            pods.iter().map(|p| (p, None)),
            std::iter::empty(),
            &[pool.view()],
            usize::MAX,
            price,
            sources,
        )
        .await
        .unwrap();
        assert_eq!(
            result.map(|(placement, plan)| (placement.ready, plan.nodes[0].pods.len())),
            expected
        );
        if slots > 0 {
            assert_eq!(ready["old"][RESOURCE_PODS], 1);
        }
    }
}

fn web_pod(name: &str) -> Pod {
    let mut pod = replica(name);
    pod.spec.as_mut().unwrap().topology_spread_constraints = None;
    pod
}

fn api_avoiding_web() -> Pod {
    let mut api = anti_replica("api", LABEL_ZONE, "");
    api.labels_mut().insert("app".into(), "api".into());
    api
}

fn anti_replica(name: &str, topology: &str, extra: &str) -> Pod {
    let mut pod = web_pod(name);
    pod.spec.as_mut().unwrap().affinity = Some(
        serde_saphyr::from_str(&format!(
            r#"
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: {topology}
      labelSelector: {{matchLabels: {{app: web}}}}
      matchLabelKeys: [revision]
      {extra}
"#
        ))
        .unwrap(),
    );
    pod
}

#[tokio::test]
async fn required_anti_affinity_separates_new_hosts_and_rejects_cheaper_merges() {
    let mut pool = ZonePool::new("east", 10, 1);
    pool.machine.allocatable.insert(RESOURCE_PODS.into(), 4);
    let pools = [PoolView {
        budget: PoolBudget {
            nodes: 3,
            cores: 3,
            memory_mib: 3072,
        },
        ..pool.view()
    }];
    let pods = ["a", "b", "c"].map(|name| anti_replica(name, LABEL_HOSTNAME, ""));
    let pods = pods.each_ref();
    let (placement, plan) = plan_replicas(&pods, &pools, None).await.unwrap();
    assert_eq!((placement.deferred, plan.nodes.len()), (0, 3));
    // Cheaper can quote at most two replacements.
    let limit = Some(HourlyPrice(4));
    let (_, split) = plan_replicas(&pods[..2], &pools, limit).await.unwrap();
    assert_eq!(split.nodes.len(), 2);
    assert!(plan_replicas(&pods, &pools, limit).await.is_none());
}

#[tokio::test]
async fn asymmetric_anti_affinity_applies_in_both_orders_without_separating_selected_peers() {
    let owner = api_avoiding_web();
    let [a, b] = ["a", "b"].map(web_pod);
    for (pods, remaining) in [([&owner, &a, &b], 1), ([&a, &b, &owner], 2)] {
        let mut free = slots(3);
        let (placement, _) = place_in_zones(&pods, &mut free, &[], &[], 0).await;
        assert_eq!(placement.ready, 3);
        assert_eq!(free["west"][RESOURCE_PODS], remaining);
    }
}

#[tokio::test]
async fn required_anti_affinity_counts_nominations_and_matches_the_requested_namespaces() {
    let mut other = replica("reserved");
    other.metadata.namespace = Some("other".into());
    let mut old = replica("old");
    old.spec.as_mut().unwrap().node_name = Some("west".into());
    old.labels_mut().insert("revision".into(), "v0".into());
    for (scope, pinned, expected) in [
        ("", true, Some("east")),
        ("namespaces: [other]", true, Some("west")),
        ("namespaceSelector: {}", true, Some("west")),
        ("namespaceSelector: {}", false, None),
    ] {
        let pod = anti_replica("new", LABEL_ZONE, scope);
        let mut instance = launching("first");
        if !pinned {
            Arc::make_mut(&mut instance).spec.requirements[0]
                .values
                .push("west".into());
        }
        let residents = [(&old, None), (&other, Some(instance.as_ref()))];
        let (placement, _) = place_in_zones(&[&pod], &mut slots(2), &residents, &[], 0).await;
        assert_eq!(
            placement.ready_nodes.iter().next().map(String::as_str),
            expected
        );
        assert_eq!(placement.deferred, usize::from(expected.is_none()));
    }
}

#[tokio::test]
async fn nominated_anti_affinity_blocks_only_its_own_virtual_hostname() {
    let instances = ["east", "west"].map(launching);
    let owner = anti_replica("reserved", LABEL_HOSTNAME, "");
    let mut anti = AntiAffinity::default();
    anti.record(&owner, &PodHosts::new(&[], &instances), Some(&instances[0]));
    let peer = web_pod("ordinary");
    let mut free = slots(1);
    let result = PlacementBatch {
        hosts: &PodHosts::new(&[], &instances),
        reserved: 0,
        ready: &mut HashMap::new(),
        in_flight: &mut free,
        anti_affinity: &anti,
    }
    .place([(&peer, None)].into_iter(), usize::MAX)
    .await;
    assert_eq!(result.in_flight, 1);
    assert_eq!(free["west"][RESOURCE_PODS], 0);
}

#[tokio::test]
async fn first_fail_reserves_the_only_conflict_free_zone_in_either_order() {
    let api = api_avoiding_web();
    let web = web_pod("web");
    let mut resident = replica("resident");
    resident.spec.as_mut().unwrap().node_name = Some("west".into());
    let third = ZonePool::new("third", 10, 1);
    for pods in [[&web, &api], [&api, &web]] {
        let (placement, plan) = place_in_zones(
            &pods,
            &mut slots(2),
            &[(&resident, None)],
            &[third.view()],
            0,
        )
        .await;
        assert_eq!(placement.ready, 2);
        assert!(plan.nodes.is_empty());
    }
}

#[tokio::test]
async fn prior_drain_reserves_its_new_domain_before_the_next_move() {
    let api = api_avoiding_web();
    let web = web_pod("web");
    let west = ZonePool::new("west", 10, 1);
    for [earlier, current] in [[&web, &api], [&api, &web]] {
        let mut ready = slots(2);
        ready.remove("west");
        let (placement, plan) =
            place_in_zones(&[earlier, current], &mut ready, &[], &[west.view()], 1).await;
        assert_eq!(placement.ready, 1);
        assert_eq!(plan.nodes.len(), 1);
        assert_eq!(plan.nodes[0].pods, [current]);
    }
}
