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

use std::time::Duration;

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_ec2::primitives::DateTime;
use aws_sdk_ec2::types::{
    InstanceType, MemoryInfo, NetworkInfo, ProcessorInfo, SpotPrice, VCpuInfo,
};
use k8s_openapi::api::core::v1::NodeSelectorRequirement;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::aws_node_template::{AMI, AMIFamily, Subnet, VolumeType};

use super::*;
use crate::labels::{KAPTAIN_LABEL_PREFIX, LABEL_ARCH, LABEL_INSTANCE_FAMILY, LABEL_REGION};
use crate::model::requirements::IN;
use crate::model::resources::{
    RESOURCE_CPU, RESOURCE_EPHEMERAL_STORAGE, RESOURCE_MEMORY, RESOURCE_PODS,
};
use crate::providers::aws::AMIS_READY;
use crate::runtime::conditions::{STATUS_FALSE, STATUS_TRUE};

pub(in crate::providers::aws) fn template(zones: &[&str]) -> AWSNodeTemplate {
    let mut template: AWSNodeTemplate =
        serde_saphyr::from_str(sample!("awsnodetemplate.yaml")).unwrap();
    let status = template.status.get_or_insert_default();
    status.subnets = zones
        .iter()
        .map(|zone| Subnet {
            id: format!("subnet-{zone}"),
            zone: (*zone).into(),
        })
        .collect();
    status.amis.push(ami("ami-test", LABEL_ARCH, ARCH_AMD64));
    template
}

pub(in crate::providers::aws) fn ami_condition(generation: i64, status: &str) -> Condition {
    Condition {
        type_: AMIS_READY.into(),
        status: status.into(),
        observed_generation: Some(generation),
        last_transition_time: Time(Timestamp::UNIX_EPOCH),
        reason: AMIS_READY.into(),
        message: String::new(),
    }
}

fn ami(id: &str, key: &str, value: &str) -> AMI {
    AMI {
        id: id.into(),
        name: None,
        requirements: vec![NodeSelectorRequirement {
            key: key.into(),
            operator: IN.into(),
            values: Some(vec![value.into()]),
        }],
    }
}

fn instance(name: &str, classes: &[UsageClassType]) -> InstanceTypeInfo {
    InstanceTypeInfo::builder()
        .instance_type(InstanceType::from(name))
        .processor_info(
            ProcessorInfo::builder()
                .supported_architectures(ArchitectureType::X8664)
                .build(),
        )
        .v_cpu_info(VCpuInfo::builder().default_v_cpus(2).build())
        .memory_info(MemoryInfo::builder().size_in_mib(8192).build())
        .network_info(
            NetworkInfo::builder()
                .maximum_network_interfaces(3)
                .ipv4_addresses_per_interface(10)
                .build(),
        )
        .set_supported_usage_classes((!classes.is_empty()).then(|| classes.to_vec()))
        .build()
}

pub(in crate::providers::aws) fn launch_catalog() -> InstanceTypeCatalog {
    let types = [
        ("c5.large", 2, 4096, 3, 10, None),
        ("m5.large", 2, 8192, 3, 10, None),
        ("m5.xlarge", 4, 16384, 4, 15, None),
        ("g5.xlarge", 4, 16384, 4, 15, Some(RESOURCE_NVIDIA_GPU)),
        ("g4ad.xlarge", 4, 16384, 4, 15, Some(RESOURCE_AMD_GPU)),
    ]
    .map(|(name, vcpus, memory_mib, enis, ips, gpu)| {
        let (name, mut spec) = InstanceSpec::from_ec2(&instance(
            name,
            &[UsageClassType::OnDemand, UsageClassType::Spot],
        ))
        .unwrap();
        spec.vcpus = vcpus;
        spec.cpu_performance_ratio = match name.as_str() {
            "m5.large" => Some(1.25),
            "c5.large" => Some(1.5),
            _ => None,
        };
        spec.memory_mib = memory_mib;
        spec.max_enis = Some(enis);
        spec.ipv4_per_eni = Some(ips);
        if let Some(resource) = gpu {
            spec.gpus.insert(resource, 1);
        }
        spec.zones.insert("us-east-1a".into());
        if name != "c5.large" {
            spec.zones.insert("us-east-1b".into());
        }
        (name, spec)
    });
    InstanceTypeCatalog {
        types: Arc::new(types.into()),
        ..InstanceTypeCatalog::new("us-east-1")
    }
}

pub(crate) fn provider() -> AWSProvider {
    let config = SdkConfig::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .build();
    AWSProvider::from_config(&config).unwrap()
}

impl AWSProvider {
    pub(crate) fn set_test_on_demand_prices(&mut self, prices: &[(&str, u64)]) {
        let types = Arc::get_mut(&mut self.instance_types.get_mut().types).unwrap();
        for &(name, price) in prices {
            types.get_mut(name).unwrap().on_demand = Some(HourlyPrice(price));
        }
    }

    pub(crate) fn set_test_spot_prices(&mut self, prices: &[(&str, &str, &str)]) {
        let mut spot = pricing::SpotPrices::default();
        for &(name, zone, price) in prices {
            spot.record(
                SpotPrice::builder()
                    .instance_type(InstanceType::from(name))
                    .availability_zone(zone)
                    .timestamp(DateTime::from_secs(1))
                    .spot_price(price)
                    .build(),
            );
        }
        self.instance_types.get_mut().spot = Arc::new(spot);
    }
}

#[tokio::test]
async fn prices_only_supported_offerings_and_keeps_the_latest_quote_per_zone() {
    use UsageClassType::{OnDemand, Spot};
    let provider = provider();
    let types = [
        instance("m5.large", &[OnDemand, Spot]),
        instance("c5.large", &[OnDemand]),
        instance("r5.large", &[]),
    ]
    .iter()
    .filter_map(InstanceSpec::from_ec2)
    .collect();
    let zones = ["m5.large", "c5.large", "r5.large"].map(|name| {
        (
            name.into(),
            BTreeSet::from(["us-east-1a".into(), "us-east-1b".into()]),
        )
    });
    let mut spot = pricing::SpotPrices::default();
    for (zone, time, price) in [
        ("us-east-1a", 2, "0.025"),
        ("us-east-1a", 1, "0.040"),
        ("us-east-1b", 3, "0.030"),
    ] {
        spot.record(
            SpotPrice::builder()
                .instance_type(InstanceType::from("m5.large"))
                .availability_zone(zone)
                .timestamp(DateTime::from_secs(time))
                .spot_price(price)
                .build(),
        );
    }
    provider.instance_types.write().await.spot = Arc::new(spot);
    provider
        .update_instance_types(types, zones.into(), Instant::now())
        .await
        .unwrap();
    let catalog = provider.instance_types().await.unwrap();
    let template = template(&["us-east-1a", "us-east-1b"]);
    let types = catalog.resolve(&template, None).unwrap().types;
    assert_eq!(types.len(), 2);
    let offerings: Vec<_> = types.iter().flat_map(|t| &t.offerings).collect();
    assert_eq!(offerings.len(), 6);
    assert!(
        offerings
            .iter()
            .filter(|o| o.capacity_type == CapacityType::OnDemand)
            .all(|o| o.price.is_some())
    );
    let prices: Vec<_> = offerings
        .iter()
        .filter(|o| o.capacity_type == CapacityType::Spot)
        .map(|o| (o.zone.as_str(), o.price))
        .collect();
    assert_eq!(
        prices,
        [
            ("us-east-1a", Some(HourlyPrice(25_000))),
            ("us-east-1b", Some(HourlyPrice(30_000))),
        ]
    );
}

#[test]
fn cached_candidates_follow_spot_prices_and_template_status() {
    let (name, mut spec) =
        InstanceSpec::from_ec2(&instance("m5.large", &[UsageClassType::Spot])).unwrap();
    spec.zones.insert("test-a".into());
    let mut catalog = InstanceTypeCatalog {
        types: Arc::new(InstanceTypes::from([(name, spec)])),
        ..InstanceTypeCatalog::new("us-east-1")
    };
    let mut template = template(&["test-a"]);
    template.metadata.resource_version = Some("1".into());
    let first = catalog.resolve(&template, None).unwrap();
    assert_eq!(first.types[0].offerings[0].price, None);

    let mut prices = pricing::SpotPrices::default();
    prices.record(
        SpotPrice::builder()
            .instance_type(InstanceType::from("m5.large"))
            .availability_zone("test-a")
            .timestamp(DateTime::from_secs(1))
            .spot_price("0.01")
            .build(),
    );
    catalog.spot = Arc::new(prices);
    let updated = catalog.resolve(&template, Some(first)).unwrap();
    assert_eq!(
        updated.types[0].offerings[0].price,
        Some(HourlyPrice(10_000))
    );

    template.metadata.resource_version = Some("2".into());
    template.status.as_mut().unwrap().subnets.clear();
    let missing = catalog.resolve(&template, Some(updated)).unwrap();
    assert!(missing.types.is_empty());
}

#[tokio::test]
async fn failed_refresh_keeps_the_last_snapshot_until_recovery() {
    let provider = provider();
    let refresh = async |zones| {
        let spec = instance("m5.large", &[UsageClassType::Spot]);
        let types = InstanceTypes::from([InstanceSpec::from_ec2(&spec).unwrap()]);
        provider
            .update_instance_types(types, zones, Instant::now())
            .await
    };
    let zones = |zone: &str| Zones::from([("m5.large".into(), BTreeSet::from([zone.into()]))]);

    refresh(zones("test-a")).await.unwrap();
    let first = provider.instance_types().await.unwrap();
    let mut template = template(&["test-a", "test-b"]);
    template.metadata.resource_version = Some("1".into());
    let entry = first.resolve(&template, None).unwrap();
    assert_eq!(entry.types[0].offerings[0].price, None);
    let previous = entry.types.as_ptr();

    assert!(refresh(Zones::new()).await.is_err());
    let cached = provider.instance_types().await.unwrap();
    let entry = cached.resolve(&template, Some(entry)).unwrap();
    assert_eq!(entry.types.as_ptr(), previous);

    refresh(zones("test-b")).await.unwrap();
    let current = provider.instance_types().await.unwrap();
    let entry = current.resolve(&template, Some(entry)).unwrap();
    assert_eq!(entry.types[0].offerings[0].zone, "test-b");
    assert_eq!(
        first.resolve(&template, None).unwrap().types[0].offerings[0].zone,
        "test-a"
    );
}

#[test]
fn skips_unrelated_price_tables_and_preserves_usd_units() {
    let data = r#"{"other":{"unused":"ignored"},"here":{"tiny":0.012345},"more":{"unused":1}}"#;
    let prices = pricing::on_demand(data, "here").unwrap();
    assert_eq!(prices.len(), 1);
    assert_eq!(
        pricing::hourly_price(prices["tiny"]),
        Some(HourlyPrice(12_345))
    );
    assert!(pricing::on_demand(data, "absent").unwrap().is_empty());
}

#[test]
fn configured_vm_overhead_is_applied_before_kubelet_reservations() {
    let config: crate::Config =
        serde_saphyr::from_str("cloudProvider: aws\nvmMemoryOverhead: '5.25%'").unwrap();
    let mut provider = provider().with_vm_memory_overhead(config.vm_memory_overhead_bps);
    let catalog = provider.instance_types.get_mut();
    let (name, mut spec) =
        InstanceSpec::from_ec2(&instance("m5.large", &[UsageClassType::OnDemand])).unwrap();
    spec.zones.insert("test-a".into());
    catalog.types = Arc::new(InstanceTypes::from([(name, spec)]));
    let entry = catalog.resolve(&template(&["test-a"]), None).unwrap();
    assert_eq!(
        entry.types[0].capacity.resources[RESOURCE_MEMORY].0,
        "7761Mi"
    );
    assert_eq!(entry.types[0].allocatable[RESOURCE_MEMORY], 7087 << 20);
}

#[test]
fn image_drift_uses_all_compatible_amis_from_the_current_generation() {
    let catalog = launch_catalog();
    let mut template = template(&[]);
    template.metadata.generation = Some(2);
    let status = template.status.as_mut().unwrap();
    status
        .amis
        .insert(0, ami("ami-first", LABEL_ARCH, ARCH_AMD64));
    status.amis.push(ami("ami-arm", LABEL_ARCH, ARCH_ARM64));
    status
        .amis
        .push(ami("ami-unsupported", LABEL_REGION, "us-east-1"));

    for (generation, ready, image, expected) in [
        (1, STATUS_TRUE, "ami-old", None),
        (2, STATUS_FALSE, "ami-old", None),
        (2, STATUS_TRUE, "ami-old", Some(false)),
        (2, STATUS_TRUE, "ami-arm", Some(false)),
        (2, STATUS_TRUE, "ami-unsupported", Some(false)),
        (2, STATUS_TRUE, "ami-test", Some(true)),
    ] {
        template.status.as_mut().unwrap().conditions = vec![ami_condition(generation, ready)];
        let actual = catalog.image_matches(&template, "m5.large", image);
        assert_eq!(actual, expected, "{image} ({generation}, {ready})");
    }
}

#[test]
fn resolves_only_compatible_images_and_subnet_zones_with_kubelet_reservations() {
    let (name, mut spec) =
        InstanceSpec::from_ec2(&instance("m5.large", &[UsageClassType::OnDemand])).unwrap();
    spec.zones = BTreeSet::from(["us-east-1a".into(), "us-east-1b".into()]);
    let catalog = InstanceTypeCatalog {
        types: Arc::new(InstanceTypes::from([(name, spec)])),
        ..InstanceTypeCatalog::new("us-east-1")
    };
    let mut template = template(&["us-east-1b", "us-east-1b", "us-east-1c"]);
    let resolve = |t: &AWSNodeTemplate| catalog.resolve(t, None).unwrap().types;
    let types = resolve(&template);
    assert_eq!(types.len(), 1);
    let machine = &types[0];
    assert_eq!(machine.labels[LABEL_REGION], "us-east-1");
    let labels = catalog.registration_labels("m5.large").unwrap();
    assert_eq!(labels[LABEL_INSTANCE_FAMILY], "m5");
    let mut expected = machine.labels.clone();
    expected.retain(|key, _| key.starts_with(KAPTAIN_LABEL_PREFIX));
    assert_eq!(labels, expected);
    assert_eq!(machine.offerings.len(), 1);
    assert_eq!(machine.offerings[0].zone, "us-east-1b");
    assert_eq!(machine.capacity.resources[RESOURCE_PODS].0, "58");
    assert_eq!(machine.capacity.resources[RESOURCE_MEMORY].0, "7577Mi");
    assert_eq!(machine.allocatable[RESOURCE_CPU], 1930);
    assert_eq!(machine.allocatable[RESOURCE_MEMORY], 6903 << 20);
    assert_eq!(
        machine.capacity.resources[RESOURCE_EPHEMERAL_STORAGE].0,
        "40Gi"
    );
    assert_eq!(
        machine.allocatable[RESOURCE_EPHEMERAL_STORAGE],
        35_i64 << 30
    );

    // The same machine must fit with the same resources as an explicit maximum-size disk.
    let mut capped = template.clone();
    let ebs = &mut capped.spec.block_device_mappings[0].ebs;
    ebs.volume_type = Some(VolumeType::Gp2);
    ebs.volume_size_gib = Some(IntOrString::String("$VCPU * 10000".into()));
    let machines = resolve(&capped);
    assert_eq!(
        machines[0].capacity.resources[RESOURCE_EPHEMERAL_STORAGE].0,
        "16384Gi"
    );
    capped.spec.block_device_mappings[0].ebs.volume_size_gib = Some(IntOrString::Int(16_384));
    assert_eq!(machines, resolve(&capped));

    template.spec.kubelet = None;
    assert_eq!(
        resolve(&template)[0].capacity.resources[RESOURCE_PODS].0,
        "29"
    );
    template.status.as_mut().unwrap().amis[0].requirements[0].values =
        Some(vec![ARCH_ARM64.into()]);
    assert!(resolve(&template).is_empty());
}

#[test]
fn bottlerocket_reserves_memory_for_the_configured_pod_limit() {
    let catalog = launch_catalog();
    let mut template = template(&["us-east-1a"]);
    template.spec.ami_family = AMIFamily::Bottlerocket;
    template.spec.kubelet.as_mut().unwrap().max_pods = Some(20);
    let resources = catalog.types["m5.large"]
        .resources(
            &template.spec,
            ARCH_AMD64,
            None,
            catalog.vm_memory_overhead_bps,
            None,
        )
        .unwrap();
    assert_eq!(resources.allocatable[RESOURCE_MEMORY], 7002 << 20);
    assert!(resources.cpu_ratio.is_none());
}

#[tokio::test(start_paused = true)]
async fn repeated_shortage_extends_expiry_without_rebuilding_candidates() {
    let mut provider = provider();
    *provider.instance_types.get_mut() = launch_catalog();
    let mut template = template(&["us-east-1a", "us-east-1b"]);
    template.metadata.resource_version = Some("1".into());
    let resolve = async |cached| {
        provider
            .instance_types()
            .await
            .unwrap()
            .resolve(&template, cached)
            .unwrap()
    };
    let shortage = || {
        provider.record_shortages(
            CapacityType::Spot,
            vec![("m5.large".into(), "us-east-1a".into())],
        )
    };
    let original = resolve(None).await;
    let all = original.types.clone();
    shortage().await;
    let filtered = resolve(Some(original)).await;
    let offered = |name: &str, zone: &str, capacity| {
        filtered.types.iter().any(|m| {
            m.name == name
                && m.offerings
                    .iter()
                    .any(|o| o.zone == zone && o.capacity_type == capacity)
        })
    };
    assert!(!offered("m5.large", "us-east-1a", CapacityType::Spot));
    assert!(offered("m5.large", "us-east-1b", CapacityType::Spot));
    assert!(offered("m5.large", "us-east-1a", CapacityType::OnDemand));
    assert!(offered("c5.large", "us-east-1a", CapacityType::Spot));

    tokio::time::advance(Duration::from_hours(1)).await;
    shortage().await;
    tokio::time::advance(Duration::from_hours(5)).await;
    let previous = filtered.types.clone();
    let cached = resolve(Some(filtered)).await;
    assert!(Arc::ptr_eq(&previous, &cached.types));
    tokio::time::advance(Duration::from_hours(1)).await;
    assert_eq!(resolve(Some(cached)).await.types, all);
}

#[test]
fn cpu_normalization_baseline_requires_a_measured_instance_type() {
    assert!(AWSProvider::supports_cpu_baseline("m5.large"));
    for name in ["m5", "m5.typo", " m5.large", "unknown.large"] {
        assert!(!AWSProvider::supports_cpu_baseline(name), "{name}");
    }
}

#[test]
fn cpu_normalization_scales_allocatable_once_against_the_selected_baseline() {
    let catalog = launch_catalog();
    let mut template = template(&["us-east-1a"]);
    template.metadata.resource_version = Some("1".into());
    let raw = catalog.resolve(&template, None).unwrap();
    let snapshot = catalog.clone().with_cpu_baseline(Some("m5.large")).unwrap();
    let normalized = snapshot.resolve(&template, Some(raw)).unwrap();
    assert_eq!(normalized.types.len(), 2);
    for (name, cpu, ratio) in [("m5.large", 1930, "1"), ("c5.large", 2316, "1.2")] {
        let machine = normalized.types.iter().find(|m| m.name == name).unwrap();
        assert_eq!(machine.capacity.cpu_cores, 2);
        assert_eq!(machine.allocatable[RESOURCE_CPU], cpu);
        let resources = snapshot.launched_resources(&template, name).unwrap();
        assert_eq!(resources.capacity, machine.capacity);
        assert_eq!(resources.allocatable, machine.allocatable);
        assert_eq!(resources.cpu_ratio.unwrap().to_plain_string(), ratio);
    }

    let rebased = snapshot
        .with_cpu_baseline(Some("c5.large"))
        .unwrap()
        .resolve(&template, Some(normalized))
        .unwrap();
    let slower = rebased.types.iter().find(|m| m.name == "m5.large").unwrap();
    assert_eq!(slower.allocatable[RESOURCE_CPU], 1608);
    let absent = catalog
        .clone()
        .with_cpu_baseline(Some("m5.2xlarge"))
        .unwrap();
    assert!(!absent.types.contains_key("m5.2xlarge"));
    assert_eq!(absent.cpu_baseline, Some(1.0));
    assert!(catalog.with_cpu_baseline(Some("m5.typo")).is_err());
}

#[tokio::test]
async fn catalog_records_cpu_performance_without_changing_resource_fit() {
    let provider = provider();
    let names = ["m5.large", "unmeasured.large"];
    let types = names
        .iter()
        .filter_map(|name| InstanceSpec::from_ec2(&instance(name, &[UsageClassType::OnDemand])))
        .collect();
    let zones = names.map(|name| (name.into(), BTreeSet::from(["us-east-1a".into()])));
    provider
        .update_instance_types(types, zones.into(), Instant::now())
        .await
        .unwrap();

    let mut catalog = provider.instance_types.into_inner();
    let types = Arc::get_mut(&mut catalog.types).unwrap();
    assert_eq!(types["unmeasured.large"].cpu_performance_ratio, None);
    let measured = types.get_mut("m5.large").unwrap();
    assert!(measured.cpu_performance_ratio.is_some());
    assert!(measured.on_demand.is_some());

    // Exercise a non-baseline ratio even when the bundled data only covers M5.
    measured.cpu_performance_ratio = Some(1.25);
    let resolved = catalog.resolve(&template(&["us-east-1a"]), None).unwrap();
    assert_eq!(resolved.types.len(), 2);
    for machine in resolved.types.iter() {
        assert_eq!(machine.capacity.cpu_cores, 2);
        assert_eq!(machine.allocatable[RESOURCE_CPU], 1930);
        assert_eq!(
            machine.offerings[0].price,
            catalog.types[&machine.name].on_demand
        );
    }
}

#[test]
fn catalog_looks_up_cached_on_demand_and_zonal_spot_prices() {
    let mut catalog = launch_catalog();
    Arc::get_mut(&mut catalog.types)
        .unwrap()
        .get_mut("m5.large")
        .unwrap()
        .on_demand = Some(HourlyPrice(96_000));
    let mut spot = pricing::SpotPrices::default();
    spot.record(
        aws_sdk_ec2::types::SpotPrice::builder()
            .instance_type(aws_sdk_ec2::types::InstanceType::M5Large)
            .availability_zone("us-east-1a")
            .spot_price("0.031")
            .timestamp(aws_sdk_ec2::primitives::DateTime::from_secs(100))
            .build(),
    );
    catalog.spot = Arc::new(spot);

    assert_eq!(
        catalog.price("m5.large", "us-east-1a", CapacityType::OnDemand),
        Some(HourlyPrice(96_000))
    );
    assert_eq!(
        catalog.price("m5.large", "us-east-1a", CapacityType::Spot),
        Some(HourlyPrice(31_000))
    );
    assert_eq!(
        catalog.price("m5.large", "us-east-1b", CapacityType::Spot),
        None
    );
    assert_eq!(
        catalog.price("unknown.large", "us-east-1a", CapacityType::OnDemand),
        None
    );
}
