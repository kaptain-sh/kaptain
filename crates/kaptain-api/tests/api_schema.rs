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

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::{CustomResourceExt, core::cel::validate_cel_schema};
use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use kaptain_api::v1alpha1::{
    AWSCommitment, AWSCommitmentSpec, AWSNodeTemplate, AWSNodeTemplateSpec, NodePool, NodePoolSpec,
};

const POOL: &str = include_str!("../../../config/samples/nodepool.yaml");
const TEMPLATE: &str = include_str!("../../../config/samples/awsnodetemplate.yaml");
const COMMITMENTS: &str = include_str!("../../../config/samples/awscommitment.yaml");

fn sample<T: DeserializeOwned + Serialize>(text: &str) -> Value {
    let resource: T = serde_saphyr::from_str(text).expect("example matches its Rust API");
    serde_json::to_value(resource).unwrap()
}

fn schema(crd: &CustomResourceDefinition) -> Value {
    serde_json::to_value(
        crd.spec.versions[0]
            .schema
            .as_ref()
            .unwrap()
            .open_api_v3_schema
            .as_ref()
            .unwrap(),
    )
    .unwrap()
}

fn accepts<S: JsonSchema>(crd: &CustomResourceDefinition, value: &Value) -> bool {
    let definition = schema(crd);
    let validator = jsonschema::validator_for(&definition).unwrap();
    if let Err(error) = validator.validate(value) {
        eprintln!("JSON schema: {error}");
        return false;
    }
    match validate_cel_schema::<S>(&value["spec"], None) {
        Ok(()) => true,
        Err(error) => {
            eprintln!("CEL: {error:?}");
            false
        }
    }
}

#[test]
fn documented_examples_match_types_and_admission_rules() {
    let pool = sample::<NodePool>(POOL);
    let template = sample::<AWSNodeTemplate>(TEMPLATE);
    assert_eq!(pool["spec"]["reuseTTL"], "6h");
    assert!(accepts::<NodePoolSpec>(&NodePool::crd(), &pool));
    assert!(accepts::<AWSNodeTemplateSpec>(
        &AWSNodeTemplate::crd(),
        &template
    ));
    for text in COMMITMENTS.split("\n---\n") {
        let value = sample::<AWSCommitment>(text);
        assert!(accepts::<AWSCommitmentSpec>(&AWSCommitment::crd(), &value));
    }
}

#[test]
fn omitted_and_empty_disruption_rules_have_distinct_meanings() {
    let reference = json!({"kind": "AWSNodeTemplate", "name": "example"});
    let omitted: NodePoolSpec = serde_json::from_value(json!({"templateRef": reference})).unwrap();
    let explicit: NodePoolSpec =
        serde_json::from_value(json!({"templateRef": reference, "disruptionRules": []})).unwrap();
    assert_eq!(omitted.disruption_rules.len(), 1);
    assert_eq!(omitted.disruption_rules[0].window, "5m");
    assert_eq!(omitted.reuse_ttl, "0s");
    assert!(!omitted.coordinated_disruption);
    assert!(explicit.disruption_rules.is_empty());
    assert_eq!(
        serde_json::to_value(explicit).unwrap()["disruptionRules"],
        json!([])
    );
    let definition = schema(&NodePool::crd());
    assert_eq!(
        definition["properties"]["spec"]["properties"]["disruptionRules"]["default"][0]["nodeBudget"],
        1
    );
}

#[test]
fn commitments_require_one_nonnull_variant_and_positive_amounts() {
    let crd = AWSCommitment::crd();
    let original = sample::<AWSCommitment>(COMMITMENTS.split("\n---\n").next().unwrap());
    for variant in [json!({}), json!({"computeSavingsPlan": null})] {
        let mut value = original.clone();
        value["spec"] = variant;
        value["spec"]["expiresAt"] = original["spec"]["expiresAt"].clone();
        assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
    }
    let mut duplicate = original.clone();
    duplicate["spec"]["reservedInstance"] = json!({"region": "us-east-1", "scope": "Regional", "instanceType": "m7i.xlarge", "count": 1});
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &duplicate));
    for amount in ["0", "0.000", "-1", "1 USD", "1e2"] {
        let mut value = original.clone();
        value["spec"]["computeSavingsPlan"]["hourlyCommitment"] = json!(amount);
        assert!(
            !accepts::<AWSCommitmentSpec>(&crd, &value),
            "amount {amount}"
        );
    }
    let mut value = original;
    value["spec"]["computeSavingsPlan"]
        .as_object_mut()
        .unwrap()
        .remove("term");
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
}

#[test]
fn reserved_instance_zone_and_count_follow_scope() {
    let crd = AWSCommitment::crd();
    let original = sample::<AWSCommitment>(COMMITMENTS.split("\n---\n").last().unwrap());
    let mut value = original.clone();
    value["spec"]["reservedInstance"]["scope"] = json!("Zonal");
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
    value["spec"]["reservedInstance"]["zone"] = json!("us-east-1a");
    assert!(accepts::<AWSCommitmentSpec>(&crd, &value));
    value["spec"]["reservedInstance"]["scope"] = json!("Regional");
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &value));
    let mut zero = original;
    zero["spec"]["reservedInstance"]["count"] = json!(0);
    assert!(!accepts::<AWSCommitmentSpec>(&crd, &zero));
}

#[test]
fn pool_rejects_inconsistent_requirements_and_windows() {
    let crd = NodePool::crd();
    let original = sample::<NodePool>(POOL);
    for requirement in [
        json!({"key": "example.com/test", "operator": "In"}),
        json!({"key": "example.com/test", "operator": "Exists", "values": ["x"]}),
        json!({"key": "example.com/test", "operator": "Gt", "values": ["large"]}),
        json!({"key": "example.com/test", "operator": "Gt", "values": ["9223372036854775808"]}),
    ] {
        let mut value = original.clone();
        value["spec"]["requirements"] = json!([requirement]);
        assert!(!accepts::<NodePoolSpec>(&crd, &value));
    }
    for rule in [
        json!({"reasons": [], "nodeBudget": 1, "window": "1h"}),
        json!({"reasons": ["Empty"], "nodeBudget": 1, "window": "0s"}),
        json!({"reasons": ["Empty"], "nodeBudget": 1, "window": "1h", "schedule": "0 9 * * *"}),
    ] {
        let mut value = original.clone();
        value["spec"]["disruptionRules"] = json!([rule]);
        assert!(!accepts::<NodePoolSpec>(&crd, &value));
    }
    let mut invalid = original;
    invalid["spec"]["reuseTTL"] = json!("-1h");
    assert!(!accepts::<NodePoolSpec>(&crd, &invalid));
}

#[test]
fn aws_template_validates_identity_selectors_and_disk_sizes() {
    let crd = AWSNodeTemplate::crd();
    let original = sample::<AWSNodeTemplate>(TEMPLATE);
    let mut identity = original.clone();
    identity["spec"]["role"] = json!("example-node-role");
    assert!(!accepts::<AWSNodeTemplateSpec>(&crd, &identity));
    identity["spec"]
        .as_object_mut()
        .unwrap()
        .remove("instanceProfile");
    assert!(accepts::<AWSNodeTemplateSpec>(&crd, &identity));
    for terms in [
        json!([{}]),
        json!([{"alias": "al2023@latest", "id": "ami-0123456789abcdef0"}]),
        json!([{"alias": "al2023@latest"}, {"id": "ami-0123456789abcdef0"}]),
    ] {
        let mut value = original.clone();
        value["spec"]["amiSelectorTerms"] = terms;
        assert!(!accepts::<AWSNodeTemplateSpec>(&crd, &value));
    }
    for size in [json!(0), json!(-1), json!(""), json!("1".repeat(1025))] {
        let mut value = original.clone();
        value["spec"]["blockDeviceMappings"][0]["ebs"]["volumeSizeGiB"] = size;
        assert!(!accepts::<AWSNodeTemplateSpec>(&crd, &value));
    }
    let mut integer = original;
    integer["spec"]["blockDeviceMappings"][0]["ebs"]["volumeSizeGiB"] = json!(80);
    assert!(accepts::<AWSNodeTemplateSpec>(&crd, &integer));
}

#[test]
fn generated_crds_are_cluster_scoped_with_status_subresources() {
    for crd in [
        NodePool::crd(),
        AWSCommitment::crd(),
        AWSNodeTemplate::crd(),
    ] {
        assert_eq!(crd.spec.group, "kaptain.sh");
        assert_eq!(crd.spec.scope, "Cluster");
        assert_eq!(crd.spec.versions[0].name, "v1alpha1");
        assert!(crd.spec.versions[0].served && crd.spec.versions[0].storage);
        assert!(
            crd.spec.versions[0]
                .subresources
                .as_ref()
                .unwrap()
                .status
                .is_some()
        );
    }
}

#[test]
fn aws_template_status_records_resolved_subnets_and_condition_generations() {
    let crd = AWSNodeTemplate::crd();
    let mut value = sample::<AWSNodeTemplate>(TEMPLATE);
    value["status"] = json!({
        "subnets": [{"id": "subnet-aaaa", "zone": "us-east-1a"}],
        "conditions": [{
            "type": "SubnetsReady",
            "status": "True",
            "observedGeneration": 4,
            "reason": "Resolved",
            "message": "",
            "lastTransitionTime": "2026-12-11T00:00:00Z"
        }]
    });
    assert!(accepts::<AWSNodeTemplateSpec>(&crd, &value));
    let template: AWSNodeTemplate = serde_json::from_value(value).unwrap();
    let status = template.status.unwrap();
    assert_eq!(status.subnets[0].zone, "us-east-1a");
    assert_eq!(status.conditions[0].observed_generation, Some(4));
    let definition = schema(&crd);
    let properties = &definition["properties"]["status"]["properties"];
    assert!(properties.get("observedGeneration").is_none());
    assert_eq!(
        properties["subnets"]["x-kubernetes-list-map-keys"],
        json!(["id"])
    );
}

fn assert_unsigned_bounds<R: DeserializeOwned, S: JsonSchema>(
    crd: &CustomResourceDefinition,
    original: &Value,
    paths: &[&str],
) {
    for path in paths {
        let mut value = original.clone();
        *value.pointer_mut(path).expect("example contains field") = json!(u32::MAX);
        assert!(accepts::<S>(crd, &value), "upper bound for {path}");
        assert!(serde_json::from_value::<R>(value).is_ok(), "{path}");
        for invalid in [json!(u64::from(u32::MAX) + 1), json!(-1)] {
            let mut value = original.clone();
            *value.pointer_mut(path).unwrap() = invalid;
            assert!(!accepts::<S>(crd, &value), "reject out-of-range {path}");
            assert!(serde_json::from_value::<R>(value).is_err(), "{path}");
        }
    }
}

#[test]
fn unsigned_fields_reject_values_their_rust_types_cannot_read() {
    assert_unsigned_bounds::<NodePool, NodePoolSpec>(
        &NodePool::crd(),
        &sample::<NodePool>(POOL),
        &["/spec/limits/nodes", "/spec/disruptionRules/0/nodeBudget"],
    );
    assert_unsigned_bounds::<AWSNodeTemplate, AWSNodeTemplateSpec>(
        &AWSNodeTemplate::crd(),
        &sample::<AWSNodeTemplate>(TEMPLATE),
        &[
            "/spec/kubelet/maxPods",
            "/spec/blockDeviceMappings/0/ebs/iops",
            "/spec/blockDeviceMappings/0/ebs/throughput",
        ],
    );
    assert_unsigned_bounds::<AWSCommitment, AWSCommitmentSpec>(
        &AWSCommitment::crd(),
        &sample::<AWSCommitment>(COMMITMENTS.split("\n---\n").last().unwrap()),
        &["/spec/reservedInstance/count"],
    );
}

#[test]
fn pool_limits_accept_kubernetes_quantity_suffixes() {
    let crd = NodePool::crd();
    let original = sample::<NodePool>(POOL);
    for field in ["cpu", "memory"] {
        for valid in [
            "0", "+1", ".5", "1.5", "1e3", "1E3", "1n", "1u", "1m", "1k", "1M", "1G", "1T", "1P",
            "1E", "1Ki", "1Mi", "1Gi", "1Ti", "1Pi", "1Ei",
        ] {
            let mut value = original.clone();
            value["spec"]["limits"][field] = json!(valid);
            assert!(accepts::<NodePoolSpec>(&crd, &value), "{field}: {valid}");
        }
        for invalid in ["-1", "1K", "1ki", "1KB", "1foo", "1e", "1e+"] {
            let mut value = original.clone();
            value["spec"]["limits"][field] = json!(invalid);
            assert!(!accepts::<NodePoolSpec>(&crd, &value), "{field}: {invalid}");
        }
    }
}

#[test]
fn pool_references_require_only_kind_and_name() {
    let crd = NodePool::crd();
    let original = sample::<NodePool>(POOL);
    assert!(accepts::<NodePoolSpec>(&crd, &original));
    for path in ["/spec/templateRef", "/spec/commitmentRefs/0"] {
        let reference = original.pointer(path).unwrap().as_object().unwrap();
        assert_eq!(reference.len(), 2);
        assert!(!reference.contains_key("apiVersion"));
        assert!(!reference.contains_key("group"));
        for field in ["kind", "name"] {
            let mut value = original.clone();
            value
                .pointer_mut(path)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(!accepts::<NodePoolSpec>(&crd, &value), "{path}: {field}");
            assert!(serde_json::from_value::<NodePool>(value).is_err());
        }
    }
    let definition = schema(&crd);
    assert_eq!(
        definition["properties"]["spec"]["properties"]["commitmentRefs"]["x-kubernetes-list-map-keys"],
        json!(["kind", "name"])
    );
    for reference in [
        &definition["properties"]["spec"]["properties"]["templateRef"],
        &definition["properties"]["spec"]["properties"]["commitmentRefs"]["items"],
    ] {
        assert_eq!(reference["required"], json!(["kind", "name"]));
        assert!(reference["properties"].get("apiVersion").is_none());
        assert!(reference["properties"].get("group").is_none());
    }
}
