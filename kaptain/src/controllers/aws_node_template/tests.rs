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

use super::*;

fn template() -> AWSNodeTemplate {
    let mut template: AWSNodeTemplate = serde_saphyr::from_str(include_str!(
        "../../../../config/samples/awsnodetemplate.yaml"
    ))
    .unwrap();
    template.metadata.generation = Some(4);
    template
}

fn now(second: i64) -> Time {
    Time(k8s_openapi::jiff::Timestamp::from_second(second).unwrap())
}

fn subnets() -> Vec<ResolvedSubnet> {
    vec![ResolvedSubnet {
        id: "subnet-aaaa".to_owned(),
        zone: "us-east-1a".to_owned(),
    }]
}

fn condition<'a>(status: &'a AWSNodeTemplateStatus, kind: &str) -> &'a Condition {
    status
        .conditions
        .iter()
        .find(|condition| condition.type_ == kind)
        .unwrap()
}

#[test]
fn stable_resolution_is_a_noop_and_subnets_alone_do_not_make_a_template_ready() {
    let mut template = template();
    let status = subnet_status(&template, Ok(subnets()), now(1));
    assert_eq!(status.subnets[0].id, "subnet-aaaa");
    assert_eq!(status.subnets[0].zone, "us-east-1a");
    assert_eq!(condition(&status, "SubnetsReady").status, "True");
    assert_eq!(
        condition(&status, "SubnetsReady").observed_generation,
        Some(4)
    );
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    template.status = Some(status.clone());
    assert_eq!(subnet_status(&template, Ok(subnets()), now(2)), status);

    template.metadata.generation = Some(5);
    let newer = subnet_status(&template, Ok(subnets()), now(3));
    let ready = condition(&newer, "SubnetsReady");
    assert_eq!(ready.observed_generation, Some(5));
    assert_eq!(ready.last_transition_time, now(1));
}

#[test]
fn a_new_spec_with_no_matches_clears_candidates_and_reports_the_failed_generation() {
    let mut template = template();
    template.status = Some(subnet_status(&template, Ok(subnets()), now(1)));
    template.metadata.generation = Some(5);
    let status = subnet_status(&template, Ok(Vec::new()), now(2));
    assert!(status.subnets.is_empty());
    let subnets = condition(&status, "SubnetsReady");
    assert_eq!(subnets.status, "False");
    assert_eq!(subnets.reason, "SubnetsNotFound");
    assert_eq!(subnets.observed_generation, Some(5));
    assert_eq!(subnets.last_transition_time, now(2));
    assert_eq!(condition(&status, "Ready").status, "False");
    assert_eq!(condition(&status, "Ready").observed_generation, Some(5));
}

#[test]
fn failed_lookup_invalidates_candidates_until_a_later_success() {
    let mut template = template();
    template.status = Some(subnet_status(&template, Ok(subnets()), now(1)));
    let status = subnet_status(
        &template,
        Err(SubnetResolutionError::InvalidResponse(
            "an Availability Zone",
        )),
        now(2),
    );
    assert!(status.subnets.is_empty());
    assert_eq!(condition(&status, "SubnetsReady").status, "Unknown");
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    template.status = Some(status);
    let recovered = subnet_status(&template, Ok(subnets()), now(3));
    assert_eq!(recovered.subnets.len(), 1);
    assert_eq!(condition(&recovered, "SubnetsReady").status, "True");
    assert_eq!(
        condition(&recovered, "SubnetsReady").last_transition_time,
        now(3)
    );
}

#[test]
fn ready_requires_all_dependencies_from_the_current_generation() {
    let mut conditions = Vec::new();
    for kind in DEPENDENCIES {
        set_condition(
            &mut conditions,
            kind,
            "True",
            "Resolved",
            String::new(),
            4,
            &now(1),
        );
    }
    summarize_ready(&mut conditions, 4, &now(1));
    let mut status = AWSNodeTemplateStatus {
        conditions,
        ..AWSNodeTemplateStatus::default()
    };
    assert_eq!(condition(&status, "Ready").status, "True");
    summarize_ready(&mut status.conditions, 5, &now(2));
    assert_eq!(condition(&status, "Ready").status, "Unknown");
    set_condition(
        &mut status.conditions,
        "SubnetsReady",
        "False",
        "SubnetsNotFound",
        "No matches".to_owned(),
        5,
        &now(3),
    );
    summarize_ready(&mut status.conditions, 5, &now(3));
    assert_eq!(condition(&status, "Ready").status, "False");
    assert_eq!(status.conditions.len(), 5);
}
