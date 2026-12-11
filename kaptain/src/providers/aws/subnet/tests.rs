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

use aws_sdk_ec2::config::http::HttpResponse;
use aws_sdk_ec2::error::ErrorMetadata;
use http::StatusCode;

use super::*;

fn selector(id: Option<&str>, tags: &[(&str, &str)]) -> SubnetSelectorTerm {
    SubnetSelectorTerm {
        id: id.map(str::to_owned),
        tags: tags
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

#[test]
fn filters_combine_id_tags_and_existence_without_losing_constraints() {
    let term = selector(
        Some("subnet-aaaa"),
        &[
            ("Name", "private-*"),
            ("empty", ""),
            ("owner", "*"),
            ("purpose", "batch"),
        ],
    );
    let filters = filters(&term).unwrap();
    let actual: Vec<_> = filters
        .iter()
        .map(|filter| {
            (
                filter.name().unwrap(),
                filter
                    .values()
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        actual,
        vec![
            ("subnet-id", vec!["subnet-aaaa"]),
            ("tag:Name", vec!["private-*"]),
            ("tag:empty", vec![""]),
            ("tag-key", vec!["owner"]),
            ("tag:purpose", vec!["batch"]),
        ]
    );
}

#[test]
fn subnet_errors_include_aws_details_and_transport_causes() {
    let service = DescribeSubnetsError::generic(
        ErrorMetadata::builder()
            .code("UnauthorizedOperation")
            .message("Example permission denied")
            .build(),
    );
    let response = HttpResponse::new(
        StatusCode::FORBIDDEN.as_u16().try_into().unwrap(),
        "".into(),
    );
    let failures = [
        (
            SdkError::service_error(service, response),
            "UnauthorizedOperation: Example permission denied",
        ),
        (
            SdkError::timeout_error(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "Example endpoint timeout",
            )),
            "request has timed out: Example endpoint timeout",
        ),
    ];
    for (source, expected) in failures {
        let error = SubnetResolutionError::DescribeSubnets(Box::new(source));
        assert_eq!(
            error.to_string(),
            format!("failed to describe EC2 subnets: {expected}")
        );
        assert!(std::error::Error::source(&error).is_some());
    }
}
