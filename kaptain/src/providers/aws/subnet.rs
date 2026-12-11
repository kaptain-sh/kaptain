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

//! Resolve subnet selectors through the shared EC2 client.

use std::collections::BTreeMap;

use aws_sdk_ec2::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_ec2::operation::describe_subnets::DescribeSubnetsError;
use aws_sdk_ec2::types::Filter;
use kaptain_api::v1alpha1::aws_node_template::{ResolvedSubnet, SubnetSelectorTerm};
use thiserror::Error;

use super::AwsProvider;

const SUBNET_PAGE_SIZE: i32 = 500;

/// Invalid selectors, EC2 request failures, or incomplete subnet metadata.
#[derive(Debug, Error)]
pub enum SubnetResolutionError {
    #[error("invalid subnet selector: {0}")]
    InvalidSelector(&'static str),
    #[error("failed to describe EC2 subnets: {}", describe_subnets_error(.0.as_ref()))]
    DescribeSubnets(#[source] Box<SdkError<DescribeSubnetsError>>),
    #[error("EC2 returned a subnet without {0}")]
    InvalidResponse(&'static str),
}

fn describe_subnets_error(error: &SdkError<DescribeSubnetsError>) -> String {
    if let Some(code) = error.code() {
        return match error.message() {
            Some(message) => format!("{code}: {message}"),
            None => code.to_owned(),
        };
    }
    // Traverse Display messages without dumping raw HTTP responses or headers.
    let mut message = error.to_string();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

impl AwsProvider {
    /// Resolve the union of subnet selector terms, sorted and deduplicated by ID.
    ///
    /// Conditions within a term are ANDed. A tag value of `*` matches any value
    /// for that key; other values retain EC2's native wildcard semantics.
    /// No matches returns an empty list. All pages must succeed before results
    /// are returned; this method does not update Kubernetes status.
    ///
    /// # Errors
    /// Returns an error for empty selectors, failed EC2 requests, or results
    /// missing a subnet ID or Availability Zone.
    pub async fn resolve_subnets(
        &self,
        terms: &[SubnetSelectorTerm],
    ) -> Result<Vec<ResolvedSubnet>, SubnetResolutionError> {
        if terms.is_empty() {
            return Err(SubnetResolutionError::InvalidSelector(
                "at least one term is required",
            ));
        }
        let filter_sets = terms.iter().map(filters).collect::<Result<Vec<_>, _>>()?;
        let mut subnets = BTreeMap::new();
        for filters in filter_sets {
            let mut results = self
                .ec2
                .describe_subnets()
                .set_filters(Some(filters))
                .into_paginator()
                .page_size(SUBNET_PAGE_SIZE)
                .items()
                .send();
            while let Some(result) = results.next().await {
                let subnet = result
                    .map_err(|error| SubnetResolutionError::DescribeSubnets(Box::new(error)))?;
                let id = subnet
                    .subnet_id
                    .filter(|id| !id.is_empty())
                    .ok_or(SubnetResolutionError::InvalidResponse("an ID"))?;
                let zone = subnet
                    .availability_zone
                    .filter(|zone| !zone.is_empty())
                    .ok_or(SubnetResolutionError::InvalidResponse(
                        "an Availability Zone",
                    ))?;
                subnets.insert(id.clone(), ResolvedSubnet { id, zone });
            }
        }
        Ok(subnets.into_values().collect())
    }
}

fn filters(term: &SubnetSelectorTerm) -> Result<Vec<Filter>, SubnetResolutionError> {
    if term.id.is_none() && term.tags.is_empty() {
        return Err(SubnetResolutionError::InvalidSelector(
            "each term needs an ID or nonempty tags",
        ));
    }
    let mut filters = Vec::new();
    if let Some(id) = &term.id {
        if id.is_empty() {
            return Err(SubnetResolutionError::InvalidSelector(
                "subnet IDs must not be empty",
            ));
        }
        filters.push(Filter::builder().name("subnet-id").values(id).build());
    }
    for (key, value) in &term.tags {
        if key.is_empty() {
            return Err(SubnetResolutionError::InvalidSelector(
                "tag keys must not be empty",
            ));
        }
        let (name, value) = if value == "*" {
            ("tag-key".to_owned(), key)
        } else {
            (format!("tag:{key}"), value)
        };
        filters.push(Filter::builder().name(name).values(value).build());
    }
    Ok(filters)
}

#[cfg(test)]
mod tests;
