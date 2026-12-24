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

//! Shared AWS clients using the SDK's refreshable default credentials chain.

mod ami;
mod disk;
mod drift;
mod fleet;
mod instance;
mod instance_profile;
mod instance_type;
mod launch_template;
mod security_group;
mod subnet;

use std::collections::BTreeMap;

use aws_config::{BehaviorVersion, SdkConfig};
use aws_sdk_ec2::error::ProvideErrorMetadata;
use aws_sdk_ec2::types::{Filter, ResourceType, Tag, TagSpecification};
use thiserror::Error;
use tokio::sync::RwLock;

pub(crate) use ami::AMIResolutionError;
pub(crate) use disk::validate_disks;
pub(crate) use instance_profile::{InstanceProfileError, profile_name};
pub(crate) use instance_type::{DiscoveryError, InstanceTypeCatalog, ResolvedTemplate};
pub(crate) use launch_template::validate_launch_family;
pub(crate) use security_group::SecurityGroupResolutionError;
pub(crate) use subnet::SubnetResolutionError;

use self::launch_template::LaunchTemplates;

pub(crate) const AMIS_READY: &str = "AMIsReady";
pub(crate) const SUBNETS_READY: &str = "SubnetsReady";
pub(crate) const SECURITY_GROUPS_READY: &str = "SecurityGroupsReady";
const OWNER_TAG: &str = "kaptain.sh/awsnodetemplate-uid";

mod error_code {
    pub(super) const INSTANCE_NOT_FOUND: &str = "InvalidInstanceID.NotFound";
    pub(super) const INSUFFICIENT_INSTANCE_CAPACITY: &str = "InsufficientInstanceCapacity";
    pub(super) const UNFULFILLABLE_CAPACITY: &str = "UnfulfillableCapacity";
    pub(super) const INSUFFICIENT_FREE_ADDRESSES_IN_SUBNET: &str =
        "InsufficientFreeAddressesInSubnet";
    pub(super) const TEMPLATE_ID_NOT_FOUND: &str = "InvalidLaunchTemplateId.NotFound";
    pub(super) const TEMPLATE_VERSION_NOT_FOUND: &str = "InvalidLaunchTemplateId.VersionNotFound";
    pub(super) const TEMPLATE_NAME_NOT_FOUND: &str = "InvalidLaunchTemplateName.NotFoundException";
    pub(super) const UNAUTHORIZED_OPERATION: &str = "UnauthorizedOperation";
    pub(super) const AUTH_FAILURE: &str = "AuthFailure";
    pub(super) const ACCESS_DENIED: &str = "AccessDenied";
    pub(super) const ACCESS_DENIED_EXCEPTION: &str = "AccessDeniedException";
    pub(super) const SERVICE_LINKED_ROLE_CREATION_NOT_PERMITTED: &str =
        "AuthFailure.ServiceLinkedRoleCreationNotPermitted";
    pub(super) const REQUEST_LIMIT_EXCEEDED: &str = "RequestLimitExceeded";
    pub(super) const THROTTLING: &str = "Throttling";
    pub(super) const THROTTLING_EXCEPTION: &str = "ThrottlingException";
    pub(super) const MAX_SPOT_INSTANCE_COUNT_EXCEEDED: &str = "MaxSpotInstanceCountExceeded";
    pub(super) const VCPU_LIMIT_EXCEEDED: &str = "VcpuLimitExceeded";
    pub(super) const INSTANCE_LIMIT_EXCEEDED: &str = "InstanceLimitExceeded";
    pub(super) const MAX_FLEET_COUNT_EXCEEDED: &str = "MaxFleetCountExceeded";
    pub(super) const INVALID_PARAMETER: &str = "InvalidParameter";
    pub(super) const INVALID_PARAMETER_VALUE: &str = "InvalidParameterValue";
    pub(super) const INVALID_PARAMETER_COMBINATION: &str = "InvalidParameterCombination";
    pub(super) const SUBNET_NOT_FOUND: &str = "InvalidSubnetID.NotFound";
    pub(super) const UNSUPPORTED: &str = "Unsupported";
}

mod filter {
    pub(super) const VIRTUALIZATION_TYPE: &str = "supported-virtualization-type";
    pub(super) const ARCHITECTURE: &str = "processor-info.supported-architecture";
    pub(super) const IMAGE_ID: &str = "image-id";
    pub(super) const STATE: &str = "state";
    pub(super) const SUBNET_ID: &str = "subnet-id";
    pub(super) const GROUP_ID: &str = "group-id";
    pub(super) const GROUP_NAME: &str = "group-name";
    pub(super) const TAG_PREFIX: &str = "tag:";
}

fn add_tag_filters(
    filters: &mut Vec<Filter>,
    tags: &BTreeMap<String, String>,
) -> Result<(), &'static str> {
    for (key, value) in tags {
        if key.is_empty() {
            return Err("tag keys must not be empty");
        }
        // Keep a distinct filter per key, even for "*". Repeated tag-key
        // filters can collapse into one and lose the selector's AND semantics.
        filters.push(
            Filter::builder()
                .name(format!("{}{key}", filter::TAG_PREFIX))
                .values(value)
                .build(),
        );
    }
    Ok(())
}

fn tag_value<'a>(tags: &'a [Tag], key: &str) -> Option<&'a str> {
    tags.iter()
        .find(|t| t.key() == Some(key))
        .and_then(Tag::value)
}

fn tag_specification(resource: ResourceType, tags: &BTreeMap<String, String>) -> TagSpecification {
    let tags = tags
        .iter()
        .map(|(key, value)| Tag::builder().key(key).value(value).build())
        .collect();
    TagSpecification::builder()
        .resource_type(resource)
        .set_tags(Some(tags))
        .build()
}

fn sdk_error_message(error: &(impl std::error::Error + ProvideErrorMetadata)) -> String {
    if let Some(code) = error.code() {
        return match error.message() {
            Some(message) => format!("{code}: {message}"),
            None => code.to_owned(),
        };
    }
    // Traverse Display messages without dumping raw HTTP responses or headers.
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// AWS service clients shared by controllers and resource resolvers.
pub struct AWSProvider {
    region: String,
    instance_types: RwLock<InstanceTypeCatalog>,
    launch_templates: LaunchTemplates,
    ec2: aws_sdk_ec2::Client,
    ssm: aws_sdk_ssm::Client,
    iam: aws_sdk_iam::Client,
}

#[derive(Debug, Error)]
pub enum AWSConfigError {
    #[error("AWS region is missing; set AWS_REGION or configure a region in the AWS shared config")]
    MissingRegion,
}

impl AWSProvider {
    /// Load standard AWS configuration, including IRSA and EKS Pod Identity.
    ///
    /// Client construction does not verify AWS permissions.
    pub async fn load() -> Result<Self, AWSConfigError> {
        let config = aws_config::load_defaults(BehaviorVersion::latest()).await;
        Self::from_config(&config)
    }

    fn from_config(config: &SdkConfig) -> Result<Self, AWSConfigError> {
        let region = config.region().ok_or(AWSConfigError::MissingRegion)?;
        Ok(Self {
            region: region.to_string(),
            instance_types: RwLock::new(InstanceTypeCatalog::new(region.as_ref())),
            launch_templates: LaunchTemplates::new(config),
            ec2: aws_sdk_ec2::Client::new(config),
            ssm: aws_sdk_ssm::Client::new(config),
            iam: aws_sdk_iam::Client::new(config),
        })
    }

    pub(crate) fn region(&self) -> &str {
        &self.region
    }

    pub fn ec2(&self) -> &aws_sdk_ec2::Client {
        &self.ec2
    }

    pub fn ssm(&self) -> &aws_sdk_ssm::Client {
        &self.ssm
    }

    pub fn iam(&self) -> &aws_sdk_iam::Client {
        &self.iam
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use instance_type::tests::provider as test_provider;
#[cfg(test)]
pub(crate) use tests::drift_fixture;
