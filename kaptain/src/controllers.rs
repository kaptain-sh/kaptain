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

//! Start the resource controllers for the configured cloud.

mod cluster_version;
mod conditions;
mod defaults;
mod disruption;
mod instance_type;
mod node_instance;
mod node_pool;
mod node_template;
mod nomination;
mod provisioning;

use std::error::Error;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client, ResourceExt};
use serde_json::Value;

use self::instance_type::InstanceCatalog;
use crate::providers::aws::AWSProvider;
use crate::providers::drift::DriftProvider;
use crate::runtime::Manager;
use crate::{CloudProvider, Config};

const NODE_POOL_SNAPSHOT: &str = "kaptain.sh/nodepool-snapshot";

/// Run the resource controllers until shutdown.
///
/// # Errors
/// Returns an error if cloud initialization or shutdown signal handling fails.
pub async fn run(config: Config, kube_client: Client) -> Result<(), Box<dyn Error>> {
    let mut manager = Manager::default();
    match config.cloud_provider {
        CloudProvider::AWS => {
            let provider = Arc::new(
                AWSProvider::load()
                    .await?
                    .with_vm_memory_overhead(config.vm_memory_overhead_bps)
                    .with_cluster_name(config.cluster_name),
            );
            tracing::info!(cloud_provider = "aws", "AWS clients initialized");
            let template_api =
                node_template::aws::register(&mut manager, kube_client.clone(), provider.clone());
            node_instance::register(
                &mut manager,
                kube_client.clone(),
                &template_api,
                provider.clone(),
            );
            instance_type::aws::register(&mut manager, provider.clone());
            register_with_templates(&mut manager, kube_client, template_api, provider);
        }
    }
    manager.run().await?;
    Ok(())
}

// Keep the template API and its matching catalog in the same provider branch.
fn register_with_templates<
    T: node_template::NodeTemplate,
    C: InstanceCatalog<Template = T> + DriftProvider<Template = T>,
>(
    manager: &mut Manager,
    kube_client: Client,
    template_api: Api<T>,
    catalog: Arc<C>,
) {
    let activity = disruption::Activity::default();
    let templates = manager.store(&template_api);
    let simulator = provisioning::register(
        manager,
        kube_client.clone(),
        catalog.clone(),
        templates,
        activity.clone(),
    );
    disruption::register(
        manager,
        kube_client.clone(),
        template_api.clone(),
        catalog,
        simulator,
        activity,
    );
    node_pool::register(manager, kube_client, template_api);
}

// Reject concurrent changes to metadata used to build the patch.
fn versioned_patch(resource: &impl ResourceExt, mut patch: Value) -> Result<Value, kube::Error> {
    let version = resource.resource_version().ok_or_else(|| {
        kube::Error::BuildRequest(kube::core::request::Error::Validation(
            "missing resourceVersion".into(),
        ))
    })?;
    patch["metadata"]["resourceVersion"] = version.into();
    Ok(patch)
}

async fn patch_node(api: &Api<Node>, node: &Node, changes: Value) -> Result<(), kube::Error> {
    let patch = Patch::Merge(versioned_patch(node, changes)?);
    api.patch(&node.name_any(), &PatchParams::default(), &patch)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
