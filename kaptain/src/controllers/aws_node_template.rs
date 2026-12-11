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

//! Resolve AWSNodeTemplate subnets and publish generation-aware status.

use std::sync::Arc;

use futures_util::StreamExt;
use http::StatusCode;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kaptain_api::v1alpha1::AWSNodeTemplate;
use kaptain_api::v1alpha1::aws_node_template::{AWSNodeTemplateStatus, ResolvedSubnet};
use kube::api::PostParams;
use kube::runtime::controller::{Action, Config as ControllerConfig};
use kube::runtime::{Controller, watcher};
use kube::{Api, Client, ResourceExt};

use super::defaults::{
    CONFLICT_RETRY_INTERVAL, DEFAULT_MAX_CONCURRENT_RECONCILES, REFRESH_INTERVAL, RETRY_INTERVAL,
};
use crate::{AwsProvider, SubnetResolutionError};

const DEPENDENCIES: [&str; 4] = [
    "AMIsReady",
    "SubnetsReady",
    "SecurityGroupsReady",
    "InstanceProfileReady",
];

struct Context {
    templates: Api<AWSNodeTemplate>,
    provider: AwsProvider,
}

/// Watch cluster-scoped templates until SIGINT or SIGTERM requests shutdown.
pub async fn run_aws_node_template_controller(client: Client, provider: AwsProvider) {
    let templates = Api::all(client);
    let context = Arc::new(Context {
        templates: templates.clone(),
        provider,
    });
    Controller::new(templates, watcher::Config::default())
        .with_config(ControllerConfig::default().concurrency(DEFAULT_MAX_CONCURRENT_RECONCILES))
        .shutdown_on_signal()
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            if let Err(error) = result {
                tracing::warn!(%error, "AWSNodeTemplate reconciliation failed");
            }
        })
        .await;
}

async fn reconcile(
    template: Arc<AWSNodeTemplate>,
    context: Arc<Context>,
) -> Result<Action, kube::Error> {
    if template.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    let name = template.name_any();
    let resolved = context
        .provider
        .resolve_subnets(&template.spec.subnet_selector_terms)
        .await;
    let interval = if resolved.as_ref().is_ok_and(|subnets| !subnets.is_empty()) {
        REFRESH_INTERVAL
    } else {
        RETRY_INTERVAL
    };
    if let Err(error) = &resolved {
        tracing::warn!(template = %name, %error, "Subnet resolution failed");
    }
    let status = subnet_status(
        &template,
        resolved,
        Time(k8s_openapi::jiff::Timestamp::now()),
    );
    if template.status.as_ref() != Some(&status) {
        let mut updated = (*template).clone();
        let count = status.subnets.len();
        updated.status = Some(status);
        // Keep resourceVersion from this read: a concurrent spec change must
        // conflict instead of accepting results for a different generation.
        context
            .templates
            .replace_status(&name, &PostParams::default(), &updated)
            .await?;
        tracing::info!(template = %name, subnets = count, "Subnet status updated");
    }
    Ok(Action::requeue(interval))
}

fn error_policy(_: Arc<AWSNodeTemplate>, error: &kube::Error, _: Arc<Context>) -> Action {
    match error {
        kube::Error::Api(response) if response.code == StatusCode::NOT_FOUND.as_u16() => {
            Action::await_change()
        }
        kube::Error::Api(response) if response.code == StatusCode::CONFLICT.as_u16() => {
            Action::requeue(CONFLICT_RETRY_INTERVAL)
        }
        _ => Action::requeue(RETRY_INTERVAL),
    }
}

fn subnet_status(
    template: &AWSNodeTemplate,
    result: Result<Vec<ResolvedSubnet>, SubnetResolutionError>,
    now: Time,
) -> AWSNodeTemplateStatus {
    let generation = template.metadata.generation.unwrap_or_default();
    let mut status = template.status.clone().unwrap_or_default();
    let (subnets, state, reason, message) = match result {
        Ok(subnets) if !subnets.is_empty() => (subnets, "True", "Resolved", String::new()),
        Ok(_) => (
            Vec::new(),
            "False",
            "SubnetsNotFound",
            "No subnets match the configured selectors".to_owned(),
        ),
        Err(error @ SubnetResolutionError::InvalidSelector(_)) => {
            (Vec::new(), "False", "InvalidSelector", error.to_string())
        }
        Err(error) => (Vec::new(), "Unknown", "ResolutionFailed", error.to_string()),
    };
    status.subnets = subnets;
    set_condition(
        &mut status.conditions,
        "SubnetsReady",
        state,
        reason,
        message,
        generation,
        &now,
    );
    summarize_ready(&mut status.conditions, generation, &now);
    status
}

fn summarize_ready(conditions: &mut Vec<Condition>, generation: i64, now: &Time) {
    let current = |kind: &str| {
        conditions.iter().find(|condition| {
            condition.type_ == kind && condition.observed_generation == Some(generation)
        })
    };
    let failed = DEPENDENCIES
        .iter()
        .any(|kind| current(kind).is_some_and(|condition| condition.status == "False"));
    let pending: Vec<_> = DEPENDENCIES
        .iter()
        .filter(|kind| current(kind).is_none_or(|condition| condition.status != "True"))
        .copied()
        .collect();
    let (state, reason, message) = if failed {
        ("False", "DependenciesNotReady", pending.join(", "))
    } else if pending.is_empty() {
        ("True", "Resolved", String::new())
    } else {
        ("Unknown", "DependenciesUnknown", pending.join(", "))
    };
    set_condition(conditions, "Ready", state, reason, message, generation, now);
}

fn set_condition(
    conditions: &mut Vec<Condition>,
    kind: &str,
    status: &str,
    reason: &str,
    message: String,
    generation: i64,
    now: &Time,
) {
    let mut condition = Condition {
        type_: kind.to_owned(),
        status: status.to_owned(),
        observed_generation: Some(generation),
        reason: reason.to_owned(),
        message,
        last_transition_time: now.clone(),
    };
    if let Some(current) = conditions.iter_mut().find(|current| current.type_ == kind) {
        if current.status == status {
            condition.last_transition_time = current.last_transition_time.clone();
        }
        *current = condition;
    } else {
        conditions.push(condition);
    }
}

#[cfg(test)]
mod tests;
