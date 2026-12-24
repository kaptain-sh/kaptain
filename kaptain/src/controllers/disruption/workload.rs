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

//! Check eviction eligibility before choosing a source and again before retiring it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kaptain_api::v1alpha1::NodePool;
use kube::api::ListParams;
use kube::core::{Selector, SelectorExt};
use kube::{Api, ResourceExt};

use super::Candidate;
use crate::controllers::conditions::{READY, STATUS_FALSE};
use crate::model::pod::bound;

const ALWAYS_ALLOW: &str = "AlwaysAllow";

pub(super) async fn load_movable(
    api: &Api<Pod>,
    node: &str,
    budgets: &Api<PodDisruptionBudget>,
    limits: Option<EvictionLimits>,
) -> Result<Option<Vec<Pod>>, kube::Error> {
    let params = ListParams::default().fields(&format!("spec.nodeName={node}"));
    let mut pods = api.list(&params).await?.items;
    pods.retain(|pod| bound(pod).is_some());
    if pods.is_empty() {
        return Ok(Some(pods));
    }
    // Revalidation after tainting must use fresh budgets.
    let limits = match limits {
        Some(limits) => limits,
        None => EvictionLimits::load(budgets).await?,
    };
    Ok(pods.iter().all(|pod| limits.allows(pod)).then_some(pods))
}

fn movable(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && pod
            .owner_references()
            .iter()
            .any(|owner| owner.controller == Some(true))
        && pod.spec.as_ref().is_some_and(|s| {
            matches!(
                s.scheduler_name.as_deref(),
                None | Some("default-scheduler")
            )
        })
}

struct Rule {
    selector: Option<Selector>,
    allowed: bool,
    allow_unhealthy: bool,
}

// Compile each selector once per scan, grouped by namespace.
#[derive(Default)]
pub(super) struct EvictionLimits(HashMap<String, Vec<Rule>>);

impl EvictionLimits {
    pub(super) async fn load(api: &Api<PodDisruptionBudget>) -> Result<Self, kube::Error> {
        Ok(Self::new(api.list(&ListParams::default()).await?.items))
    }

    pub(super) fn new(budgets: Vec<PodDisruptionBudget>) -> Self {
        let mut limits = Self::default();
        for budget in budgets {
            let (Some(namespace), Some(spec)) = (budget.metadata.namespace, budget.spec) else {
                continue;
            };
            let Some(selector) = spec.selector else {
                continue;
            };
            let allowed = budget.status.is_some_and(|status| {
                status.observed_generation.is_some()
                    && status.observed_generation == budget.metadata.generation
                    && status.disruptions_allowed > 0
            });
            limits.0.entry(namespace).or_default().push(Rule {
                selector: Selector::try_from(selector).ok(),
                allowed,
                allow_unhealthy: spec.unhealthy_pod_eviction_policy.as_deref()
                    == Some(ALWAYS_ALLOW),
            });
        }
        limits
    }

    // The Eviction API enforces the live budget for each Pod as the node drains.
    pub(super) fn allows(&self, pod: &Pod) -> bool {
        if !movable(pod) {
            return false;
        }
        let Some(namespace) = &pod.metadata.namespace else {
            return false;
        };
        let Some(rules) = self.0.get(namespace) else {
            return true;
        };
        let mut matched = false;
        for rule in rules {
            let Some(selector) = &rule.selector else {
                return false;
            };
            if !selector.matches(pod.labels()) {
                continue;
            }
            // Kubernetes rejects eviction when multiple PDBs select the same Pod.
            if matched || !(rule.allowed || rule.allow_unhealthy && unready(pod)) {
                return false;
            }
            matched = true;
        }
        true
    }

    pub(super) fn filter_candidates(
        &self,
        candidates: &mut Vec<(&NodePool, Candidate<'_>)>,
        pods: &[Arc<Pod>],
    ) {
        let mut eligible: HashSet<_> = candidates
            .iter()
            .filter_map(|(_, c)| c.node.metadata.name.as_deref())
            .collect();
        for pod in pods {
            if let Some(name) = bound(pod)
                && eligible.contains(name)
                && !self.allows(pod)
            {
                eligible.remove(name);
            }
        }
        candidates.retain(|(_, c)| {
            c.node
                .metadata
                .name
                .as_deref()
                .is_some_and(|name| eligible.contains(name))
        });
    }
}

fn unready(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.conditions.as_deref())
        .is_some_and(|conditions| {
            conditions
                .iter()
                .any(|c| c.type_ == READY && c.status == STATUS_FALSE)
        })
}
