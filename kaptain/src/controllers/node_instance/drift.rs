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

//! Report drift independently of readiness and disruption budgets.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use futures_util::FutureExt;
use k8s_openapi::api::core::v1::Node;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::Requirement;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::{Resource, ResourceExt};

use super::Controller;
use super::metadata::{NodeUpdate, node_update};
use crate::controllers::conditions::{
    NO_DRIFT_DETECTED, NODE_POOL_UNAVAILABLE, REQUIREMENTS_CHANGED, REQUIREMENTS_UNRESOLVED,
    STATUS_FALSE, STATUS_TRUE, STATUS_UNKNOWN, TEMPLATE_REF_CHANGED, set_condition,
};
use crate::labels::{
    LABEL_ARCH, LABEL_CAPACITY_TYPE, LABEL_INSTANCE_TYPE, LABEL_NODE_POOL, LABEL_OS, LABEL_REGION,
    LABEL_ZONE,
};
use crate::model::requirements::satisfies;
use crate::providers::drift::{DRIFTED, DriftProvider, DriftStatus};

pub(super) struct DriftCheck<'a> {
    pub(super) ni: &'a NodeInstance,
    pub(super) pool: Option<&'a NodePool>,
    pub(super) node: Option<&'a Node>,
    pub(super) pending: Option<&'a NodeUpdate>,
}

impl<P: DriftProvider> Controller<P> {
    pub(super) async fn update_drift(
        &self,
        check: DriftCheck<'_>,
        conditions: &mut Vec<Condition>,
    ) {
        // A cold template cache must not delay the first Ready update.
        let template = self
            .template(check.ni)
            .now_or_never()
            .and_then(Result::ok)
            .filter(|t| t.meta().deletion_timestamp.is_none());
        let status = check
            .evaluate(self.provider.as_ref(), template.as_deref())
            .await;
        set_drift(check.ni, conditions, status);
    }
}

/// Recompute against live inputs before retiring a node. Its condition may predate a rollback.
pub(in crate::controllers) async fn still_drifted<P: DriftProvider>(
    provider: &P,
    ni: &NodeInstance,
    node: &Node,
    pool: &NodePool,
    template: &P::Template,
) -> bool {
    let pending = node_update(ni, pool, node);
    let check = DriftCheck {
        ni,
        pool: Some(pool),
        node: Some(node),
        pending: pending.as_ref(),
    };
    matches!(
        check.evaluate(provider, Some(template)).await,
        DriftStatus::Changed(..)
    )
}

impl DriftCheck<'_> {
    async fn evaluate<P: DriftProvider>(
        &self,
        provider: &P,
        template: Option<&P::Template>,
    ) -> DriftStatus {
        let Some(pool) = self.pool else {
            return DriftStatus::Unknown(
                NODE_POOL_UNAVAILABLE,
                "Cannot resolve the owning NodePool".into(),
            );
        };
        let ni = self.ni;
        let original = &ni.spec.template_ref;
        let current = &pool.spec.template_ref;
        if original != current {
            return DriftStatus::Changed(
                TEMPLATE_REF_CHANGED,
                format!(
                    "NodePool templateRef changed from {}/{} to {}/{}",
                    original.kind, original.name, current.kind, current.name
                ),
            );
        }
        let requirements = self.requirements(provider, pool).await;
        if matches!(requirements, DriftStatus::Changed(..)) {
            return requirements;
        }
        requirements.merge(provider.template_drift(ni, template).await)
    }

    async fn requirements<P: DriftProvider>(&self, provider: &P, pool: &NodePool) -> DriftStatus {
        let ni = self.ni;
        let live = self.node.map(ResourceExt::labels);
        let mut machine = ni.labels().get(LABEL_INSTANCE_TYPE);
        let mut catalog = None;
        let mut unknown = None;
        // Only explicit requirements constrain running instances.
        for rule in &pool.spec.requirements {
            let key = rule.key.as_str();
            if self
                .pending
                .is_some_and(|update| update.pending_labels.contains(key))
            {
                unknown = Some(key);
                continue;
            }
            let labels = if P::is_machine_label(key) && !live.is_some_and(|l| l.contains_key(key)) {
                // The Node watch may not have observed registration labels yet.
                if let Some(name) = machine.take() {
                    catalog = provider.registration_labels(name).await;
                }
                catalog.as_ref()
            } else {
                live
            };
            let matched = matches_requirement(rule, ni, pool, labels);
            match matched {
                Some(false) => {
                    return DriftStatus::Changed(
                        REQUIREMENTS_CHANGED,
                        format!(
                            "The running instance no longer satisfies the NodePool requirement for {key}"
                        ),
                    );
                }
                None => unknown = Some(key),
                Some(true) => {}
            }
        }
        match unknown {
            Some(key) => DriftStatus::Unknown(
                REQUIREMENTS_UNRESOLVED,
                format!("Cannot verify the NodePool requirement for {key}"),
            ),
            None => DriftStatus::Current,
        }
    }
}

fn matches_requirement(
    rule: &Requirement,
    ni: &NodeInstance,
    pool: &NodePool,
    labels: Option<&BTreeMap<String, String>>,
) -> Option<bool> {
    let key = rule.key.as_str();
    let value = match key {
        LABEL_NODE_POOL => Some(pool.metadata.name.as_deref()?),
        LABEL_INSTANCE_TYPE | LABEL_ZONE | LABEL_CAPACITY_TYPE => {
            Some(ni.labels().get(key)?.as_str())
        }
        LABEL_ARCH | LABEL_OS | LABEL_REGION => Some(labels?.get(key)?.as_str()),
        _ => labels?.get(key).map(String::as_str),
    };
    Some(satisfies(rule, value))
}

fn set_drift(ni: &NodeInstance, conditions: &mut Vec<Condition>, status: DriftStatus) {
    let (state, reason, message) = match status {
        DriftStatus::Current => (STATUS_FALSE, NO_DRIFT_DETECTED, String::new()),
        DriftStatus::Changed(reason, message) => (STATUS_TRUE, reason, message),
        DriftStatus::Unknown(reason, message) => (STATUS_UNKNOWN, reason, message),
    };
    set_condition(
        conditions,
        DRIFTED,
        state,
        reason,
        message,
        ni.metadata.generation.unwrap_or_default(),
        &Time(Timestamp::now()),
    );
}
