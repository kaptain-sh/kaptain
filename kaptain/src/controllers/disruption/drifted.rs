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

//! Select drifted instances and recheck the drift against the current template.

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::{Api, Resource};

use super::{Candidate, Strategy};
use crate::controllers::conditions::{READY, STATUS_TRUE, condition_status, has_condition};
use crate::controllers::node_instance::still_drifted;
use crate::controllers::node_template::NodeTemplate;
use crate::providers::drift::{DRIFTED, DriftProvider};

pub(super) struct Drifted;

impl Strategy for Drifted {
    const REASON: DisruptionReason = DisruptionReason::Drifted;

    fn for_pool(pool: &NodePool) -> Option<Self> {
        let status = pool.status.as_ref()?;
        (condition_status(&status.conditions, READY, pool.metadata.generation) == STATUS_TRUE)
            .then_some(Self)
    }

    fn should_disrupt(&self, candidate: &Candidate<'_>, _: Timestamp) -> bool {
        has_condition(candidate.ni, DRIFTED)
    }
}

impl Drifted {
    pub(super) async fn recheck<P: DriftProvider<Template: NodeTemplate>>(
        provider: &P,
        templates: &Api<P::Template>,
        pool: &NodePool,
        ni: &NodeInstance,
        node: &Node,
    ) -> Result<bool, kube::Error> {
        let Some(template) = templates.get_opt(&pool.spec.template_ref.name).await? else {
            return Ok(false);
        };
        Ok(template.meta().deletion_timestamp.is_none()
            && condition_status(template.conditions(), READY, template.meta().generation)
                == STATUS_TRUE
            && still_drifted(provider, ni, node, pool, &template).await)
    }
}
