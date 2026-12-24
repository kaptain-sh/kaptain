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

//! Mark sources, wait for replacement capacity and validate placement again before deletion.

use std::collections::HashSet;
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;

use super::super::budget::{self, Batch};
use super::super::candidate::{Snapshot, eligible_since, owned_by};
use super::super::planner::Planner;
use super::super::{Controller, VALIDATION_DELAY, elapsed, history, strategy};
use super::{Command, CommandState, marked, still_valid};
use crate::controllers::conditions::{FAILED, READY, RELEASED, has_condition};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::{ReplacementWriter, Simulator};
use crate::model::node::disrupting;
use crate::providers::drift::{DRIFTED, DriftProvider};

const REPLACEMENT_TIMEOUT: Duration = Duration::from_mins(45);

impl Controller {
    pub(super) async fn start_replacement(
        &mut self,
        planner: &mut Planner<
            impl DriftProvider<Template: NodeTemplate>,
            impl Simulator + ReplacementWriter,
        >,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        batch: Batch<'_>,
        create: Vec<NodeInstance>,
        marker: &str,
    ) -> Result<(), kube::Error> {
        let Some(uid) = pool.metadata.uid.as_ref() else {
            return Ok(());
        };
        let sources: Vec<_> = batch.candidates.iter().map(|c| c.node_name).collect();
        for candidate in &batch.candidates {
            self.mark(candidate.node, Some(marker)).await?;
        }
        let command = Command {
            reservations: batch.reservations,
            replacements: create.iter().map(ResourceExt::name_any).collect(),
        };
        if !create.is_empty() {
            if !planner
                .scheduler
                .submit_replacements(&sources, create)
                .await
            {
                self.cancel_rotation(pool, snapshot, &command.reservations)
                    .await?;
                return Ok(());
            }
            tracing::info!(reason = marker, ?sources, replacements = ?command.replacements, "Started node rotation");
        } else if let CommandState::Completed =
            self.advance(planner, pool, snapshot, &command).await?
        {
            // No launch was needed and the post-taint placement check finished.
            return Ok(());
        }
        self.queue.insert(uid.clone(), command);
        Ok(())
    }

    pub(super) async fn advance(
        &self,
        planner: &mut Planner<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        command: &Command,
    ) -> Result<CommandState, kube::Error> {
        let records = &command.reservations;
        let Some(first) = records.first() else {
            return Ok(CommandState::Completed);
        };
        let reason = first.reason;
        let Some(marker) = strategy::marker(reason) else {
            return Ok(CommandState::Completed);
        };
        let now = Timestamp::now();
        if elapsed(first.started_at.0, now, REPLACEMENT_TIMEOUT) {
            return self.cancel_rotation(pool, snapshot, records).await;
        }
        // The informer can lag behind the successful status patch.
        if !records.iter().all(|record| history(pool).contains(record)) {
            return Ok(CommandState::Waiting);
        }
        let Some(policy) = strategy::Strategy::active(reason, pool) else {
            return self.cancel_rotation(pool, snapshot, records).await;
        };
        let mut nodes = Vec::with_capacity(records.len());
        for record in records {
            let Some(Some(ni)) = snapshot.instances.get(record.provider_id.as_str()) else {
                return self.cancel_rotation(pool, snapshot, records).await;
            };
            if !owned_by(pool, ni) || ni.metadata.deletion_timestamp.is_some() {
                return self.cancel_rotation(pool, snapshot, records).await;
            }
            let node = match ni.status.as_ref().and_then(|s| s.node_name.as_deref()) {
                Some(name) => self.node_api.get_opt(name).await?,
                None => None,
            };
            let Some(node) = node.filter(|n| marked(n, marker) && disrupting(n)) else {
                return self.cancel_rotation(pool, snapshot, records).await;
            };
            if eligible_since(ni, &node).is_none() || !policy.still_eligible(ni) {
                return self.cancel_rotation(pool, snapshot, records).await;
            }
            nodes.push((*ni, node));
        }
        if !budget::available(pool, reason, snapshot, records) {
            return self.cancel_rotation(pool, snapshot, records).await;
        }
        match replacements(self, &command.replacements).await? {
            Progress::Waiting => return Ok(CommandState::Waiting),
            Progress::Failed => return self.cancel_rotation(pool, snapshot, records).await,
            Progress::Ready => {}
        }
        // Let a relist or recent Pod activity settle before the final simulation.
        if nodes.iter().any(|(_, node)| {
            !elapsed(
                self.activity.quiet_since(&node.name_any()),
                now,
                VALIDATION_DELAY,
            )
        }) {
            return Ok(CommandState::Waiting);
        }
        let sources: Vec<_> = nodes.iter().map(|(ni, node)| (*ni, node)).collect();
        let plan = planner
            .simulate(self, pool, snapshot, reason, &sources, None)
            .await?;
        if plan.is_some_and(|requests| requests.is_empty())
            && self.commit_rotation(pool, &sources, marker, now).await?
        {
            return Ok(CommandState::Completed);
        }
        self.cancel_rotation(pool, snapshot, records).await
    }

    async fn commit_rotation(
        &self,
        pool: &NodePool,
        sources: &[(&NodeInstance, &Node)],
        marker: &str,
        checked_at: Timestamp,
    ) -> Result<bool, kube::Error> {
        // Validate the whole group before issuing the first DELETE.
        for &(ni, node) in sources {
            let name = node.name_any();
            let instance = ni.name_any();
            let (live, source) =
                tokio::try_join!(self.instance_api.get(&instance), self.node_api.get(&name))?;
            if !still_valid(ni, node, &live, &source, marker) {
                return Ok(false);
            }
        }
        let current = self.pool_api.get(&pool.name_any()).await?;
        if current.resource_version() != pool.resource_version()
            || !self.caches_ready().await
            || sources
                .iter()
                .any(|(_, node)| self.activity.quiet_since(&node.name_any()) > checked_at)
        {
            return Ok(false);
        }
        for &(ni, node) in sources {
            self.delete(ni).await?;
            self.activity.retire(&node.name_any());
            tracing::info!(
                pool = pool.name_any(),
                instance = ni.name_any(),
                node = node.name_any(),
                reason = marker,
                "Retiring node"
            );
        }
        Ok(true)
    }
}

enum Progress {
    Waiting,
    Ready,
    Failed,
}

async fn replacements(controller: &Controller, names: &[String]) -> Result<Progress, kube::Error> {
    let mut progress = Progress::Ready;
    let mut destinations = HashSet::new();
    for name in names {
        let Some(ni) = controller.instance_api.get_opt(name).await? else {
            return Ok(Progress::Failed);
        };
        if ni.metadata.deletion_timestamp.is_some()
            || [FAILED, RELEASED, DRIFTED]
                .into_iter()
                .any(|kind| has_condition(&ni, kind))
        {
            return Ok(Progress::Failed);
        }
        if !has_condition(&ni, READY) {
            progress = Progress::Waiting;
            continue;
        }
        let Some(name) = ni.status.as_ref().and_then(|s| s.node_name.as_ref()) else {
            return Ok(Progress::Failed);
        };
        let Some(node) = controller.node_api.get_opt(name).await? else {
            return Ok(Progress::Failed);
        };
        if eligible_since(&ni, &node).is_none() || disrupting(&node) {
            return Ok(Progress::Failed);
        }
        destinations.insert(name.clone());
    }
    controller.activity.nominate(destinations);
    Ok(progress)
}
