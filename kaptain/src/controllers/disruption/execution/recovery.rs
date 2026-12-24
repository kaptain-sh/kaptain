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

//! Roll back failed commands and release reservations left behind by a controller restart.

use std::collections::HashSet;
use std::sync::Arc;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::DisruptionRecord;
use kube::ResourceExt;
use kube::api::{Patch, PatchParams};
use serde_json::json;

use super::super::candidate::{id, owned_by};
use super::super::{Controller, REASON, Snapshot, budget, elapsed, history, strategy};
use super::CommandState;
use super::Reservation::{Keep, Refund};
use super::{RESERVATION_TIMEOUT, Reservation, marked};
use crate::model::node::provider_id;

const CANCELLED: &str = "kaptain.sh/cancelled-disruption";

impl Controller {
    // A missing status record must not leave an otherwise healthy source tainted forever.
    pub(in crate::controllers::disruption) async fn clear_orphan_marks(
        &self,
        pools: &[Arc<NodePool>],
        nodes: &[Arc<Node>],
        snapshot: &Snapshot<'_>,
    ) {
        for node in nodes {
            if !node.annotations().contains_key(REASON)
                || node.metadata.deletion_timestamp.is_some()
            {
                continue;
            }
            let Some(id) = provider_id(node) else {
                continue;
            };
            let Some(Some(ni)) = snapshot.instances.get(id) else {
                continue;
            };
            if ni.metadata.deletion_timestamp.is_some()
                || ni
                    .status
                    .as_ref()
                    .and_then(|status| status.node_name.as_ref())
                    != node.metadata.name.as_ref()
            {
                continue;
            }
            let Some(pool) = pools.iter().find(|pool| owned_by(pool, ni)) else {
                continue;
            };
            let queued = pool
                .metadata
                .uid
                .as_ref()
                .and_then(|uid| self.queue.get(uid));
            if history(pool).iter().any(|r| r.provider_id == id)
                || queued.is_some_and(|cmd| cmd.reservations.iter().any(|r| r.provider_id == id))
            {
                continue;
            }
            // The termination controller uses the same taint. Check the live instance
            // before touching a Node from a potentially older watch snapshot.
            let result = match self.instance_api.get_opt(&ni.name_any()).await {
                Ok(Some(live))
                    if live.uid() == ni.uid()
                        && live.resource_version() == ni.resource_version()
                        && live.metadata.deletion_timestamp.is_none() =>
                {
                    self.rollback(node, id).await
                }
                Ok(_) => continue,
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                tracing::warn!(node = node.name_any(), %error, "Failed to clear orphaned disruption mark");
            }
        }
    }

    pub(super) async fn rollback(&self, node: &Node, id: &str) -> Result<Reservation, kube::Error> {
        if node.metadata.deletion_timestamp.is_none()
            && provider_id(node) == Some(id)
            && strategy::ORDER
                .iter()
                .filter_map(|&reason| strategy::marker(reason))
                .any(|marker| marked(node, marker))
        {
            self.mark(node, None).await?;
        }
        Ok(Refund)
    }

    pub(super) async fn cancel_rotation(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        records: &[DisruptionRecord],
    ) -> Result<CommandState, kube::Error> {
        if self.release(pool, snapshot, records.iter()).await? {
            tracing::info!(pool = pool.name_any(), "Cancelled node rotation");
        }
        Ok(CommandState::Completed)
    }

    // Run before planning, even when there are no eligible strategies or candidates.
    pub(super) async fn recover_reservations(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
    ) -> Result<bool, kube::Error> {
        let queued = pool
            .metadata
            .uid
            .as_ref()
            .and_then(|uid| self.queue.get(uid));
        let now = Timestamp::now();
        let interrupted = history(pool).iter().filter(|record| {
            if !snapshot.instances.contains_key(record.provider_id.as_str())
                || strategy::marker(record.reason).is_none()
            {
                return false;
            }
            if strategy::independent(record.reason) {
                return elapsed(record.started_at.0, now, RESERVATION_TIMEOUT);
            }
            !queued.is_some_and(|cmd| cmd.reservations.contains(record))
        });
        self.release(pool, snapshot, interrupted).await
    }

    async fn release<'a>(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        records: impl Iterator<Item = &'a DisruptionRecord>,
    ) -> Result<bool, kube::Error> {
        let mut refunds = HashSet::new();
        for record in records {
            if self.cancel(pool, snapshot, record).await? == Refund {
                refunds.insert(record.provider_id.as_str());
            }
        }
        self.refund(pool, snapshot, &refunds).await
    }

    pub(super) async fn refund(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        refunds: &HashSet<&str>,
    ) -> Result<bool, kube::Error> {
        let mut records = history(pool).to_vec();
        records.retain(|r| !refunds.contains(r.provider_id.as_str()));
        budget::prune(
            &pool.spec.disruption_rules,
            &mut records,
            |id| snapshot.instances.contains_key(id),
            Timestamp::now(),
        );
        if records.len() == history(pool).len() {
            return Ok(false);
        }
        self.save(pool, &records).await?;
        Ok(true)
    }

    pub(super) async fn cancel(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        record: &DisruptionRecord,
    ) -> Result<Reservation, kube::Error> {
        let Some(instance) = snapshot.instances.get(record.provider_id.as_str()) else {
            return Ok(Keep);
        };
        let Some(ni) = *instance else {
            tracing::warn!(
                pool = pool.name_any(),
                provider_id = record.provider_id,
                "Multiple NodeInstances match the reservation"
            );
            return Ok(Keep);
        };
        if ni.metadata.deletion_timestamp.is_some() {
            return Ok(Keep);
        }
        if !owned_by(pool, ni) {
            tracing::warn!(
                pool = pool.name_any(),
                instance = ni.name_any(),
                "Reservation owner no longer matches the NodeInstance"
            );
            return Ok(Keep);
        }

        // Race a delayed DELETE on the same resourceVersion. Only the winner can
        // commit. A retry after an interrupted rollback reuses the same marker.
        let Some(version) = ni.resource_version() else {
            return Ok(Keep);
        };
        let cancelled = record.started_at.0.to_string();
        let patch = json!({"metadata": {
            "resourceVersion": version,
            "annotations": {CANCELLED: cancelled}
        }});
        let updated = self
            .instance_api
            .patch(
                &ni.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await?;
        if updated.metadata.deletion_timestamp.is_some()
            || !owned_by(pool, &updated)
            || updated.uid() != ni.uid()
            || id(&updated) != Some(&record.provider_id)
            || updated.annotations().get(CANCELLED) != Some(&cancelled)
        {
            return Ok(Keep);
        }
        if let Some(name) = updated.status.as_ref().and_then(|s| s.node_name.as_deref())
            && let Some(node) = self.node_api.get_opt(name).await?
        {
            return self.rollback(&node, &record.provider_id).await;
        }
        Ok(Refund)
    }
}
