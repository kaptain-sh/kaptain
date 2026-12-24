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

//! Reserve in NodePool status first. A failed or interrupted attempt is reversible until DELETE.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::node_pool::DisruptionRecord;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::ResourceExt;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, Preconditions};
use serde_json::json;

use self::Reservation::{Keep, Refund};
use super::budget::Batch;
use super::candidate::{Candidate, Snapshot, eligible_since, id, owned_by};
use super::drifted::Drifted;
use super::{
    Controller, DisruptionPlan, Empty, REASON, Rotation, Strategy, Waiting, budget, elapsed,
    history,
};
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::patch_node;
use crate::controllers::provisioning::Simulator;
use crate::model::node::{disrupting, disruption_taints, provider_id};
use crate::model::pod::bound;
use crate::providers::drift::{DRIFTED, DriftProvider};

const CANCELLED: &str = "kaptain.sh/cancelled-disruption";
const EMPTY: &str = "Empty";
const RESERVATION_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq)]
pub(super) enum Reservation {
    Keep,
    Refund,
}

fn marked(node: &Node, reason: &str) -> bool {
    node.annotations().get(REASON).is_some_and(|v| v == reason)
}

fn still_valid(
    ni: &NodeInstance,
    node: &Node,
    live: &NodeInstance,
    source: &Node,
    reason: &str,
) -> bool {
    live.uid() == ni.uid()
        && live.resource_version() == ni.resource_version()
        && id(live) == id(ni)
        && source.uid() == node.uid()
        && marked(source, reason)
        && disrupting(source)
        && eligible_since(live, source).is_some()
}

impl Controller {
    pub(super) async fn execute_plan(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        plan: DisruptionPlan<'_>,
        waiting: &mut Waiting,
        rotation: &mut Rotation<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
    ) -> Result<(), kube::Error> {
        match plan {
            DisruptionPlan::Empty { remove } => {
                let records = self.recover_reservations(pool, snapshot).await?;
                let batch = budget::plan(pool, Empty::REASON, records, remove, snapshot);
                if let Some(updated) = self.reserve(pool, &batch.records).await? {
                    self.execute_empty_batch(&updated, batch, &mut waiting.empty)
                        .await?;
                }
            }
            DisruptionPlan::Drifted { remove } => {
                let batch = budget::plan(
                    pool,
                    Drifted::REASON,
                    history(pool).to_vec(),
                    vec![remove],
                    snapshot,
                );
                let (Some(candidate), Some(record)) =
                    (batch.candidates.first(), batch.records.last())
                else {
                    return Ok(());
                };
                let Some(updated) = self.reserve(pool, &batch.records).await? else {
                    return Ok(());
                };
                let name = candidate.node.name_any();
                self.mark(candidate.node, Some(DRIFTED)).await?;
                let checked_at = Timestamp::now();
                let node = self.node_api.get(&name).await?;
                if node.uid() == candidate.node.uid()
                    && marked(&node, DRIFTED)
                    && disrupting(&node)
                    && self.activity.quiet_since(&name) <= candidate.validating_since
                    && rotation
                        .fits(self, &updated, snapshot, candidate.ni, &node, None)
                        .await?
                    && self
                        .commit_rotation(&updated, candidate.ni, &node, checked_at)
                        .await?
                {
                    return Ok(());
                }
                self.cancel_rotation(&updated, snapshot, record).await?;
            }
        }
        Ok(())
    }

    // A conflicting writer must recompute from the winning pool status.
    async fn reserve(
        &self,
        pool: &NodePool,
        records: &[DisruptionRecord],
    ) -> Result<Option<NodePool>, kube::Error> {
        if records == history(pool) {
            return Ok(None);
        }
        let updated = self.save(pool, records).await?;
        // An older CRD may silently prune unknown status fields.
        if history(&updated) != records {
            tracing::warn!(
                pool = pool.name_any(),
                "NodePool disruption records were not persisted"
            );
            return Ok(None);
        }
        Ok(Some(updated))
    }

    async fn save(
        &self,
        pool: &NodePool,
        records: &[DisruptionRecord],
    ) -> Result<NodePool, kube::Error> {
        let patch = json!({
            "metadata": {"resourceVersion": pool.resource_version()},
            "status": {"disruptions": records}
        });
        self.pool_api
            .patch_status(
                &pool.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await
    }

    async fn caches_ready(&self) -> bool {
        self.pods.ready().await.is_ok()
            && self.nodes.ready().await.is_ok()
            && self.instances.ready().await.is_ok()
            && self.pools.ready().await.is_ok()
    }

    async fn mark(&self, node: &Node, reason: Option<&str>) -> Result<(), kube::Error> {
        let changes = json!({
            "metadata": {"annotations": {REASON: reason}},
            "spec": {"taints": disruption_taints(node, reason.is_some())}
        });
        patch_node(&self.node_api, node, changes).await
    }

    async fn rollback(&self, node: &Node, id: &str) -> Result<Reservation, kube::Error> {
        if node.metadata.deletion_timestamp.is_none()
            && provider_id(node) == Some(id)
            && (marked(node, EMPTY) || marked(node, DRIFTED))
        {
            self.mark(node, None).await?;
        }
        Ok(Refund)
    }

    async fn execute_empty_batch(
        &self,
        pool: &NodePool,
        mut batch: Batch<'_>,
        waiting: &mut HashMap<String, Timestamp>,
    ) -> Result<(), kube::Error> {
        let mut cancelled = HashSet::new();
        for candidate in batch.candidates {
            match self.execute_empty(pool, &candidate, batch.started_at).await {
                Ok(Keep) => {}
                Ok(Refund) => {
                    // Revalidate this node before it competes for the next slot.
                    if let Some(uid) = &candidate.ni.metadata.uid {
                        waiting.remove(uid);
                    }
                    cancelled.insert(candidate.id);
                }
                Err(error) => {
                    tracing::warn!(instance = candidate.ni.name_any(), %error, "Empty node deletion failed");
                }
            }
        }
        if !cancelled.is_empty() {
            batch
                .records
                .retain(|r| !cancelled.contains(r.provider_id.as_str()));
            self.save(pool, &batch.records).await?;
        }
        Ok(())
    }

    pub(super) async fn execute_empty(
        &self,
        pool: &NodePool,
        candidate: &Candidate<'_>,
        reserved_at: Timestamp,
    ) -> Result<Reservation, kube::Error> {
        let name = candidate.node.name_any();
        let instance = candidate.ni.name_any();
        let cancelled = || {
            elapsed(reserved_at, Timestamp::now(), RESERVATION_TIMEOUT)
                || self.activity.quiet_since(&name) > candidate.validating_since
        };
        if cancelled() {
            return Ok(Refund);
        }
        match self.mark(candidate.node, Some(EMPTY)).await {
            Ok(()) => {}
            Err(kube::Error::Api(status)) if status.is_conflict() || status.is_not_found() => {
                return Ok(Refund);
            }
            Err(kube::Error::Api(status)) if status.is_forbidden() || status.is_invalid() => {
                tracing::warn!(node = name, %status, "Node disruption taint rejected");
                return Ok(Refund);
            }
            Err(error) => return Err(error),
        }
        let params = ListParams::default().fields(&format!("spec.nodeName={name}"));
        let pool_name = pool.name_any();
        let (ni, node, pods, current) = tokio::try_join!(
            self.instance_api.get(&instance),
            self.node_api.get(&name),
            self.pod_api.list(&params),
            self.pool_api.get(&pool_name),
        )?;
        if ni.metadata.deletion_timestamp.is_some()
            || node.metadata.deletion_timestamp.is_some()
            || node.uid() != candidate.node.uid()
        {
            return Ok(Keep);
        }
        if current.resource_version() != pool.resource_version()
            || !still_valid(candidate.ni, candidate.node, &ni, &node, EMPTY)
            || pods.items.iter().any(|pod| bound(pod).is_some())
            || !self.caches_ready().await
            || cancelled()
        {
            return self.rollback(&node, candidate.id).await;
        }
        self.delete(&ni).await?;
        tracing::info!(
            pool = pool_name,
            node = name,
            instance,
            "Reclaiming empty node"
        );
        Ok(Keep)
    }

    async fn commit_rotation(
        &self,
        pool: &NodePool,
        ni: &NodeInstance,
        node: &Node,
        checked_at: Timestamp,
    ) -> Result<bool, kube::Error> {
        let name = node.name_any();
        let instance = ni.name_any();
        let pool_name = pool.name_any();
        let (current, live, source) = tokio::try_join!(
            self.pool_api.get(&pool_name),
            self.instance_api.get(&instance),
            self.node_api.get(&name),
        )?;
        if current.resource_version() != pool.resource_version()
            || !still_valid(ni, node, &live, &source, DRIFTED)
            || self.activity.quiet_since(&name) > checked_at
            || !self.caches_ready().await
        {
            return Ok(false);
        }
        self.delete(&live).await?;
        self.activity.retire(&name);
        tracing::info!(
            pool = pool_name,
            instance,
            node = name,
            "Retiring drifted node"
        );
        Ok(true)
    }

    async fn cancel_rotation(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        record: &DisruptionRecord,
    ) -> Result<(), kube::Error> {
        if self.cancel(pool, snapshot, record).await? == Refund {
            let mut remaining = history(pool).to_vec();
            remaining.retain(|r| r != record);
            self.save(pool, &remaining).await?;
        }
        Ok(())
    }

    async fn delete(&self, ni: &NodeInstance) -> Result<(), kube::Error> {
        let params = DeleteParams::default().preconditions(Preconditions {
            uid: ni.uid(),
            resource_version: ni.resource_version(),
        });
        self.instance_api.delete(&ni.name_any(), &params).await?;
        Ok(())
    }

    async fn recover_reservations(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
    ) -> Result<Vec<DisruptionRecord>, kube::Error> {
        let mut records = Vec::new();
        for record in history(pool) {
            if self.recover(pool, snapshot, record).await? == Keep {
                records.push(record.clone());
            }
        }
        Ok(records)
    }

    pub(super) async fn recover(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        record: &DisruptionRecord,
    ) -> Result<Reservation, kube::Error> {
        if !matches!(record.reason, Empty::REASON | Drifted::REASON)
            || !elapsed(record.started_at.0, Timestamp::now(), RESERVATION_TIMEOUT)
        {
            return Ok(Keep);
        }
        self.cancel(pool, snapshot, record).await
    }

    async fn cancel(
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
