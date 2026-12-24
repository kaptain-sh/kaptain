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

//! Revalidate and delete independent empty nodes, refunding cancelled reservations.

use std::collections::{HashMap, HashSet};

use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodePool;
use kube::ResourceExt;
use kube::api::ListParams;

use super::super::budget::Batch;
use super::super::candidate::Candidate;
use super::super::{Controller, Snapshot, elapsed};
use super::Reservation::{Keep, Refund};
use super::{RESERVATION_TIMEOUT, Reservation, still_valid};
use crate::model::pod::bound;

impl Controller {
    pub(super) async fn execute_empty_batch(
        &self,
        pool: &NodePool,
        snapshot: &Snapshot<'_>,
        batch: Batch<'_>,
        waiting: &mut HashMap<String, Timestamp>,
        marker: &str,
    ) -> Result<(), kube::Error> {
        let mut cancelled = HashSet::new();
        for candidate in batch.candidates {
            match self
                .execute_empty(pool, &candidate, batch.started_at, marker)
                .await
            {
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
            self.refund(pool, snapshot, &cancelled).await?;
        }
        Ok(())
    }

    pub(super) async fn execute_empty(
        &self,
        pool: &NodePool,
        candidate: &Candidate<'_>,
        reserved_at: Timestamp,
        marker: &str,
    ) -> Result<Reservation, kube::Error> {
        let name = candidate.node_name;
        let instance = candidate.ni.name_any();
        let cancelled = || {
            elapsed(reserved_at, Timestamp::now(), RESERVATION_TIMEOUT)
                || self.activity.quiet_since(name) > candidate.validating_since
        };
        if cancelled() {
            return Ok(Refund);
        }
        match self.mark(candidate.node, Some(marker)).await {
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
            self.node_api.get(name),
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
            || !still_valid(candidate.ni, candidate.node, &ni, &node, marker)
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
}
