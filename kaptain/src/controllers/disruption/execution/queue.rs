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

//! Advance in-memory commands after caches sync. Every scan gives each pool a turn.

use std::collections::HashSet;
use std::sync::Arc;

use kaptain_api::v1alpha1::NodePool;
use kube::ResourceExt;

use super::super::candidate::Selection;
use super::super::planner::Planner;
use super::super::{Controller, Snapshot, history, strategy};
use super::CommandState;
use crate::controllers::node_template::NodeTemplate;
use crate::controllers::provisioning::Simulator;
use crate::providers::drift::DriftProvider;

impl Controller {
    pub(in crate::controllers::disruption) async fn process_queue(
        &mut self,
        planner: &mut Planner<impl DriftProvider<Template: NodeTemplate>, impl Simulator>,
        pools: &[Arc<NodePool>],
        snapshot: &Snapshot<'_>,
        selection: &mut Selection<'_>,
    ) -> HashSet<String> {
        let mut changed = HashSet::new();
        // Drop commands for deleted pools. Recreating a pool with the same name
        // must never adopt an old command.
        let mut pending = std::mem::take(&mut self.queue);
        for pool in pools {
            let Some(uid) = pool.metadata.uid.as_ref() else {
                continue;
            };
            let command = pending.remove(uid);
            if command.is_some()
                || history(pool).iter().any(|record| {
                    strategy::marker(record.reason).is_some()
                        && !strategy::independent(record.reason)
                        && snapshot.instances.contains_key(record.provider_id.as_str())
                })
            {
                selection.block_rotations(&pool.name_any());
            }
            if let Some(command) = command {
                match self.advance(planner, pool, snapshot, &command).await {
                    Ok(CommandState::Completed) => {
                        changed.insert(pool.name_any());
                        continue;
                    }
                    Ok(CommandState::Waiting) => {
                        self.queue.insert(uid.clone(), command);
                    }
                    Err(error) => {
                        tracing::warn!(pool = pool.name_any(), %error, "Node rotation deferred");
                        self.queue.insert(uid.clone(), command);
                        changed.insert(pool.name_any());
                        continue;
                    }
                }
            }
            if history(pool).is_empty() {
                continue;
            }
            match self.recover_reservations(pool, snapshot).await {
                Ok(false) => continue,
                Ok(true) => {}
                Err(error) => {
                    tracing::warn!(pool = pool.name_any(), %error, "Disruption recovery deferred")
                }
            }
            changed.insert(pool.name_any());
        }
        changed
    }
}
