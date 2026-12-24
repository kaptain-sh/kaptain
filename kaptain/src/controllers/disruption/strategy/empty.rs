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

//! Batch empty nodes for independent deletion within each pool.

use std::sync::Arc;

use kaptain_api::v1alpha1::NodePool;
use kaptain_api::v1alpha1::node_pool::DisruptionReason;

use super::super::candidate::ByPool;
use super::super::planner::{Plan, Plans};

pub(super) fn plan<'a>(pools: &'a [Arc<NodePool>], mut candidates: ByPool<'a>) -> Plans<'a> {
    pools
        .iter()
        .filter_map(|pool| {
            let remove = candidates.remove(pool.metadata.name.as_deref()?)?;
            Some((
                pool.as_ref(),
                Plan {
                    reason: DisruptionReason::Empty,
                    remove,
                    create: Vec::new(),
                },
            ))
        })
        .collect()
}
