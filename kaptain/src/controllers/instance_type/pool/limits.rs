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

//! Account for each unreleased machine once against its pool's supply limits.

use bigdecimal::{BigDecimal, ToPrimitive};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_quantity::Quantity as ParsedQuantity;
use kaptain_api::v1alpha1::node_pool::PoolLimits;

use super::PoolError;
use crate::model::resources::{RESOURCE_CPU, RESOURCE_MEMORY, ResourceList, units};
use crate::scheduling::PoolBudget;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PoolResources {
    nodes: u32,
    cpu_millis: i64,
    memory_bytes: i64,
}

impl PoolResources {
    pub(in crate::controllers) fn from_machine(
        name: &str,
        instance: Option<&ResourceList>,
        node: Option<&ResourceList>,
    ) -> Self {
        // Missing or invalid capacity blocks only the affected dimension if limited.
        let capacity = |key: &str| {
            let Some(quantity) = instance.and_then(|r| r.get(key)).or_else(|| node?.get(key))
            else {
                return i64::MAX;
            };
            match units(key, quantity) {
                Ok(value) if value > 0 => return value,
                Ok(_) => tracing::warn!(machine = name, resource = key, "Zero machine capacity"),
                Err(error) => {
                    tracing::warn!(machine = name, resource = key, %error, "Invalid machine capacity")
                }
            }
            i64::MAX
        };
        Self {
            nodes: 1,
            cpu_millis: capacity(RESOURCE_CPU),
            memory_bytes: capacity(RESOURCE_MEMORY),
        }
    }

    pub(in crate::controllers) fn charge(&mut self, machine: Self) {
        self.nodes = self.nodes.saturating_add(machine.nodes);
        self.cpu_millis = self.cpu_millis.saturating_add(machine.cpu_millis);
        self.memory_bytes = self.memory_bytes.saturating_add(machine.memory_bytes);
    }

    pub(in crate::controllers) fn within(self, limits: &PoolLimits) -> Result<bool, PoolError> {
        Ok(limits.nodes.is_none_or(|max| self.nodes <= max)
            && remaining(limits.cpu.as_ref(), RESOURCE_CPU, self.cpu_millis)? >= 0
            && remaining(limits.memory.as_ref(), RESOURCE_MEMORY, self.memory_bytes)? >= 0)
    }

    pub(in crate::controllers) fn remaining(
        self,
        limits: Option<&PoolLimits>,
    ) -> Result<PoolBudget, PoolError> {
        let cpu = limits.and_then(|l| l.cpu.as_ref());
        let memory = limits.and_then(|l| l.memory.as_ref());
        Ok(PoolBudget {
            nodes: limits
                .and_then(|l| l.nodes)
                .unwrap_or(u32::MAX)
                .saturating_sub(self.nodes),
            cores: remaining(cpu, RESOURCE_CPU, self.cpu_millis)?.max(0) / 1000,
            memory_mib: remaining(memory, RESOURCE_MEMORY, self.memory_bytes)?.max(0) >> 20,
        })
    }
}

fn remaining(
    value: Option<&Quantity>,
    resource: &'static str,
    used: i64,
) -> Result<i64, PoolError> {
    let Some(value) = value else {
        return Ok(i64::MAX);
    };
    let quantity = ParsedQuantity::try_from(value)
        .map_err(|source| PoolError::InvalidLimit { resource, source })?;
    let mut amount = BigDecimal::from(quantity);
    if resource == RESOURCE_CPU {
        amount *= 1000;
    }
    // Round the ceiling down and avoid expanding large decimal exponents.
    let limit = amount
        .clamp(BigDecimal::from(0), BigDecimal::from(i64::MAX))
        .to_i64()
        .expect("clamped quantity fits in i64");
    Ok(limit - used)
}
