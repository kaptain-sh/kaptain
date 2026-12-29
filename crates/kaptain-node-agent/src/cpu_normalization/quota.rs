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

//! Linux CFS quota adjustment using the ratio published on the Node.

use bigdecimal::{ToPrimitive, num_bigint::BigInt};
use kaptain_api::cpu::CpuRatio;

// Linux CFS bandwidth limits (kernel/sched/core.c and MAX_BW in kernel/sched/sched.h).
pub(super) const MIN_QUOTA_US: i64 = 1_000;
pub(super) const MAX_QUOTA_US: i64 = (1 << 44) - 1;

/// Return a replacement CFS quota in microseconds for the same period, if needed.
/// Use the current declared quota on every retry, including after a restart or resize.
/// Unset (0) and unlimited (-1, cgroup v2 `max`) declarations have no finite target.
///
/// # Errors
/// Reject invalid declarations and targets above the Linux CFS maximum.
pub fn quota_update_us(
    ratio: &CpuRatio,
    declared_us: i64,
    observed_us: i64,
) -> Result<Option<i64>, &'static str> {
    match declared_us {
        -1 | 0 => return Ok(None),
        MIN_QUOTA_US..=MAX_QUOTA_US => {}
        _ => return Err("invalid declared CPU quota"),
    }
    // Divide by the published decimal exactly, then floor once to whole microseconds.
    let (digits, scale) = ratio.as_decimal().as_bigint_and_scale();
    let mut dividend = BigInt::from(declared_us);
    let mut divisor = digits.into_owned();
    if scale >= 0 {
        dividend *= BigInt::from(10).pow(scale as u32);
    } else {
        divisor *= BigInt::from(10).pow((-scale) as u32);
    }
    let target = (dividend / divisor)
        .to_i64()
        .filter(|&us| us <= MAX_QUOTA_US)
        .ok_or("normalized CPU quota exceeds the Linux CFS range")?
        .max(MIN_QUOTA_US);
    Ok((target != observed_us).then_some(target))
}

#[cfg(test)]
mod tests;
