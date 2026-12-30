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

//! Compare the cost of one replacement node with splitting the same pods across two.
//! The caller supplies placement and pricing from a single scheduling snapshot.
//! Joint quotas, fallback prices and savings against the source still need validation.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

/// Recommended search width for mixed workloads.
pub const DEFAULT_BEAM_WIDTH: usize = 16;

/// A feasible group of pods and the estimated cost of the entire node.
#[derive(Clone, Debug)]
pub struct Quote<S> {
    /// Caller-owned aggregate, e.g. requests and the remaining eligible offerings.
    pub state: S,
    /// Millionths of a US dollar per hour, including per-node overhead.
    pub micro_usd_per_hour: u64,
}

#[derive(Debug)]
pub struct Plan<S> {
    pub nodes: Vec<Quote<S>>,
    /// Index into `nodes` for each pod, in input order.
    pub assignment: Vec<usize>,
    /// Combined hourly cost in millionths of a US dollar.
    pub micro_usd_per_hour: u64,
}

/// Pack every pod exactly once, preferring one node on price ties.
///
/// Pass the most constrained pods first. Equal keys must be interchangeable in
/// requests, constraints and eligible offerings. For identical keys all split
/// sizes are considered. Mixed loads retain up to `beam_width` splits per step
/// and can miss the optimum. Zero disables splitting.
///
/// `add` extends a group (`None` for an empty node) without mutating it. Return
/// `None` if no known-price offering fits. Adding pods must not make a rejected
/// group feasible. The search returns `None` if it finds no complete plan.
/// Empty input needs no nodes.
///
/// ```
/// use kaptain_packing::{DEFAULT_BEAM_WIDTH, Quote, pack};
///
/// // Four interchangeable pods, each requesting 3 cores and 10 GiB.
/// let plan = pack(&[(3, 10); 4], DEFAULT_BEAM_WIDTH, |node: Option<&(u32, u32)>, pod| {
///     let (cpu, gib) = node.copied().unwrap_or_default();
///     let state = (cpu + pod.0, gib + pod.1);
///     let micro_usd_per_hour = match state {
///         (..=8, ..=32) => 180_000,
///         (..=16, ..=64) => 510_000,
///         _ => return None,
///     };
///     Some(Quote { state, micro_usd_per_hour })
/// }).unwrap();
/// assert_eq!(plan.assignment, [0, 0, 1, 1]);
/// assert_eq!(plan.micro_usd_per_hour, 360_000);
/// ```
pub fn pack<P: Eq, S: Clone>(
    pods: &[P],
    beam_width: usize,
    add: impl FnMut(Option<&S>, &P) -> Option<Quote<S>>,
) -> Option<Plan<S>> {
    candidates(pods, beam_width, add).next()
}

/// Return complete plans in price order so callers can check joint constraints
/// such as quota and topology before accepting a replacement. Reconstruct pod
/// assignments lazily, even when there are many possible replica splits.
pub fn candidates<P: Eq, S: Clone>(
    pods: &[P],
    beam_width: usize,
    mut add: impl FnMut(Option<&S>, &P) -> Option<Quote<S>>,
) -> impl Iterator<Item = Plan<S>> {
    let n = pods.len();
    let mut prefixes: Vec<Quote<S>> = Vec::new();
    for pod in pods {
        let Some(quote) = add(prefixes.last().map(|q| &q.state), pod) else {
            break;
        };
        prefixes.push(quote);
    }
    // Keep the single-node baseline outside the beam. A zero-sized right
    // partition wins ties. Heap construction is linear in the replica count.
    let mut prices = Vec::new();
    if prefixes.len() == n {
        let price = prefixes.last().map_or(0, |q| q.micro_usd_per_hour);
        prices.push(Reverse((price, 0)));
    }
    let mut history = Vec::new();
    let mut beam = Vec::new();
    if beam_width != 0 && n > 1 {
        if pods.iter().all(|p| p == &pods[0]) {
            prices.extend((1..=n / 2).filter_map(|right| {
                let a = prefixes.get(n - right - 1)?;
                let b = &prefixes[right - 1];
                let price = a.micro_usd_per_hour.checked_add(b.micro_usd_per_hour)?;
                Some(Reverse((price, right)))
            }));
        } else {
            beam = mixed(pods, beam_width, &prefixes, add, &mut history);
            prices.extend(
                beam.iter()
                    .enumerate()
                    .map(|(i, split)| Reverse((split.micro_usd_per_hour, i + 1))),
            );
            // Mixed partitions are already in price order.
            beam.reverse();
        }
    }
    let mut prices = BinaryHeap::from(prices);
    std::iter::from_fn(move || {
        let Reverse((micro_usd_per_hour, right)) = prices.pop()?;
        let mut assignment = vec![0; n];
        let nodes = if right == 0 {
            prefixes.last().cloned().into_iter().collect()
        } else if let Some(split) = beam.pop() {
            let mut cursor = Some(split.last_right);
            while let Some(index) = cursor {
                let (pod, previous) = history[index];
                assignment[pod] = 1;
                cursor = previous;
            }
            split.nodes.into()
        } else {
            assignment[n - right..].fill(1);
            vec![prefixes[n - right - 1].clone(), prefixes[right - 1].clone()]
        };
        Some(Plan {
            nodes,
            assignment,
            micro_usd_per_hour,
        })
    })
}

struct Split<S> {
    nodes: [Quote<S>; 2],
    micro_usd_per_hour: u64,
    // Index of the last placement on the right node in the shared history.
    last_right: usize,
}

impl<S> Split<S> {
    fn new(left: Quote<S>, right: Quote<S>, last_right: usize) -> Option<Self> {
        let micro_usd_per_hour = left
            .micro_usd_per_hour
            .checked_add(right.micro_usd_per_hour)?;
        Some(Self {
            nodes: [left, right],
            micro_usd_per_hour,
            last_right,
        })
    }
}

fn mixed<P, S: Clone>(
    pods: &[P],
    width: usize,
    prefixes: &[Quote<S>],
    mut add: impl FnMut(Option<&S>, &P) -> Option<Quote<S>>,
    history: &mut Vec<(usize, Option<usize>)>,
) -> Vec<Split<S>> {
    let mut beam: Vec<Split<S>> = Vec::new();
    // Anchor the first pod on node 0 so each partition is explored only once.
    for (i, pod) in pods.iter().enumerate().skip(1) {
        let mut next = Vec::with_capacity(2 * beam.len() + 1);
        // Keep only right-side placements. Branches share the earlier steps.
        let mut record_right = |previous| {
            history.push((i, previous));
            history.len() - 1
        };
        if let Some(left) = prefixes.get(i - 1)
            && let Some(right) = add(None, pod)
        {
            next.extend(Split::new(left.clone(), right, record_right(None)));
        }
        for split in beam {
            let [left, right] = split.nodes;
            if let Some(node) = add(Some(&left.state), pod) {
                next.extend(Split::new(node, right.clone(), split.last_right));
            }
            if let Some(node) = add(Some(&right.state), pod) {
                let last_right = record_right(Some(split.last_right));
                next.extend(Split::new(left, node, last_right));
            }
        }
        if next.is_empty() && i >= prefixes.len() {
            return Vec::new();
        }
        next.sort_by_key(|s| s.micro_usd_per_hour);
        next.truncate(width);
        beam = next;
    }
    beam
}

#[cfg(test)]
mod tests;
