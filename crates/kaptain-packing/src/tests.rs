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

use super::*;

#[test]
fn replicas_consider_uneven_splits_even_with_a_narrow_beam() {
    let mut plans = candidates(&[(); 6], 1, |node: Option<&usize>, _| {
        let state = node.copied().unwrap_or_default() + 1;
        let micro_usd_per_hour = match state {
            1..=2 => 10,
            3..=4 => 25,
            _ => 50,
        };
        Some(Quote {
            state,
            micro_usd_per_hour,
        })
    });
    let plan = plans.next().unwrap();
    assert_eq!(plan.micro_usd_per_hour, 35);
    assert_eq!(plan.assignment, [0, 0, 0, 0, 1, 1]);
    // On a price tie, try the single node before a balanced split.
    let rest: Vec<_> = plans
        .map(|p| (p.micro_usd_per_hour, p.nodes.len()))
        .collect();
    assert_eq!(rest, [(50, 1), (50, 2), (60, 2)]);
}

#[test]
fn splitting_mixed_pods_can_beat_a_single_node() {
    let pods = [(4, 10), (4, 4), (2, 12), (1, 9)];
    let offers = [
        (4, 16, 11),
        (4, 32, 15),
        (8, 16, 16),
        (8, 32, 18),
        (16, 64, 51),
    ];
    let add = |node: Option<&(u32, u32)>, pod: &(u32, u32)| {
        let (cpu, mem) = node.copied().unwrap_or_default();
        let state = (cpu + pod.0, mem + pod.1);
        let &(_, _, micro_usd_per_hour) = offers
            .iter()
            .find(|&&(c, m, _)| state.0 <= c && state.1 <= m)?;
        Some(Quote {
            state,
            micro_usd_per_hour,
        })
    };

    let single = pack(&pods, 0, add).unwrap();
    let split = pack(&pods, DEFAULT_BEAM_WIDTH, add).unwrap();
    assert_eq!(single.micro_usd_per_hour, 51);
    assert_eq!(split.micro_usd_per_hour, 29);
}

#[test]
fn mixed_pods_keep_distinct_constraints_and_assignments() {
    // The flexible pod fits either zone. Only zone A has room for both pods.
    let pods = [None, Some('b'), Some('a')];
    let plan = pack(&pods, 2, |node: Option<&(Option<char>, u32)>, zone| {
        let (current, count) = node.copied().unwrap_or_default();
        if current.is_some() && zone.is_some() && current != *zone {
            return None;
        }
        let state = (current.or(*zone), count + 1);
        let micro_usd_per_hour = match state {
            (Some('b'), 1) => 10,
            (Some('b'), _) => return None,
            (_, 1..=2) => 15,
            _ => return None,
        };
        Some(Quote {
            state,
            micro_usd_per_hour,
        })
    })
    .unwrap();
    assert_eq!(plan.assignment, [0, 1, 0]);
    assert_eq!(plan.micro_usd_per_hour, 25);
    assert_eq!(plan.nodes[0].state, (Some('a'), 2));
    assert_eq!(plan.nodes[1].state, (Some('b'), 1));
}

#[test]
fn a_single_node_wins_ties_and_indivisible_pods_must_fit() {
    let add = |node: Option<&u64>, pod: &u64| {
        let state = node.copied().unwrap_or_default() + pod;
        (state <= 8).then_some(Quote {
            state,
            micro_usd_per_hour: state,
        })
    };
    assert_eq!(pack(&[3, 5], 1, add).unwrap().nodes.len(), 1);
    assert!(pack(&[10], DEFAULT_BEAM_WIDTH, add).is_none());
    assert!(pack(&[], DEFAULT_BEAM_WIDTH, add).unwrap().nodes.is_empty());
}
