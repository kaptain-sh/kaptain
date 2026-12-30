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

//! Normalize static constraints once for both cache lookup and candidate matching.

use std::borrow::Cow;
use std::convert::identity;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{
    Node, NodeSelector, NodeSelectorTerm, PodSpec, Taint, TopologySpreadConstraint,
};
use kaptain_api::core::v1alpha1::NodeInstance;
use kube::ResourceExt;

use super::{Eligibility, OfferingIndex, PoolView, needs_hostname};
use crate::labels::{LABEL_CAPACITY_TYPE, LABEL_HOSTNAME, LABEL_REGION, LABEL_ZONE, VolumeAliases};
use crate::model::node::{
    NO_EXECUTE, NO_SCHEDULE, TAINT_NOT_READY, TAINT_UNREACHABLE, TAINT_UNSCHEDULABLE,
};
use crate::model::requirements::{self, EXISTS, IN, NOT_IN, matches_selector};

const NODE_NAME_FIELD: &str = "metadata.name";
const LEGACY_ZONE: &str = "failure-domain.beta.kubernetes.io/zone";
const LEGACY_REGION: &str = "failure-domain.beta.kubernetes.io/region";
const EQUAL: &str = "Equal";
const HONOR: &str = "Honor";
const IGNORE: &str = "Ignore";

const TAINT_DISK_PRESSURE: &str = "node.kubernetes.io/disk-pressure";
const TAINT_MEMORY_PRESSURE: &str = "node.kubernetes.io/memory-pressure";
const TAINT_PID_PRESSURE: &str = "node.kubernetes.io/pid-pressure";
const TAINT_NETWORK_UNAVAILABLE: &str = "node.kubernetes.io/network-unavailable";

pub(super) enum MatchResult {
    Exact(BitSet),
    NeedsCheck(BitSet),
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub(super) struct PodConstraints<'a> {
    selector: Vec<(&'a str, &'a str)>,
    // AND across Pod and volume selectors, OR within each selector.
    required: Vec<Vec<Term<'a>>>,
    tolerations: Vec<Toleration<'a>>,
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Term<'a> {
    deferred: bool,
    expressions: Vec<(&'a str, &'a str, Vec<&'a str>)>,
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Toleration<'a> {
    key: &'a str,
    effect: &'a str,
    /// Exists accepts any value. Equal can explicitly require an empty value.
    value: Option<&'a str>,
}

const TOLERATE_ALL: Toleration<'static> = Toleration {
    key: "",
    effect: "",
    value: None,
};

impl<'a> PodConstraints<'a> {
    pub(super) fn new(spec: &'a PodSpec) -> Self {
        // nodeSelector is already ordered by key. Check hostname on the original pod.
        let selector = spec
            .node_selector
            .iter()
            .flatten()
            .filter(|(k, _)| k.as_str() != LABEL_HOSTNAME)
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let required = required_terms(spec)
            .into_iter()
            .map(|terms| selector_terms(terms, identity))
            .collect();
        let tolerations = sorted_unique(spec.tolerations.iter().flatten().filter_map(|t| {
            let effect = t.effect.as_deref().unwrap_or_default();
            if !matches!(effect, "" | NO_SCHEDULE | NO_EXECUTE) {
                return None;
            }
            let value = match t.operator.as_deref().unwrap_or_default() {
                "" | EQUAL => Some(t.value.as_deref().unwrap_or_default()),
                EXISTS => None,
                _ => return None,
            };
            Some(Toleration {
                key: t.key.as_deref().unwrap_or_default(),
                effect,
                value,
            })
        }));
        Self {
            selector,
            required,
            tolerations,
        }
    }

    // Domain inclusion is independent of PVCs and resource fit. Kubernetes defaults
    // to honoring node affinity and ignoring taints for topology spread.
    pub(super) fn for_spread(spec: &'a PodSpec, rule: &TopologySpreadConstraint) -> Option<Self> {
        let mut constraints = Self::new(spec);
        match rule.node_affinity_policy.as_deref().unwrap_or(HONOR) {
            IGNORE => {
                constraints.selector.clear();
                constraints.required.clear();
            }
            HONOR if !constraints.needs_identity(spec) => {}
            _ => return None,
        }
        match rule.node_taints_policy.as_deref().unwrap_or(IGNORE) {
            IGNORE => constraints.tolerations = vec![TOLERATE_ALL],
            HONOR => {}
            _ => return None,
        }
        Some(constraints)
    }

    // Anti-affinity counts residents independently of the incoming pod's node constraints.
    pub(super) fn for_anti_affinity() -> Self {
        Self {
            selector: Vec::new(),
            required: Vec::new(),
            tolerations: vec![TOLERATE_ALL],
        }
    }

    pub(super) fn includes_all(&self) -> bool {
        self.unrestricted() && self.tolerations.contains(&TOLERATE_ALL)
    }

    pub(super) fn require_volumes(&mut self, volumes: &'a VolumeTopology) {
        for selector in &volumes.selectors {
            self.required
                .push(selector_terms(&selector.node_selector_terms, |key| {
                    volumes.catalog_key(key)
                }));
        }
    }

    /// The DaemonSet controller injects these tolerations when creating each pod.
    pub(super) fn for_daemon(spec: &'a PodSpec) -> Self {
        let mut constraints = Self::new(spec);
        for (key, effect) in [
            (TAINT_NOT_READY, NO_EXECUTE),
            (TAINT_UNREACHABLE, NO_EXECUTE),
            (TAINT_DISK_PRESSURE, NO_SCHEDULE),
            (TAINT_MEMORY_PRESSURE, NO_SCHEDULE),
            (TAINT_PID_PRESSURE, NO_SCHEDULE),
            (TAINT_UNSCHEDULABLE, NO_SCHEDULE),
        ] {
            constraints.tolerations.push(Toleration {
                key,
                effect,
                value: None,
            });
        }
        if spec.host_network == Some(true) {
            constraints.tolerations.push(Toleration {
                key: TAINT_NETWORK_UNAVAILABLE,
                effect: NO_SCHEDULE,
                value: None,
            });
        }
        constraints
    }

    pub(super) fn unrestricted(&self) -> bool {
        self.selector.is_empty() && self.required.is_empty()
    }

    // A single conjunction applies independently to each dimension. OR branches
    // can bind a zone to a machine label even if every current offering matches.
    pub(super) fn couples_zones(&self) -> bool {
        self.required.iter().any(|terms| {
            terms.iter().any(|term| term.deferred)
                || (terms.len() > 1
                    && couples_type_and_zone(
                        terms.iter().flat_map(|t| t.expressions.iter().map(|e| e.0)),
                    ))
        })
    }

    // A daemon can be absent on every current offering but required on a new
    // type/zone pair. Even a single conjunction can change its placement.
    pub(super) fn daemon_couples_zones(&self) -> bool {
        couples_type_and_zone(
            self.selector
                .iter()
                .map(|&(key, _)| key)
                .chain(self.affinity_keys()),
        )
    }

    fn affinity_keys(&self) -> impl Iterator<Item = &str> + Clone {
        self.required
            .iter()
            .flatten()
            .flat_map(|t| t.expressions.iter().map(|e| e.0))
    }

    /// Resolve pool-wide predicates before building or reading the offering index.
    pub(super) fn for_pool(&self, view: PoolView<'_>) -> Option<Cow<'_, Self>> {
        if let Some(node) = &view.pool.spec.node
            && node.taints.iter().any(|t| !self.tolerates(t))
        {
            return None;
        }

        let mut fixed_selector = false;
        for &(key, expected) in &self.selector {
            let Some(actual) = view.pool_label(key) else {
                continue;
            };
            if actual != expected {
                return None;
            }
            fixed_selector = true;
        }
        let mut expressions = self.required.iter().flatten().flat_map(|t| &t.expressions);
        if !fixed_selector && !expressions.any(|(key, _, _)| view.pool_label(key).is_some()) {
            return Some(Cow::Borrowed(self));
        }

        let mut remaining = self.clone();
        remaining
            .selector
            .retain(|(key, _)| view.pool_label(key).is_none());
        for terms in &mut remaining.required {
            terms.retain_mut(|term| term.restrict_pool(view));
            if terms.is_empty() {
                return None;
            }
            // A fully resolved OR branch satisfies the whole required affinity.
            if terms
                .iter()
                .any(|t| !t.deferred && t.expressions.is_empty())
            {
                terms.clear();
            }
        }
        remaining.required.retain(|terms| !terms.is_empty());
        Some(Cow::Owned(remaining))
    }

    /// An exact type in a mandatory conjunction can drive the entire scan. A single
    /// alternative in an OR cannot restrict the other branches.
    pub(super) fn shortest_list<'b>(&self, index: &'b OfferingIndex) -> Option<&'b [usize]> {
        let expressions = self
            .required
            .iter()
            .filter(|terms| terms.len() == 1)
            .flat_map(|terms| &terms[0].expressions);
        let equalities = expressions.filter_map(|(key, op, values)| {
            let (IN, [value]) = (*op, values.as_slice()) else {
                return None;
            };
            Some((*key, *value))
        });
        self.selector
            .iter()
            .copied()
            .chain(equalities)
            .filter_map(|(key, value)| index.sparse(key, value))
            .min_by_key(|ids| ids.len())
    }

    /// A partial index result is a superset. Recheck the original OR branches on its IDs.
    pub(super) fn narrow(&self, index: &OfferingIndex, count: usize) -> MatchResult {
        let mut base = BitSet::new();
        base.get_mut().grow(count, true);
        let mut exact = true;
        for &(key, value) in &self.selector {
            exact &= index.restrict(&mut base, key, IN, &[value]);
            if base.is_empty() {
                return MatchResult::Exact(base);
            }
        }
        for terms in &self.required {
            let mut union = BitSet::with_capacity(count);
            for term in terms {
                let mut branch = base.clone();
                let mut complete = !term.deferred;
                for (key, op, values) in &term.expressions {
                    complete &= index.restrict(&mut branch, key, op, values);
                    if branch.is_empty() {
                        break;
                    }
                }
                if !branch.is_empty() {
                    union.union_with(&branch);
                    exact &= complete;
                }
            }
            base = union;
            if base.is_empty() {
                break;
            }
        }
        if exact {
            MatchResult::Exact(base)
        } else {
            MatchResult::NeedsCheck(base)
        }
    }

    /// Use the original selectors on a real node. The offering index omits hostname and fields.
    pub(super) fn matches_node(&self, spec: &PodSpec, node: &Node) -> bool {
        let name = spec.node_name.as_deref().unwrap_or_default();
        let labels = node.labels();
        let taints = node
            .spec
            .as_ref()
            .and_then(|s| s.taints.as_deref())
            .unwrap_or_default();

        (name.is_empty() || node.metadata.name.as_deref() == Some(name))
            && spec
                .node_selector
                .iter()
                .flatten()
                .all(|(k, v)| labels.get(k) == Some(v))
            && taints.iter().all(|t| self.tolerates(t))
            && required_terms(spec)
                .is_none_or(|terms| terms.iter().any(|term| matches_term(term, node)))
    }

    // Hostnames and fields are omitted from the normalized cache key.
    pub(super) fn needs_identity(&self, spec: &PodSpec) -> bool {
        needs_hostname(spec) || self.required.iter().flatten().any(|term| term.deferred)
    }

    /// The provider may still select any value permitted by the instance.
    pub(super) fn matches_instance(&self, spec: &PodSpec, instance: &NodeInstance) -> bool {
        !needs_hostname(spec) && self.accepts_instance(instance)
    }

    pub(super) fn accepts_instance(&self, instance: &NodeInstance) -> bool {
        if instance.spec.taints.iter().any(|t| !self.tolerates(t)) {
            return false;
        }
        let guaranteed = |key: &str, op: &str, values: &[&str]| {
            if let Some(value) = instance.labels().get(key) {
                return requirements::matches(op, values, Some(value));
            }
            instance
                .spec
                .requirements
                .iter()
                .filter(|r| r.key == key)
                .any(|r| requirements::guarantees(r, op, values))
        };

        self.selector
            .iter()
            .all(|&(key, value)| guaranteed(key, IN, &[value]))
            && self.required.iter().all(|terms| {
                terms.iter().any(|term| {
                    !term.deferred
                        && term
                            .expressions
                            .iter()
                            .all(|(key, op, values)| guaranteed(key, op, values))
                })
            })
    }

    pub(super) fn tolerates(&self, taint: &Taint) -> bool {
        if !matches!(taint.effect.as_str(), NO_SCHEDULE | NO_EXECUTE) {
            return true;
        }
        self.tolerations.iter().any(|t| {
            if !t.effect.is_empty() && t.effect != taint.effect {
                return false;
            }
            match t.value {
                None => t.key.is_empty() || t.key == taint.key,
                Some(value) => {
                    t.key == taint.key && value == taint.value.as_deref().unwrap_or_default()
                }
            }
        })
    }

    pub(super) fn evaluate(&self, view: PoolView<'_>, id: usize) -> Eligibility {
        self.evaluate_labels(|key| view.label(id, key))
    }

    pub(super) fn evaluate_labels<'b>(
        &self,
        label: impl Fn(&str) -> Option<&'b str>,
    ) -> Eligibility {
        if self
            .selector
            .iter()
            .any(|&(key, value)| label(key) != Some(value))
        {
            return Eligibility::Rejected;
        }
        let mut state = Eligibility::Matched;
        for terms in &self.required {
            let mut best = Eligibility::Rejected;
            for term in terms {
                if term
                    .expressions
                    .iter()
                    .all(|(key, op, values)| requirements::matches(op, values, label(key)))
                {
                    if !term.deferred {
                        best = Eligibility::Matched;
                        break;
                    }
                    best = Eligibility::Deferred;
                }
            }
            if best == Eligibility::Rejected {
                return best;
            }
            state = state.min(best);
        }
        state
    }

    pub(super) fn heap_bytes(&self) -> usize {
        fn bytes<T>(items: &Vec<T>) -> usize {
            items.capacity() * size_of::<T>()
        }
        let mut total = bytes(&self.selector) + bytes(&self.tolerations);
        total += bytes(&self.required);
        for terms in &self.required {
            total += bytes(terms);
            for term in terms {
                total += bytes(&term.expressions);
                for (_, _, values) in &term.expressions {
                    total += bytes(values);
                }
            }
        }
        total
    }
}

fn couples_type_and_zone<'a>(mut keys: impl Iterator<Item = &'a str> + Clone) -> bool {
    // Only single-capacity plans can expand across zones.
    keys.clone().any(|key| key == LABEL_ZONE)
        && keys.any(|key| !matches!(key, LABEL_ZONE | LABEL_CAPACITY_TYPE))
}

fn required_terms(spec: &PodSpec) -> Option<&[NodeSelectorTerm]> {
    let affinity = spec.affinity.as_ref()?.node_affinity.as_ref()?;
    let required = affinity
        .required_during_scheduling_ignored_during_execution
        .as_ref()?;
    Some(&required.node_selector_terms)
}

/// Preserve the original selectors for Ready nodes, where the CSI labels must exist.
pub(crate) struct VolumeTopology {
    pub(crate) selectors: Vec<NodeSelector>,
    pub(crate) aliases: VolumeAliases,
}

impl VolumeTopology {
    fn catalog_key<'a>(&self, key: &'a str) -> &'a str {
        match key {
            LEGACY_ZONE => LABEL_ZONE,
            LEGACY_REGION => LABEL_REGION,
            _ => self
                .aliases
                .iter()
                .find_map(|&(alias, target)| (alias == key).then_some(target))
                .unwrap_or(key),
        }
    }
}

fn selector_terms<'a>(
    terms: &'a [NodeSelectorTerm],
    label_key: impl Fn(&'a str) -> &'a str,
) -> Vec<Term<'a>> {
    sorted_unique(
        terms
            .iter()
            .filter_map(|term| Term::from_selector(term, &label_key)),
    )
}

pub(super) fn matches_volumes(selectors: &[NodeSelector], node: &Node) -> bool {
    selectors.iter().all(|selector| {
        selector
            .node_selector_terms
            .iter()
            .any(|term| matches_term(term, node))
    })
}

fn matches_term(term: &NodeSelectorTerm, node: &Node) -> bool {
    let expressions = term.match_expressions.as_deref().unwrap_or_default();
    let fields = term.match_fields.as_deref().unwrap_or_default();

    !(expressions.is_empty() && fields.is_empty())
        && expressions
            .iter()
            .all(|r| matches_selector(r, node.labels().get(&r.key).map(String::as_str)))
        && fields
            .iter()
            .all(|r| r.key == NODE_NAME_FIELD && matches_selector(r, node.metadata.name.as_deref()))
}

impl<'a> Term<'a> {
    fn restrict_pool(&mut self, view: PoolView<'_>) -> bool {
        let mut viable = true;
        self.expressions.retain(|(key, op, values)| {
            let Some(actual) = view.pool_label(key) else {
                return true;
            };
            viable &= requirements::matches(op, values, Some(actual));
            false
        });
        viable
    }

    fn from_selector(
        term: &'a NodeSelectorTerm,
        label_key: impl Fn(&'a str) -> &'a str,
    ) -> Option<Self> {
        // Keep unknowns on their own OR branch. Their actual values are rechecked per pod.
        let mut deferred = term
            .match_fields
            .as_ref()
            .is_some_and(|fields| !fields.is_empty());
        let expressions = sorted_unique(term.match_expressions.iter().flatten().filter_map(|r| {
            if r.key == LABEL_HOSTNAME {
                deferred = true;
                return None;
            }
            let values = r.values.iter().flatten().map(String::as_str);
            let values = match r.operator.as_str() {
                IN | NOT_IN => sorted_unique(values),
                _ => values.collect(),
            };
            Some((label_key(&r.key), r.operator.as_str(), values))
        }));
        // An empty term cannot match. A term containing only unknowns is still viable.
        (deferred || !expressions.is_empty()).then_some(Self {
            deferred,
            expressions,
        })
    }
}

fn sorted_unique<T: Ord>(items: impl Iterator<Item = T>) -> Vec<T> {
    let mut values: Vec<_> = items.collect();
    values.sort_unstable();
    values.dedup();
    values
}
