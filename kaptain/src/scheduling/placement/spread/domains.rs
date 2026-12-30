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

//! A domain can be eligible for counting even when a particular pod cannot fit there.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use bit_set::BitSet;
use k8s_openapi::api::core::v1::{Pod, PodSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::{
    Constraint, DomainId, DomainMask, GroupId, Matches, SnapshotMismatch, Topology,
};
use kube::ResourceExt;
use kube::core::{Selector, SelectorExt};

use super::{PodHosts, Target};
use crate::labels::LABEL_HOSTNAME;
use crate::model::Eligibility;
use crate::model::pod::completed;
use crate::model::requirements::{DOES_NOT_EXIST, IN};
use crate::scheduling::constraints::PodConstraints;
use crate::scheduling::placement::Allowed;
use crate::scheduling::placement::anti_affinity::{Rule, selector};
use crate::scheduling::{
    CHECKS_PER_YIELD, Demand, OfferingIndex, Plan, PoolView, hard_spread, required_anti_affinity,
};

#[derive(PartialEq, Eq)]
struct Predicate<'a> {
    selector: Option<Selector>,
    scope: Arc<PodConstraints<'a>>,
}

impl Hash for Predicate<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.selector.as_ref().map(Selector::to_string).hash(state);
        self.scope.hash(state);
    }
}

#[derive(Clone, Copy)]
pub(super) enum Host<'a> {
    Existing(Target<'a>),
    Offering(PoolView<'a>, usize),
}

impl<'a> Host<'a> {
    fn label(self, key: &str) -> Option<Cow<'a, str>> {
        match self {
            Self::Existing(target) => target.label(key),
            Self::Offering(pool, id) => pool.label(id, key).map(Cow::Borrowed),
        }
    }

    fn included(self, scope: &PodConstraints<'_>) -> bool {
        match self {
            Self::Existing(Target::Ready(node)) => {
                node.spec
                    .iter()
                    .flat_map(|s| s.taints.iter().flatten())
                    .all(|t| scope.tolerates(t))
                    && scope.evaluate_labels(|key| node.labels().get(key).map(String::as_str))
                        == Eligibility::Matched
            }
            Self::Existing(Target::InFlight(instance, _)) => scope.accepts_instance(instance),
            Self::Offering(pool, id) => {
                pool.pool
                    .spec
                    .node
                    .iter()
                    .flat_map(|n| &n.taints)
                    .all(|t| scope.tolerates(t))
                    && scope.evaluate(pool, id) == Eligibility::Matched
            }
        }
    }
}

/// Packing may change the machine or pool after domain assignment. Preserve
/// membership in every overlapping spread group that counted this placement.
#[derive(PartialEq, Eq, Hash)]
pub(in crate::scheduling) struct Launch<'a> {
    // Cheaper must distinguish pods with different topology constraints.
    dynamic: Vec<Selection<'a>>,
    labels: Vec<(&'a str, Option<String>)>,
    scopes: Vec<(Arc<PodConstraints<'a>>, bool)>,
}

impl Launch<'_> {
    pub(in crate::scheduling) fn compatible(&self, pool: PoolView<'_>, id: usize) -> bool {
        let host = Host::Offering(pool, id);
        self.labels
            .iter()
            .all(|(key, value)| host.label(key).as_deref() == value.as_deref())
            && self
                .scopes
                .iter()
                .all(|(scope, included)| host.included(scope) == *included)
    }

    /// Apply the pool index first. Only unindexed labels and scope policies
    /// require a per-offering check.
    pub(in crate::scheduling) async fn restrict(
        &self,
        pool: PoolView<'_>,
        ids: &mut BitSet,
    ) -> Option<&Self> {
        let mut check = !self.scopes.is_empty();
        for (key, value) in &self.labels {
            if let Some(fixed) = pool.pool_label(key) {
                if Some(fixed) != value.as_deref() {
                    ids.clear();
                    return None;
                }
                continue;
            }
            let index = pool.index.get_or_init(|| OfferingIndex::build(pool)).await;
            let indexed = match value {
                Some(value) => index.restrict(ids, key, IN, &[value]),
                None => index.restrict(ids, key, DOES_NOT_EXIST, &[]),
            };
            check |= !indexed;
        }
        check.then_some(self)
    }

    pub(in crate::scheduling) fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of_val(self.dynamic.as_slice())
            + size_of_val(self.labels.as_slice())
            + size_of_val(self.scopes.as_slice())
            + self
                .labels
                .iter()
                .filter_map(|(_, v)| v.as_ref())
                .map(String::capacity)
                .sum::<usize>()
    }
}

/// Each key has its own domain IDs, selector index, and inclusion scopes.
#[derive(Default)]
pub(super) struct Domains<'a> {
    indices: HashMap<&'a str, usize>,
    pub(super) keys: Vec<Dimension<'a>>,
    // Each profile groups offerings that contribute the same empty domains.
    scopes: HashMap<Arc<PodConstraints<'a>>, usize>,
    profiles: Vec<Vec<BitSet>>,
    unrestricted: BitSet,
}

#[derive(Default)]
pub(super) struct Dimension<'a> {
    name: &'a str,
    topology: Topology<Predicate<'a>>,
    // A selector and its rule owners must avoid one another in either placement order.
    owners: HashMap<GroupId, GroupId>,
    // Selected nominations whose provider has not pinned a domain yet.
    unresolved: HashSet<GroupId>,
    by_scope: HashMap<Arc<PodConstraints<'a>>, DomainMask>,
    pub(super) targets: Vec<Option<DomainId>>,
    pub(super) offerings: Vec<Vec<Option<DomainId>>>,
    source: DomainSource,
}

#[derive(Default)]
enum DomainSource {
    #[default]
    Static,
    Dynamic(DynamicDomains),
}

#[derive(Default)]
struct DynamicDomains {
    groups: HashMap<GroupId, usize>,
    plans: Vec<DomainId>,
    checks: HashMap<Constraint, Vec<DomainId>>,
}

impl DynamicDomains {
    fn register(
        &mut self,
        topology: &mut Topology<Predicate<'_>>,
        index: usize,
        profile: Option<&BitSet>,
    ) -> Result<(), SnapshotMismatch> {
        if index == self.plans.len() {
            self.plans.push(topology.domain(&format!("plan/{index}")));
        }
        for (&group, &scope) in &self.groups {
            let eligible = profile.is_some_and(|p| p.contains(scope));
            topology.set_eligible(group, self.plans[index], eligible)?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Rules {
    spread: Vec<(usize, Constraint)>,
    anti: Vec<(usize, GroupId)>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct Selection<'a> {
    pub(super) key: usize,
    pub(super) rule: Option<Constraint>,
    matches: Matches,
    avoid: Vec<GroupId>,
    scopes: Vec<Arc<PodConstraints<'a>>>,
}

fn hint<'a>(
    pod: &'a Pod,
    labels: Option<&'a LabelSelector>,
    keys: &'a Option<Vec<String>>,
) -> Option<(&'a str, &'a str)> {
    labels?
        .match_labels
        .as_ref()
        .and_then(|m| m.first_key_value())
        .or_else(|| {
            keys.as_ref()?
                .iter()
                .find_map(|k| pod.labels().get_key_value(k))
        })
        .map(|(k, v)| (k.as_str(), v.as_str()))
}

impl<'a> Dimension<'a> {
    pub(super) fn fixed(&self) -> bool {
        matches!(self.source, DomainSource::Static)
    }

    // Anti-affinity exclusions only grow during a pass. Spread can reopen domains.
    pub(super) fn projection(
        &self,
        selection: &Selection<'_>,
    ) -> Result<Allowed, SnapshotMismatch> {
        Ok(Allowed {
            key: selection.key,
            mask: self.topology.empty_domains(&selection.avoid)?,
            allow_missing: selection.rule.is_none(),
        })
    }

    pub(super) fn filters(
        &self,
        selection: &Selection<'_>,
        allowed: &mut Vec<Allowed>,
    ) -> Result<bool, SnapshotMismatch> {
        let mut filter = self.projection(selection)?;
        if let Some(rule) = &selection.rule {
            let simulation = self.topology.simulate();
            let mask = match &filter.mask {
                Some(mask) => {
                    simulation.allowed(mask, std::slice::from_ref(rule), &selection.matches)?
                }
                None => simulation.allowed_domains(rule, &selection.matches)?,
            };
            if mask.is_empty() && self.fixed() {
                return Ok(false);
            }
            filter.mask = Some(mask);
        }
        if filter.mask.is_some() {
            allowed.push(filter);
        }
        Ok(true)
    }

    pub(super) fn unresolved(&self, selection: &Selection<'_>) -> bool {
        selection.avoid.iter().any(|g| self.unresolved.contains(g))
    }

    pub(super) fn permits(&self, filter: &Allowed, i: usize) -> bool {
        match &self.source {
            DomainSource::Static => true,
            DomainSource::Dynamic(state) => filter.permits(Some(state.plans[i])),
        }
    }

    fn label<'h>(&self, host: Host<'h>) -> Option<Cow<'h, str>> {
        match (&self.source, host) {
            (DomainSource::Dynamic(_), Host::Offering(..)) => None,
            _ => host.label(self.name),
        }
    }

    fn domain(&self, host: Host<'_>) -> Option<DomainId> {
        self.topology.lookup(&self.label(host)?)
    }

    async fn eligible<'h>(
        &mut self,
        scope: &PodConstraints<'_>,
        hosts: impl Iterator<Item = Host<'h>>,
        sources: &[&str],
    ) -> Result<DomainMask, SnapshotMismatch> {
        let mut eligible = HashSet::new();
        for (i, host) in hosts.enumerate() {
            if i > 0 && i.is_multiple_of(CHECKS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !self.fixed() {
                if let Host::Offering(..) = host {
                    break;
                }
                if let Host::Existing(Target::Ready(node)) = host
                    && let Some(name) = node.metadata.name.as_deref()
                    && sources.contains(&name)
                {
                    continue;
                }
            }
            let Some(value) = self.label(host) else {
                continue;
            };
            let domain = self.topology.domain(&value);
            if !eligible.contains(&domain) && host.included(scope) {
                eligible.insert(domain);
            }
        }
        self.topology.mask(eligible)
    }

    fn select(
        &self,
        pod: &Pod,
        mut include: impl FnMut(&Arc<PodConstraints<'a>>) -> bool,
    ) -> Matches {
        self.topology.matching(
            pod.metadata.namespace.as_deref().unwrap_or_default(),
            pod.labels(),
            |key| {
                key.selector
                    .as_ref()
                    .is_some_and(|s| s.matches(pod.labels()))
                    && include(&key.scope)
            },
        )
    }
}

struct GroupSpec<'s> {
    namespace: &'s str,
    selector: Option<Selector>,
    hint: Option<(&'s str, &'s str)>,
    anti: bool,
}

impl<'a> Domains<'a> {
    pub(super) async fn rules<'h>(
        &mut self,
        pod: &'a Pod,
        spec: &'a PodSpec,
        hosts: impl Iterator<Item = Host<'h>> + Clone,
        sources: &[&str],
    ) -> Result<Option<Rules>, SnapshotMismatch> {
        let mut rules = Rules::default();
        for rule in hard_spread(spec) {
            let keys = rule.match_label_keys.as_deref().unwrap_or_default();
            let (Some(namespace), Some(scope), Ok(selector)) = (
                pod.metadata.namespace.as_deref(),
                PodConstraints::for_spread(spec, rule),
                rule.label_selector
                    .as_ref()
                    .map(|l| selector(pod, l, keys, &[]))
                    .transpose(),
            ) else {
                return Ok(None);
            };
            let min_domains = rule.min_domains.unwrap_or(1);
            if rule.topology_key.is_empty() || rule.max_skew < 1 || min_domains < 1 {
                return Ok(None);
            }
            let spec = GroupSpec {
                namespace,
                selector,
                hint: hint(pod, rule.label_selector.as_ref(), &rule.match_label_keys),
                anti: false,
            };
            let (key, group) = self
                .group(&rule.topology_key, scope, spec, hosts.clone(), sources)
                .await?;
            rules.spread.push((
                key,
                Constraint {
                    group,
                    max_skew: rule.max_skew as usize,
                    min_domains: min_domains as usize,
                },
            ));
        }
        for term in required_anti_affinity(spec) {
            let Some(labels) = &term.label_selector else {
                continue;
            };
            let Some((selector, namespaces)) = Rule::new(pod, term, labels).resolve() else {
                return Ok(None);
            };
            if term.topology_key.is_empty() {
                return Ok(None);
            }
            let hint = hint(pod, Some(labels), &term.match_label_keys);
            for ns in namespaces {
                let spec = GroupSpec {
                    namespace: &ns,
                    selector: Some(selector.clone()),
                    hint,
                    anti: true,
                };
                let scope = PodConstraints::for_anti_affinity();
                rules.anti.push(
                    self.group(&term.topology_key, scope, spec, hosts.clone(), sources)
                        .await?,
                );
            }
        }
        Ok(Some(rules))
    }

    async fn group<'h>(
        &mut self,
        name: &'a str,
        scope: PodConstraints<'a>,
        spec: GroupSpec<'_>,
        hosts: impl Iterator<Item = Host<'h>>,
        sources: &[&str],
    ) -> Result<(usize, GroupId), SnapshotMismatch> {
        let index = *self.indices.entry(name).or_insert_with(|| {
            let index = self.keys.len();
            let source = match name {
                LABEL_HOSTNAME => DomainSource::Dynamic(DynamicDomains::default()),
                _ => DomainSource::Static,
            };
            self.keys.push(Dimension {
                name,
                source,
                ..Default::default()
            });
            index
        });
        let key = &mut self.keys[index];
        let (scope, mask) = if let Some((scope, mask)) = key.by_scope.get_key_value(&scope) {
            (Arc::clone(scope), mask)
        } else {
            let mask = key.eligible(&scope, hosts, sources).await?;
            let scope = Arc::new(scope);
            let mask: &DomainMask = key.by_scope.entry(Arc::clone(&scope)).or_insert(mask);
            (scope, mask)
        };
        let predicate = Predicate {
            selector: spec.selector,
            scope: Arc::clone(&scope),
        };
        let group = key
            .topology
            .group(spec.namespace, predicate, spec.hint, mask)?;
        if spec.anti
            && let Entry::Vacant(entry) = key.owners.entry(group)
        {
            entry.insert(key.topology.unindexed_group(mask)?);
        }
        if let DomainSource::Dynamic(state) = &mut key.source {
            let next = self.scopes.len();
            let id = *self.scopes.entry(scope).or_insert(next);
            state.groups.insert(group, id);
            if let Some(&owners) = key.owners.get(&group) {
                state.groups.insert(owners, id);
            }
        }
        Ok((index, group))
    }

    /// Resolve label strings once per batch. Target and offering order stays fixed.
    pub(super) async fn index_hosts<'h>(
        &mut self,
        targets: &[(&str, Target<'h>)],
        pools: &[PoolView<'_>],
    ) {
        for key in &mut self.keys {
            for &(_, target) in targets {
                tokio::task::consume_budget().await;
                key.targets
                    .push(key.domain(Host::Existing(target.registered())));
            }
            if !key.fixed() {
                continue;
            }
            for &pool in pools {
                let mut values = Vec::with_capacity(pool.indices.len());
                for id in 0..pool.indices.len() {
                    if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                        tokio::task::yield_now().await;
                    }
                    values.push(key.domain(Host::Offering(pool, id)));
                }
                key.offerings.push(values);
            }
        }

        if self.scopes.keys().all(|s| s.includes_all()) {
            self.unrestricted.extend(0..self.scopes.len());
            return;
        }
        for &pool in pools {
            let mut profiles = Vec::with_capacity(pool.indices.len());
            for id in 0..pool.indices.len() {
                if id > 0 && id.is_multiple_of(CHECKS_PER_YIELD) {
                    tokio::task::yield_now().await;
                }
                let host = Host::Offering(pool, id);
                profiles.push(
                    self.scopes
                        .iter()
                        .filter_map(|(s, &i)| host.included(s).then_some(i))
                        .collect(),
                );
            }
            self.profiles.push(profiles);
        }
    }

    pub(super) fn profile(&self, pool: usize, id: usize) -> Option<&BitSet> {
        self.profiles.get(pool).map(|ids| &ids[id])
    }

    pub(super) fn selections(
        &self,
        pod: &Pod,
        rules: &Rules,
    ) -> Result<Vec<Selection<'a>>, SnapshotMismatch> {
        let mut selections = Vec::new();
        for (key, dimension) in self.keys.iter().enumerate() {
            // Kubernetes permits one hard spread constraint per topology key.
            let rule = rules
                .spread
                .iter()
                .find(|(i, _)| *i == key)
                .map(|&(_, rule)| rule);
            let mut scopes = Vec::new();
            let mut matches = dimension.select(pod, |scope| {
                if dimension.fixed() && !scope.includes_all() {
                    scopes.push(Arc::clone(scope));
                }
                true
            });
            let mut avoid: Vec<_> = matches
                .iter()
                .filter_map(|id| dimension.owners.get(&id).copied())
                .collect();
            for &(_, group) in rules.anti.iter().filter(|(i, _)| *i == key) {
                avoid.push(group);
                matches.insert(dimension.owners[&group])?;
            }
            if rule.is_some() || !matches.is_empty() {
                selections.push(Selection {
                    key,
                    rule,
                    matches,
                    avoid,
                    scopes,
                });
            }
        }
        Ok(selections)
    }

    pub(super) fn launch(
        &self,
        host: Host<'_>,
        selections: &[Selection<'a>],
        replacement: bool,
        profile: Option<&BitSet>,
    ) -> Launch<'a> {
        let mut dynamic = Vec::new();
        let mut scopes = Vec::new();
        let mut labels = Vec::with_capacity(selections.len());
        for selection in selections {
            let key = &self.keys[selection.key];
            if !key.fixed() {
                if replacement {
                    dynamic.push(selection.clone());
                }
                continue;
            }
            labels.push((key.name, host.label(key.name).map(Cow::into_owned)));
            scopes.extend(
                selection
                    .scopes
                    .iter()
                    .map(|s| (Arc::clone(s), host.included(s))),
            );
        }
        if !replacement && let Some(profile) = profile {
            // Reuse the existing fallback check for all relevant inclusion policies.
            scopes.extend(
                self.scopes
                    .iter()
                    .filter(|(s, _)| !s.includes_all())
                    .map(|(scope, &id)| (Arc::clone(scope), profile.contains(id))),
            );
        }
        Launch {
            dynamic,
            labels,
            scopes,
        }
    }

    /// Replay each Cheaper quote before checking final skew and anti-affinity.
    pub(super) fn validate(
        &mut self,
        pools: &[PoolView<'_>],
        plan: &mut Plan<'_>,
        placements: Option<&mut dyn Iterator<Item = (&Demand<'_>, usize)>>,
    ) -> Result<HashMap<GroupId, usize>, SnapshotMismatch> {
        let mut conflicts = HashMap::new();
        if self.scopes.is_empty() || plan.nodes.is_empty() {
            return Ok(conflicts);
        }
        let replacement = placements.is_some();
        let moves: Vec<_> = placements
            .into_iter()
            .flatten()
            .filter_map(|(demand, i)| Some((&demand.launch.as_ref()?.dynamic, i)))
            .collect();
        for (index, key) in self.keys.iter_mut().enumerate() {
            let DomainSource::Dynamic(state) = &mut key.source else {
                continue;
            };
            // Only Cheaper can replace existing plans or shrink a previous quote.
            let start = if replacement { 0 } else { state.plans.len() };
            for i in start..state.plans.len().max(plan.nodes.len()) {
                let profile =
                    plan.nodes
                        .get_mut(i)
                        .map(|node| match self.profiles.get(node.pool) {
                            Some(ids) => node.pin_profile(pools[node.pool], ids),
                            None => &self.unrestricted,
                        });
                state.register(&mut key.topology, i, profile)?;
            }
            let mut simulation = key.topology.simulate();
            let mut checks = Cow::Borrowed(&state.checks);
            for &(rules, i) in &moves {
                if let Some(selection) = rules.iter().find(|s| s.key == index) {
                    let domain = state.plans[i];
                    for &group in &selection.avoid {
                        if !simulation.is_empty_in(group, domain)? {
                            conflicts.insert(group, key.topology.eligible_count(group)?);
                            return Ok(conflicts);
                        }
                    }
                    simulation.record(domain, &selection.matches)?;
                    if let Some(rule) = selection.rule {
                        checks.to_mut().entry(rule).or_default().push(domain);
                    }
                }
            }
            for (rule, domains) in checks.iter() {
                let allowed = simulation.current_domains(rule)?;
                if domains.iter().any(|&id| !allowed.contains(id)) {
                    conflicts.insert(rule.group, key.topology.eligible_count(rule.group)?);
                }
            }
        }
        Ok(conflicts)
    }

    pub(super) fn reset(&mut self) -> Result<(), SnapshotMismatch> {
        for key in &mut self.keys {
            key.topology.clear_counts();
            if let DomainSource::Dynamic(state) = &mut key.source {
                for i in 0..state.plans.len() {
                    state.register(&mut key.topology, i, None)?;
                }
                state.plans.clear();
                state.checks.clear();
            }
        }
        Ok(())
    }

    // An unrelated selector can still introduce an empty eligible domain.
    pub(super) fn reserve(
        &mut self,
        index: usize,
        pool: usize,
        id: usize,
    ) -> Result<(), SnapshotMismatch> {
        let profile = self
            .profiles
            .get(pool)
            .map_or(&self.unrestricted, |ids| &ids[id]);
        for key in &mut self.keys {
            if let DomainSource::Dynamic(state) = &mut key.source
                && state.plans.len() == index
            {
                state.register(&mut key.topology, index, Some(profile))?;
            }
        }
        Ok(())
    }

    pub(super) fn record(
        &mut self,
        pod: &Pod,
        host: Host<'_>,
        plan: Option<usize>,
        selections: &[Selection<'_>],
    ) -> Result<(), SnapshotMismatch> {
        for selection in selections {
            let key = &mut self.keys[selection.key];
            let domain = match (&key.source, plan) {
                (DomainSource::Dynamic(state), Some(i)) => Some(state.plans[i]),
                _ => key.domain(host),
            };
            if let Some(domain) = domain {
                let mut filtered;
                let matches = if selection.scopes.iter().all(|scope| host.included(scope)) {
                    &selection.matches
                } else {
                    filtered = key.select(pod, |scope| host.included(scope));
                    for group in &selection.avoid {
                        if let Some(&owners) = key.owners.get(group) {
                            filtered.insert(owners)?;
                        }
                    }
                    &filtered
                };
                key.topology.record(domain, matches)?;
                if let DomainSource::Dynamic(state) = &mut key.source
                    && let Some(rule) = selection.rule
                {
                    state.checks.entry(rule).or_default().push(domain);
                }
            }
        }
        Ok(())
    }

    pub(super) async fn count<'p>(
        &mut self,
        pods: impl Iterator<Item = (&'p Pod, Option<&'p NodeInstance>)>,
        hosts: &PodHosts<'_>,
    ) -> Result<(), SnapshotMismatch> {
        for (pod, nomination) in pods {
            tokio::task::consume_budget().await;
            if completed(pod) || pod.metadata.deletion_timestamp.is_some() {
                continue;
            }
            if let Some(host) = hosts.get(pod, nomination).map(Host::Existing) {
                for key in &mut self.keys {
                    if let Some(domain) = key.domain(host) {
                        let matches = key.select(pod, |scope| host.included(scope));
                        key.topology.record(domain, &matches)?;
                    } else if key.fixed()
                        && !key.owners.is_empty()
                        && matches!(host, Host::Existing(Target::InFlight(..)))
                        && key.label(host).is_none()
                    {
                        let matches = key.select(pod, |_| true);
                        key.unresolved
                            .extend(matches.iter().filter(|g| key.owners.contains_key(g)));
                    }
                }
            }
        }
        Ok(())
    }
}
