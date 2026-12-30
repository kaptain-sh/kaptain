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

//! Required anti-affinity on resident pods also constrains incoming pods.

use std::collections::{HashMap, HashSet};

use k8s_openapi::api::core::v1::{Pod, PodAffinityTerm};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use kaptain_api::core::v1alpha1::NodeInstance;
use kaptain_topology::ALL_NAMESPACES;
use kube::ResourceExt;
use kube::core::{Expression, ParseExpressionError, Selector, SelectorExt};

use super::{PodHosts, Target};
use crate::model::Eligibility;
use crate::scheduling::required_anti_affinity;

#[derive(Default)]
pub(crate) struct AntiAffinity {
    label_keys: HashSet<String>,
    unresolved: Vec<Rule>,
    // topology key -> domain value -> resident pod rules
    domains: HashMap<String, HashMap<String, Vec<Rule>>>,
}

#[derive(Clone, Default, Eq, Hash, PartialEq)]
pub(in crate::scheduling) struct PodScope<'a> {
    namespace: Option<&'a str>,
    labels: Vec<(&'a str, &'a str)>,
}

impl PodScope<'_> {
    pub(in crate::scheduling) fn heap_bytes(&self) -> usize {
        self.labels.capacity() * size_of::<(&str, &str)>()
    }
}

pub(super) struct Rule {
    selector: Result<Selector, ParseExpressionError>,
    namespaces: Vec<String>,
    // Explicit names still apply when namespace labels are unavailable.
    unresolved: bool,
}

impl AntiAffinity {
    pub(crate) fn record(
        &mut self,
        owner: &Pod,
        hosts: &PodHosts<'_>,
        nomination: Option<&NodeInstance>,
    ) {
        let Some(spec) = &owner.spec else {
            return;
        };
        let terms = required_anti_affinity(spec);
        if terms.is_empty() {
            return;
        }
        let Some(host) = hosts.get(owner, nomination) else {
            return;
        };
        for term in terms {
            let Some(labels) = &term.label_selector else {
                continue; // A null labelSelector selects no pods.
            };
            if let Some(labels) = &labels.match_labels {
                self.label_keys.extend(labels.keys().cloned());
            }
            for expr in labels.match_expressions.iter().flatten() {
                self.label_keys.insert(expr.key.clone());
            }
            for key in term
                .match_label_keys
                .iter()
                .chain(&term.mismatch_label_keys)
                .flatten()
            {
                if owner.labels().contains_key(key) {
                    self.label_keys.insert(key.clone());
                }
            }
            let rule = Rule::new(owner, term, labels);
            if let Some(value) = host.label(&term.topology_key) {
                let domains = self.domains.entry(term.topology_key.clone()).or_default();
                domains.entry(value.into_owned()).or_default().push(rule);
            } else if matches!(host, Target::InFlight(..)) {
                self.unresolved.push(rule);
            }
        }
    }

    pub(in crate::scheduling) fn is_empty(&self) -> bool {
        self.domains.is_empty() && self.unresolved.is_empty()
    }

    // Only labels read by resident selectors can change placement for the same demand.
    pub(in crate::scheduling) fn scope<'a>(&self, pod: &'a Pod) -> PodScope<'a> {
        if self.is_empty() {
            return PodScope::default();
        }
        let labels = pod
            .labels()
            .iter()
            .filter(|(key, _)| self.label_keys.contains(*key))
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        PodScope {
            namespace: pod.metadata.namespace.as_deref(),
            labels,
        }
    }

    pub(super) fn check(&self, pod: &Pod, host: Target<'_>) -> Eligibility {
        self.evaluate(
            pod,
            |key| host.label(key),
            matches!(host.registered(), Target::InFlight(..)),
        )
    }

    pub(in crate::scheduling) fn evaluate<V: AsRef<str>>(
        &self,
        pod: &Pod,
        label: impl Fn(&str) -> Option<V>,
        launching: bool,
    ) -> Eligibility {
        let mut state = Eligibility::Matched;
        if self
            .unresolved
            .iter()
            .any(|r| r.check(pod) != Eligibility::Matched)
        {
            state = Eligibility::Deferred;
        }
        for (key, domains) in &self.domains {
            if let Some(value) = label(key) {
                for rule in domains.get(value.as_ref()).into_iter().flatten() {
                    state = state.min(rule.check(pod));
                }
            } else if launching
                && domains
                    .values()
                    .flatten()
                    .any(|r| r.check(pod) != Eligibility::Matched)
            {
                // The provider has not confirmed the instance's topology yet.
                state = state.min(Eligibility::Deferred);
            }
        }
        state
    }
}

pub(super) fn selector(
    owner: &Pod,
    labels: &LabelSelector,
    match_keys: &[String],
    mismatch_keys: &[String],
) -> Result<Selector, ParseExpressionError> {
    let mut selector = Selector::try_from(labels.clone())?;
    for key in match_keys {
        if let Some(value) = owner.labels().get(key) {
            selector.extend(Expression::Equal(key.clone(), value.clone()));
        }
    }
    for key in mismatch_keys {
        if let Some(value) = owner.labels().get(key) {
            selector.extend(Expression::NotEqual(key.clone(), value.clone()));
        }
    }
    Ok(selector)
}

impl Rule {
    pub(super) fn new(owner: &Pod, term: &PodAffinityTerm, labels: &LabelSelector) -> Self {
        let selector = selector(
            owner,
            labels,
            term.match_label_keys.as_deref().unwrap_or_default(),
            term.mismatch_label_keys.as_deref().unwrap_or_default(),
        );
        let mut namespaces = term.namespaces.clone().unwrap_or_default();
        if namespaces.is_empty() && term.namespace_selector.is_none() {
            namespaces.extend(owner.namespace());
        }
        let unresolved = match &term.namespace_selector {
            None => false,
            Some(ns) if Selector::try_from(ns.clone()).is_ok_and(|s| s.selects_all()) => {
                namespaces = vec![ALL_NAMESPACES.into()];
                false
            }
            Some(_) => true,
        };
        Self {
            selector,
            namespaces,
            unresolved,
        }
    }

    pub(super) fn resolve(self) -> Option<(Selector, Vec<String>)> {
        if self.unresolved || self.namespaces.is_empty() {
            return None;
        }
        Some((self.selector.ok()?, self.namespaces))
    }

    fn check(&self, pod: &Pod) -> Eligibility {
        let Ok(selector) = &self.selector else {
            return Eligibility::Deferred;
        };
        if !selector.matches(pod.labels()) {
            return Eligibility::Matched;
        }
        let namespace = pod.metadata.namespace.as_ref();
        if self
            .namespaces
            .iter()
            .any(|ns| ns == ALL_NAMESPACES || Some(ns) == namespace)
        {
            Eligibility::Rejected
        } else if self.unresolved {
            Eligibility::Deferred
        } else {
            Eligibility::Matched
        }
    }
}
