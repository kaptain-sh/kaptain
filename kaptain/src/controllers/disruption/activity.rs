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

//! Remember short-lived workloads even when they start and finish between scans.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::NodeInstance;
use kube::runtime::reflector::{ObjectRef, Store};
use kube::runtime::watcher::{self, Event};

use super::{VALIDATION_DELAY, elapsed};
use crate::controllers::conditions::{READY, has_condition};
use crate::model::pod::{bound, completed, node_local};

#[derive(Clone, Default)]
pub(in crate::controllers) struct Activity(Arc<Mutex<Times>>);

#[derive(Default)]
struct Times {
    synced: Option<Timestamp>,
    last: HashMap<String, Timestamp>,
    nominated: HashMap<String, Timestamp>,
    draining: HashSet<String>,
}

pub(super) fn nominated(pod: &Pod) -> Option<&str> {
    let name = pod.status.as_ref()?.nominated_node_name.as_deref()?;
    (!name.is_empty()
        && pod.metadata.deletion_timestamp.is_none()
        && pod
            .spec
            .as_ref()?
            .node_name
            .as_deref()
            .is_none_or(str::is_empty)
        && !completed(pod)
        && !node_local(pod))
    .then_some(name)
}

pub(super) fn target(pod: &Pod) -> Option<&str> {
    bound(pod).or_else(|| nominated(pod))
}

impl Activity {
    fn times(&self) -> MutexGuard<'_, Times> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn observe(&self, store: &Store<Pod>, event: &watcher::Result<Event<Pod>>) {
        let (old, new) = match event {
            Ok(Event::Apply(pod)) => (store.get(&ObjectRef::from_obj(pod)), Some(pod)),
            Ok(Event::Delete(pod)) => (store.get(&ObjectRef::from_obj(pod)), None),
            Ok(Event::InitApply(_)) => return,
            _ => {
                // A relist can hide both a binding and its deletion.
                self.times().synced = Some(Timestamp::now());
                return;
            }
        };
        let before = old.as_deref().and_then(bound);
        let after = new.and_then(bound);
        if let Some(name) = new.and_then(nominated) {
            self.times()
                .nominated
                .insert(name.to_owned(), Timestamp::now());
        }
        if before != after {
            let mut times = self.times();
            for name in before.into_iter().chain(after) {
                times.last.insert(name.to_owned(), Timestamp::now());
            }
        }
    }

    pub(in crate::controllers) fn nominate(&self, nodes: HashSet<String>) {
        let mut times = self.times();
        let now = Timestamp::now();
        times
            .nominated
            .extend(nodes.into_iter().map(|name| (name, now)));
    }

    pub(super) fn retire(&self, node: &str) {
        self.times().draining.insert(node.to_owned());
    }

    pub(in crate::controllers) fn draining(&self) -> HashSet<String> {
        self.times().draining.clone()
    }

    pub(super) fn last(&self, name: &str) -> Option<Timestamp> {
        self.times().last.get(name).copied()
    }

    pub(super) fn pending_update(&self, ni: &NodeInstance) -> Option<Timestamp> {
        // Registration owns status until Ready. Keep earlier Pod events in memory.
        if ni.metadata.deletion_timestamp.is_some() || !has_condition(ni, READY) {
            return None;
        }
        let status = ni.status.as_ref()?;
        let last = self.last(status.node_name.as_deref()?)?;
        let newer = status
            .last_pod_event_time
            .as_ref()
            .is_none_or(|time| time.0.as_second() < last.as_second());
        newer.then_some(last)
    }

    pub(super) fn quiet_since(&self, name: &str) -> Timestamp {
        let times = self.times();
        times
            .synced
            .into_iter()
            .chain(times.last.get(name).copied())
            .chain(times.nominated.get(name).copied())
            .max()
            .unwrap_or(Timestamp::UNIX_EPOCH)
    }

    pub(super) fn prune(&self, nodes: &[Arc<Node>], now: Timestamp) {
        let names: HashSet<_> = nodes
            .iter()
            .filter_map(|n| n.metadata.name.as_deref())
            .collect();
        let mut times = self.times();
        times.draining.retain(|name| names.contains(name.as_str()));
        times.last.retain(|name, _| names.contains(name.as_str()));
        times
            .nominated
            .retain(|_, t| !elapsed(*t, now, VALIDATION_DELAY));
    }
}
