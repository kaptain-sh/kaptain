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

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::api::networking::v1::ServiceCIDR;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::jiff::Timestamp;
use kaptain_api::v1alpha1::{AWSNodeTemplate, NodePool};
use kube::client::Body;
use kube::runtime::reflector;
use kube::runtime::watcher::Event;
use kube::{Api, Client};
use tokio::sync::mpsc;

use super::conditions::{STATUS_TRUE, set_ready};
use super::instance_type::{CandidateResolver, InstanceCatalog};
use super::node_template::NodeTemplate;
use super::register_with_templates;
use crate::model::instance_type::InstanceType;
use crate::runtime::{Manager, SharedStore, WatchedResource};

// A different cluster-scoped kind exercises registration without a second cloud SDK.
impl NodeTemplate for ServiceCIDR {
    fn conditions(&self) -> &[Condition] {
        self.status
            .as_ref()
            .and_then(|s| s.conditions.as_deref())
            .unwrap_or_default()
    }
}

#[derive(Default)]
struct ExampleCatalog {
    resolutions: Arc<AtomicUsize>,
}

impl InstanceCatalog for ExampleCatalog {
    type Template = ServiceCIDR;
    type Snapshot = Arc<AtomicUsize>;
    type Cached = ();

    async fn snapshot(&self) -> Option<Self::Snapshot> {
        Some(self.resolutions.clone())
    }

    fn resolve(
        count: &Self::Snapshot,
        _: &ServiceCIDR,
        _: Option<()>,
    ) -> Option<((), Arc<[InstanceType]>)> {
        count.fetch_add(1, Ordering::Relaxed);
        Some(((), Arc::from([])))
    }
}

#[tokio::test(start_paused = true)]
async fn shared_controllers_watch_the_selected_template_kind() {
    let (tx, mut requests) = mpsc::unbounded_channel();
    let service = tower::service_fn(move |req: http::Request<Body>| {
        tx.send(req.uri().path().to_owned()).unwrap();
        std::future::pending::<Result<http::Response<Body>, Infallible>>()
    });
    let client = Client::new(service, "default");
    let mut manager = Manager::default();
    let templates = Api::<AWSNodeTemplate>::all(client.clone());
    // The disruption controller adds another observer to the same Pod watch.
    manager.observe(&Api::<Pod>::all(client.clone()), |_, _| {});
    register_with_templates(
        &mut manager,
        client,
        templates,
        Arc::new(crate::providers::aws::test_provider()),
    );

    // Hold each initial list open so a duplicate watch produces a duplicate request.
    let mut expected = HashSet::from([
        "/apis/kaptain.sh/v1alpha1/awsnodetemplates",
        "/apis/kaptain.sh/v1alpha1/nodepools",
        "/apis/kaptain.sh/v1alpha1/nodeinstances",
        "/apis/apps/v1/daemonsets",
        "/api/v1/nodes",
        "/api/v1/pods",
    ]);
    tokio::select! {
        result = manager.run() => panic!("manager exited early: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    while let Ok(path) = requests.try_recv() {
        assert!(expected.remove(path.as_str()), "unexpected list: {path}");
    }
    assert!(expected.is_empty(), "missing lists: {expected:?}");
}

pub(super) fn synced<K: WatchedResource>(objects: impl IntoIterator<Item = K>) -> SharedStore<K> {
    let (store, mut writer) = reflector::store();
    for obj in objects {
        writer.apply_watcher_event(&Event::InitApply(obj));
    }
    writer.apply_watcher_event(&Event::InitDone);
    SharedStore::track(store).0
}

#[tokio::test]
async fn ready_pools_share_one_template_resolution_per_batch() {
    let mut ready = Vec::new();
    set_ready(
        &mut ready,
        STATUS_TRUE,
        String::new(),
        1,
        &Time(Timestamp::UNIX_EPOCH),
    );
    let mut template = ServiceCIDR::default();
    template.metadata.name = Some("shared".into());
    template.metadata.generation = Some(1);
    template.status.get_or_insert_default().conditions = Some(ready.clone());
    let mut pool: NodePool = serde_saphyr::from_str(sample!("nodepool.yaml")).unwrap();
    pool.spec.template_ref.kind = "ServiceCIDR".into();
    pool.spec.template_ref.name = "shared".into();
    pool.status.get_or_insert_default().conditions = ready;
    let pools = synced(
        [("a", 1), ("b", 1), ("stale", 2)].map(|(name, generation)| {
            let mut pool = pool.clone();
            pool.metadata.name = Some(name.into());
            pool.metadata.generation = Some(generation);
            pool
        }),
    );
    let catalog = Arc::new(ExampleCatalog::default());
    let mut resolver = CandidateResolver::new(catalog.clone(), synced([template]));
    let resolved = resolver
        .resolve(&pools, &Default::default(), vec![])
        .await
        .unwrap();
    assert_eq!(catalog.resolutions.load(Ordering::Relaxed), 1);
    assert!(resolved.pools.keys().map(String::as_str).eq(["a", "b"]));
}
