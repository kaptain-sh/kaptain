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

//! Drive a NodeInstance from an immutable request through node termination.

mod drift;
mod launch;
mod metadata;
mod nodes;
mod registration;
mod status;
mod termination;

use std::sync::Arc;

use k8s_openapi::api::core::v1::{Node, Pod};
use k8s_openapi::api::storage::v1::VolumeAttachment;
use kaptain_api::v1alpha1::{NodeInstance, NodePool};
use kube::api::PostParams;
use kube::runtime::controller::Action;
use kube::runtime::events::Recorder;
use kube::runtime::finalizer::{Error as FinalizerError, Event, finalizer};
use kube::runtime::reflector::ObjectRef;
use kube::{Api, Client, Resource, ResourceExt};
use thiserror::Error;

pub(super) use self::drift::still_drifted;
use self::launch::Launch;
use self::nodes::{LiveList, Registrations};
use super::conditions::{RELEASED, has_condition};
use super::node_template::NodeTemplate;
use super::nomination::{ATTEMPT, FINALIZER};
use crate::providers::drift::DriftProvider;
use crate::providers::instance::{InstanceProvider, Termination};
use crate::runtime::{ErrorPolicy, Manager, RETRY_INTERVAL, Reconciler, SharedStore};

struct Controller<P: InstanceProvider> {
    api: Api<NodeInstance>,
    node_api: Api<Node>,
    pod_api: Api<Pod>,
    attachment_api: Api<VolumeAttachment>,
    attachments: LiveList,
    registrations: Arc<Registrations>,
    events: Recorder,
    pools: SharedStore<NodePool>,
    templates: SharedStore<P::Template>,
    provider: Arc<P>,
}

#[derive(Debug, Error)]
enum Error {
    #[error(transparent)]
    Kubernetes(#[from] kube::Error),
    #[error(transparent)]
    Instance(Box<dyn std::error::Error + Send + Sync>),
    #[error("invalid launch record: {0}")]
    Record(#[from] serde_json::Error),
    #[error("{0}")]
    Invalid(&'static str),
    #[error("waiting for node drain")]
    Draining,
    #[error("waiting for the provider to confirm termination")]
    Terminating,
}

impl Error {
    fn instance(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Instance(Box::new(error))
    }
}

pub(super) fn register<P: DriftProvider<Template: NodeTemplate>>(
    manager: &mut Manager,
    client: Client,
    template_api: &Api<P::Template>,
    provider: Arc<P>,
) {
    let node_api = Api::all(client.clone());
    let registrations = Arc::new(Registrations::new(manager.store(&node_api)));
    let controller = Controller {
        events: Recorder::new(client.clone(), FINALIZER.into()),
        pod_api: Api::all(client.clone()),
        attachment_api: Api::all(client.clone()),
        attachments: LiveList::default(),
        pools: manager.store(&Api::all(client.clone())),
        api: Api::all(client),
        node_api: node_api.clone(),
        registrations: registrations.clone(),
        templates: manager.store(template_api),
        provider,
    };
    manager
        .controller(controller)
        .watch(&node_api, move |store, node| {
            registrations.for_node(store, node)
        })
        .register();
}

fn uid(ni: &NodeInstance) -> Result<&str, Error> {
    ni.metadata
        .uid
        .as_deref()
        .ok_or(Error::Invalid("missing NodeInstance UID"))
}

impl<P: DriftProvider> Reconciler for Controller<P> {
    type Resource = NodeInstance;
    type Error = FinalizerError<Error>;

    fn api(&self) -> &Api<NodeInstance> {
        &self.api
    }

    fn should_enqueue(ni: &NodeInstance) -> bool {
        ni.spec.template_ref.kind == P::Template::kind(&())
    }

    async fn reconcile(&self, ni: Arc<NodeInstance>) -> Result<Action, Self::Error> {
        let result = finalizer(&self.api, FINALIZER, ni, |event| async {
            match event {
                Event::Apply(ni) => self.apply(&ni).await,
                Event::Cleanup(ni) => self.cleanup(&ni).await,
            }
        })
        .await;
        // Cleanup must not return Ok while the instance might still exist.
        match result {
            Err(FinalizerError::CleanupFailed(Error::Draining)) => {
                Ok(Action::requeue(termination::DRAIN_INTERVAL))
            }
            Err(FinalizerError::CleanupFailed(Error::Terminating)) => {
                Ok(Action::requeue(RETRY_INTERVAL))
            }
            other => other,
        }
    }
}

impl ErrorPolicy for FinalizerError<Error> {
    fn kube_error(&self) -> Option<&kube::Error> {
        use FinalizerError::{AddFinalizer, ApplyFailed, CleanupFailed, RemoveFinalizer};
        match self {
            AddFinalizer(e)
            | RemoveFinalizer(e)
            | ApplyFailed(Error::Kubernetes(e))
            | CleanupFailed(Error::Kubernetes(e)) => Some(e),
            _ => None,
        }
    }

    fn retry_action(&self) -> Action {
        match self.kube_error() {
            // A Node can disappear between the live lookup and a patch or delete.
            Some(kube::Error::Api(s))
                if matches!(self, Self::CleanupFailed(_)) && s.is_not_found() =>
            {
                Action::requeue(termination::DRAIN_INTERVAL)
            }
            Some(error) => error.retry_action(),
            None => Action::requeue(RETRY_INTERVAL),
        }
    }
}

impl<P: InstanceProvider> Controller<P> {
    async fn template(&self, ni: &NodeInstance) -> Result<Arc<P::Template>, Error> {
        self.templates
            .get(&ObjectRef::new(&ni.spec.template_ref.name))
            .await
            .map_err(|_| Error::Invalid("NodeTemplate cache is unavailable"))?
            .ok_or(Error::Invalid("NodeTemplate not found"))
    }

    // Keep resourceVersion: only the winner can submit the recorded attempt.
    async fn record(
        &self,
        mut ni: NodeInstance,
        launch: &Launch<P::Identity>,
    ) -> Result<NodeInstance, Error> {
        ni.annotations_mut()
            .insert(ATTEMPT.into(), serde_json::to_string(launch)?);
        Ok(self
            .api
            .replace(&ni.name_any(), &PostParams::default(), &ni)
            .await?)
    }

    async fn cleanup(&self, ni: &NodeInstance) -> Result<Action, Error> {
        self.registrations.remove(ni);
        let (id, observed) = match cleanup_target::<P>(ni)? {
            Cleanup::Released => return Ok(Action::await_change()),
            Cleanup::Pending => {
                // One empty lookup cannot disprove a launch.
                let instance = self
                    .provider
                    .get_instance(uid(ni)?, None)
                    .await
                    .map_err(Error::instance)?
                    .ok_or(Error::Terminating)?;
                self.record(ni.clone(), &Launch::Terminating { id: instance.id })
                    .await?;
                return Err(Error::Terminating);
            }
            Cleanup::Instance { id, observed } => (id, observed),
        };
        let node = self.drain_node(ni).await?;
        match self
            .provider
            .terminate_instance(uid(ni)?, &id)
            .await
            .map_err(Error::instance)?
        {
            Termination::InProgress => {
                if !observed {
                    self.record(ni.clone(), &Launch::Terminating { id }).await?;
                }
                Err(Error::Terminating)
            }
            // A new instance ID may not be visible until the provider confirms it.
            Termination::NotFound if !observed => Err(Error::Terminating),
            Termination::Terminated | Termination::NotFound => {
                if let Some(node) = node {
                    self.release_node(node).await?;
                }
                Ok(Action::await_change())
            }
        }
    }
}

enum Cleanup {
    Released,
    Pending,
    Instance { id: String, observed: bool },
}

fn cleanup_target<P: InstanceProvider>(ni: &NodeInstance) -> Result<Cleanup, Error> {
    if has_condition(ni, RELEASED) {
        return Ok(Cleanup::Released);
    }
    if let Some(provider_id) = ni.status.as_ref().and_then(|s| s.provider_id.as_deref()) {
        let id = P::instance_id(provider_id).ok_or(Error::Invalid("invalid providerID"))?;
        return Ok(Cleanup::Instance {
            id: id.to_owned(),
            observed: true,
        });
    }
    Ok(match Launch::<P::Identity>::read(ni)? {
        None | Some(Launch::Rejected { .. } | Launch::Retry { .. }) => Cleanup::Released,
        Some(Launch::Pending { .. }) => Cleanup::Pending,
        Some(Launch::Created { id }) => Cleanup::Instance {
            id,
            observed: false,
        },
        Some(Launch::Terminating { id }) => Cleanup::Instance { id, observed: true },
    })
}

#[cfg(test)]
mod tests;
