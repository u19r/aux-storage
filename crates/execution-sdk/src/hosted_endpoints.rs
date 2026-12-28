use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, PoisonError, RwLock},
};

use execution_provider::errors::InvalidRequest;

use crate::HandlerEndpoint;

/// The handlers of this process, by endpoint name.
#[derive(Default)]
pub struct HostedEndpoints(RwLock<HashMap<String, Arc<HandlerEndpoint>>>);

impl HostedEndpoints {
    pub fn host(&self, endpoint: &Arc<HandlerEndpoint>) -> Result<(), InvalidRequest> {
        let mut endpoints = self.0.write().unwrap_or_else(PoisonError::into_inner);
        match endpoints.entry(endpoint.name().as_str().to_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(endpoint.clone());
                Ok(())
            }
            Entry::Occupied(entry) if Arc::ptr_eq(entry.get(), endpoint) => Ok(()),
            Entry::Occupied(_) => Err(InvalidRequest::HostedEndpoint),
        }
    }

    /// Any build of an endpoint runs its executions. Replay finds a handler
    /// that changed incompatibly.
    pub fn find(&self, name: &str) -> Option<Arc<HandlerEndpoint>> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }
}
