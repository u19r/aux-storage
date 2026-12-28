use std::{sync::Arc, time::Duration};

use execution_provider::{
    endpoint::EndpointRecord,
    errors::ExecutionError,
    execution_id::EndpointId,
    execution_store::ExecutionOperations,
    namespace::{NamespaceAccess, NamespaceId, NamespaceName},
    service_definition::{ServiceName, ServiceRecord},
};
use lru_ttl_cache::{CacheConfig, LruTtlCache};

type EndpointCache = LruTtlCache<EndpointId, Arc<EndpointRecord>>;
type ServiceCache = LruTtlCache<ServiceName, Arc<(ServiceRecord, EndpointRecord)>>;

pub(crate) struct CatalogCache {
    /// Counts invalidations of rules, services and pinned endpoints.
    revision: std::sync::Mutex<u64>,
    rules: LruTtlCache<NamespaceId, Arc<Vec<execution_provider::rules::ConcurrencyRule>>>,
    pinned: LruTtlCache<NamespaceId, Arc<EndpointCache>>,
    namespaces: LruTtlCache<NamespaceName, NamespaceAccess>,
    services: LruTtlCache<NamespaceId, Arc<ServiceCache>>,
    store: Arc<dyn ExecutionOperations>,
}

impl CatalogCache {
    pub(crate) fn new(store: Arc<dyn ExecutionOperations>) -> Self {
        Self {
            store,
            revision: std::sync::Mutex::default(),
            rules: LruTtlCache::new(
                CacheConfig::new()
                    .with_capacity(1000)
                    .with_ttl(Duration::from_secs(5)),
            ),
            pinned: LruTtlCache::new(
                CacheConfig::new()
                    .with_capacity(1000)
                    .with_ttl(Duration::from_secs(5)),
            ),
            services: LruTtlCache::new(
                CacheConfig::new()
                    .with_capacity(1000)
                    .with_ttl(Duration::from_secs(5)),
            ),
            namespaces: LruTtlCache::new(
                CacheConfig::new()
                    .with_capacity(1000)
                    .with_ttl(Duration::from_secs(5)),
            ),
        }
    }

    pub(crate) async fn get_rules(
        &self,
        namespace: NamespaceId,
    ) -> Result<Arc<Vec<execution_provider::rules::ConcurrencyRule>>, ExecutionError> {
        if let Some(rules) = self.rules.get(&namespace) {
            return Ok(rules);
        }
        let revision = *self.lock_revision();
        let rules = Arc::new(self.store.list_rules(namespace).await?);
        // Never repopulate a cache invalidated while the catalog read was in
        // flight.
        let current = self.lock_revision();
        if *current == revision {
            self.rules.insert(namespace, rules.clone());
        }
        Ok(rules)
    }

    fn lock_revision(&self) -> std::sync::MutexGuard<'_, u64> {
        self.revision
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn invalidate_rules(&self, namespace: NamespaceId) {
        let mut revision = self.lock_revision();
        *revision = revision.wrapping_add(1);
        self.rules.remove(&namespace);
    }

    pub(crate) async fn get_namespace(
        &self,
        name: &NamespaceName,
    ) -> Result<NamespaceId, ExecutionError> {
        Ok(self.get_namespace_access(name).await?.id())
    }

    pub(crate) async fn get_namespace_access(
        &self,
        name: &NamespaceName,
    ) -> Result<NamespaceAccess, ExecutionError> {
        if let Some(access) = self.namespaces.get(name).filter(|entry| entry.current()) {
            return Ok(access);
        }
        let access = self.store.lookup_namespace_access(name.clone()).await?;
        self.namespaces.insert(name.clone(), access);
        Ok(access)
    }

    pub(crate) async fn get_pinned(
        &self,
        namespace: NamespaceId,
        id: EndpointId,
    ) -> Result<Arc<EndpointRecord>, ExecutionError> {
        if let Some(endpoints) = self.pinned.get(&namespace)
            && let Some(endpoint) = endpoints.get(&id)
        {
            return Ok(endpoint);
        }
        let revision = *self.lock_revision();
        let endpoint = Arc::new(self.store.lookup_pinned(namespace, id).await?);
        self.fill(revision, &self.pinned, namespace, id, &endpoint);
        Ok(endpoint)
    }

    pub(crate) async fn get_service(
        &self,
        namespace: NamespaceId,
        name: &ServiceName,
    ) -> Result<Arc<(ServiceRecord, EndpointRecord)>, ExecutionError> {
        if let Some(services) = self.services.get(&namespace)
            && let Some(service) = services.get(name)
        {
            return Ok(service);
        }
        let revision = *self.lock_revision();
        let value = Arc::new(self.store.lookup_service(namespace, name.clone()).await?);
        self.fill(revision, &self.services, namespace, name.clone(), &value);
        Ok(value)
    }

    /// Keeps a value read at `revision` unless an invalidation has run since.
    fn fill<K, V>(
        &self,
        revision: u64,
        cache: &LruTtlCache<NamespaceId, Arc<LruTtlCache<K, Arc<V>>>>,
        namespace: NamespaceId,
        key: K,
        value: &Arc<V>,
    ) where
        K: std::hash::Hash + Eq + Clone + Send + Sync + 'static,
        V: Send + Sync + 'static,
    {
        // Hold the lock so an invalidation removes this entry or prevents it.
        let current = self.lock_revision();
        if *current != revision {
            return;
        }
        let entries = cache.get(&namespace).unwrap_or_else(|| {
            let entries = Arc::new(LruTtlCache::new(
                CacheConfig::new()
                    .with_capacity(1000)
                    .with_ttl(Duration::from_secs(5)),
            ));
            cache.insert(namespace, Arc::clone(&entries));
            entries
        });
        entries.insert(key, Arc::clone(value));
    }

    pub(crate) fn invalidate_namespace(&self, namespace: NamespaceId) {
        let mut revision = self.lock_revision();
        *revision = revision.wrapping_add(1);
        self.services.remove(&namespace);
        self.pinned.remove(&namespace);
        self.rules.remove(&namespace);
    }

    pub(crate) fn invalidate(&self, name: &NamespaceName) {
        if let Some(namespace) = self.namespaces.remove(name) {
            self.invalidate_namespace(namespace.id());
        }
    }
}
