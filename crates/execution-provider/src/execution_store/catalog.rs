use std::{convert::Infallible, sync::Arc};

use bytes::Bytes;
use storage_types::{
    AttemptPlan, AttemptTry,
    ReadProtection::{Conflict, Snapshot},
    TimestampMillis,
};

use super::{
    ExecutionStore, RegisterFlags, Registered,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
    namespaces::active,
};
use crate::{
    codec::Record,
    constants::{CATALOG_READ, CATALOG_WRITE, MAX_ENDPOINTS_PER_NAMESPACE},
    endpoint::{EndpointDefinition, EndpointRecord, RegistrationReceipt},
    errors::{CodecError, ExecutionError, InvalidRequest},
    execution_id::EndpointId,
    execution_port::{
        ExecutionKey as Key, ExecutionPort, ExecutionRead,
        ExecutionWrite::{Delete, Put},
        WaveObservation,
    },
    namespace::{NamespaceId, NamespaceRecord},
    service_definition::{ServiceName, ServiceRecord},
};

struct RegisterPlan {
    namespace: NamespaceId,
    definition: EndpointDefinition,
    flags: RegisterFlags,
    operation: EndpointId,
    now: TimestampMillis,
    resolving: bool,
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn register_endpoint(
        &self,
        namespace: NamespaceId,
        definition: EndpointDefinition,
        flags: RegisterFlags,
    ) -> Result<Registered, ExecutionError> {
        let mut plan = Arc::new(RegisterPlan {
            namespace,
            definition,
            flags,
            operation: EndpointId(*uuid::Uuid::new_v4().as_bytes()),
            now: self.port.now(),
            resolving: false,
        });
        let (registered, _) = match self.commit_plan(Arc::clone(&plan)).await {
            Err(ExecutionError::UnknownOutcome) => {
                // No attempt retains this plan after settlement. Resolve only
                // this operation, never overwrite an intervening registration.
                Arc::get_mut(&mut plan)
                    .ok_or(ExecutionError::UnknownOutcome)?
                    .resolving = true;
                self.commit_plan(plan).await?
            }
            other => other?,
        };
        Ok(registered)
    }

    pub async fn list_services(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<ServiceRecord>, ExecutionError> {
        let (rows, _) = self
            .commit_plan(Arc::new(List(
                namespace,
                ExecutionRead::Services(namespace, Snapshot),
            )))
            .await?;
        rows.into_iter()
            .map(|row| Ok(ServiceRecord::decode(&row)?))
            .collect()
    }

    pub async fn list_endpoints(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<EndpointRecord>, ExecutionError> {
        let (rows, _) = self
            .commit_plan(Arc::new(List(
                namespace,
                ExecutionRead::Endpoints(namespace),
            )))
            .await?;
        rows.into_iter()
            .map(|row| Ok(EndpointRecord::decode(&row)?))
            .filter(|row| !matches!(row, Ok(endpoint) if endpoint.retired))
            .collect()
    }
}

impl DecisionPlan for RegisterPlan {
    type Output = Registered;
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = CATALOG_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        let mut wave = vec![
            ExecutionRead::Record(Key::Namespace(self.namespace), Conflict),
            ExecutionRead::Record(self.address_key(), Conflict),
        ];
        if self.flags.force {
            wave.push(ExecutionRead::Services(self.namespace, Conflict));
            return wave;
        }
        wave.extend(self.definition.services.iter().map(|service| {
            ExecutionRead::Record(Key::Service(self.namespace, service.name.clone()), Conflict)
        }));
        wave
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Registered, Infallible>, ExecutionError> {
        let mut rows = observed.0.into_iter();
        let namespace = active(rows.next().ok_or(CodecError::Invalid)?)?;
        let address = point(rows.next().ok_or(CodecError::Invalid)?)?;
        let previous = address
            .as_deref()
            .map(RegistrationReceipt::decode)
            .transpose()?;
        if self.resolving
            && previous
                .as_ref()
                .is_none_or(|receipt| receipt.operation != self.operation)
        {
            return Err(ExecutionError::UnknownOutcome);
        }
        let previous_id = previous.as_ref().map(|receipt| receipt.id);
        if let Some(receipt) = previous
            && (!self.flags.force || receipt.operation == self.operation)
        {
            let value = Registered {
                id: receipt.id,
                services: receipt.services,
                min_protocol_version: receipt.min_protocol_version,
                max_protocol_version: receipt.max_protocol_version,
                sdk_version: receipt.sdk_version,
                created: receipt.id == self.operation,
            };
            return Ok(DecisionStep::Done(Decision {
                value,
                writes: vec![],
            }));
        }
        let id = previous_id.unwrap_or(self.operation);
        let (services, added, removed) = self.compare_services(id, rows)?;
        let value = Registered {
            id,
            services,
            created: previous_id.is_none(),
            min_protocol_version: self.definition.min_protocol_version,
            max_protocol_version: self.definition.max_protocol_version,
            sdk_version: self.definition.sdk_version.clone(),
        };
        self.registration(namespace, value, (added, removed))
            .map(DecisionStep::Done)
    }
}

impl RegisterPlan {
    fn address_key(&self) -> Key {
        Key::Address(
            self.namespace,
            self.definition.connection.address.as_str().to_owned(),
        )
    }

    fn compare_services(
        &self,
        id: EndpointId,
        rows: impl ExactSizeIterator<Item = Vec<Bytes>>,
    ) -> Result<(Vec<ServiceRecord>, u32, Vec<ServiceName>), ExecutionError> {
        let mut current = std::collections::HashMap::new();
        for row in rows {
            for bytes in row {
                let old = ServiceRecord::decode(&bytes)?;
                current.insert(
                    old.definition.name,
                    (old.endpoint, old.definition.kind, old.revision),
                );
            }
        }
        let mut added = 0;
        let mut services = Vec::with_capacity(self.definition.services.len());
        for definition in &self.definition.services {
            let revision = if let Some((_, kind, revision)) = current.remove(&definition.name) {
                if kind != definition.kind && !(self.flags.force || self.flags.breaking) {
                    return Err(InvalidRequest::BreakingChange.into());
                }
                revision
                    .checked_add(1)
                    .ok_or(InvalidRequest::CatalogLimit)?
            } else {
                added += 1;
                1
            };
            services.push(ServiceRecord {
                endpoint: id,
                definition: definition.clone(),
                revision,
            });
        }
        let removed = current
            .into_iter()
            .filter_map(|(name, (owner, _, _))| (owner == id).then_some(name))
            .collect();
        Ok((services, added, removed))
    }

    fn registration(
        &self,
        mut namespace: NamespaceRecord,
        value: Registered,
        (added, removed): (u32, Vec<ServiceName>),
    ) -> Result<Decision<Registered>, ExecutionError> {
        namespace.endpoints += u32::from(value.created);
        namespace.services = namespace
            .services
            .checked_sub(removed.len() as u32)
            .and_then(|n| n.checked_add(added))
            .ok_or(CodecError::Invalid)?;
        if namespace.endpoints.max(namespace.services) > MAX_ENDPOINTS_PER_NAMESPACE {
            return Err(InvalidRequest::CatalogLimit.into());
        }
        if self.flags.dry_run {
            return Ok(Decision {
                value,
                writes: vec![],
            });
        }
        let endpoint = EndpointRecord {
            min_protocol_version: value.min_protocol_version,
            max_protocol_version: value.max_protocol_version,
            sdk_version: value.sdk_version.clone(),
            id: value.id,
            connection: self.definition.connection.clone(),
            version: self.definition.version,
            mode: self.definition.mode,
            services: value.services,
            retired: false,
            created_at: self.now,
        };
        let mut writes = vec![
            Put(Key::Namespace(self.namespace), namespace.encode()),
            Put(Key::Endpoint(self.namespace, value.id), endpoint.encode()),
        ];
        let receipt = RegistrationReceipt {
            operation: self.operation,
            id: value.id,
            min_protocol_version: endpoint.min_protocol_version,
            max_protocol_version: endpoint.max_protocol_version,
            sdk_version: endpoint.sdk_version,
            services: endpoint.services,
        };
        writes.extend(
            removed
                .into_iter()
                .map(|name| Delete(Key::Service(self.namespace, name))),
        );
        writes.push(Put(self.address_key(), receipt.encode()));
        writes.extend(receipt.services.iter().map(|service| {
            Put(
                Key::Service(self.namespace, service.definition.name.clone()),
                service.encode(),
            )
        }));
        Ok(Decision {
            value: Registered {
                services: receipt.services,
                ..value
            },
            writes,
        })
    }
}

struct List(NamespaceId, ExecutionRead);

impl DecisionPlan for List {
    type Output = Vec<Bytes>;
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = CATALOG_READ;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(Key::Namespace(self.0), Snapshot),
            self.1.clone(),
        ]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Vec<Bytes>, Infallible>, ExecutionError> {
        let [namespace, value] = observed.groups()?;
        active(namespace)?;
        Ok(DecisionStep::Done(Decision {
            value,
            writes: vec![],
        }))
    }
}
