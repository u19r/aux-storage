//! Test-only storage fault injection. A plan installed on one
//! `DatabaseManager` fails chosen calls with the errors the real backend
//! returns, and can trace every call. Compiled only with the
//! `fault-injection` feature; without an installed plan each entry point pays
//! one `OnceLock` read.
//!
//! A call's entity types are the `et` attributes of the items it touches: the
//! written item of a put, the stored item at the key of an update, delete or
//! condition check (read before the call), and the returned items of a get,
//! query or transactional get (read after the call).

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
};

use storage_types::{
    CancellationReason, GetItemRequest, KeyAttributes, StorageEnum, StorageError, StorageResult,
    TableName, TransactWriteItem, WireItem,
};

use crate::{
    admission::AdmissionClass,
    database_manager::{DatabaseManager, ROUTED_DEFAULT_CONNECTION_ID},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FaultPoint {
    Get,
    Put,
    Update,
    Delete,
    Query,
    TransactWrite,
    TransactGet,
}

impl FaultPoint {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Put => "put",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::Query => "query",
            Self::TransactWrite => "transact_write",
            Self::TransactGet => "transact_get",
        }
    }

    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        [
            Self::Get,
            Self::Put,
            Self::Update,
            Self::Delete,
            Self::Query,
            Self::TransactWrite,
            Self::TransactGet,
        ]
        .into_iter()
        .find(|point| point.as_str() == text)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FaultError {
    /// A failed condition; a transaction is cancelled with the first matching
    /// member's condition failed.
    ConditionalFailed,
    /// Storage refused the work before it started.
    Unavailable,
    Internal,
}

/// Fails matching calls `first_call ..= first_call + calls - 1` (1-based,
/// counted per fault); `calls: None` fails every later matching call.
#[derive(Clone, Debug)]
pub struct StorageFault {
    pub point: FaultPoint,
    /// Entity type code; `None` matches every call at the point.
    pub entity: Option<String>,
    pub first_call: u32,
    pub calls: Option<u32>,
    pub error: FaultError,
}

/// One call seen by a tracing plan.
#[derive(Clone, Debug)]
pub struct TracedCall {
    pub point: FaultPoint,
    pub entities: Vec<String>,
}

pub struct FaultPlan {
    faults: Vec<(StorageFault, AtomicU32)>,
    trace: Option<Mutex<Vec<TracedCall>>>,
}

impl FaultPlan {
    #[must_use]
    pub fn new(faults: Vec<StorageFault>, is_tracing: bool) -> Self {
        Self {
            faults: faults
                .into_iter()
                .map(|fault| (fault, AtomicU32::new(0)))
                .collect(),
            trace: is_tracing.then(|| Mutex::new(Vec::new())),
        }
    }

    /// The calls traced since the last take, oldest first.
    pub fn take_trace(&self) -> Vec<TracedCall> {
        self.trace
            .as_ref()
            .map(|trace| {
                std::mem::take(
                    &mut *trace
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner),
                )
            })
            .unwrap_or_default()
    }

    fn is_watching(&self, point: FaultPoint) -> bool {
        self.trace.is_some() || self.faults.iter().any(|(fault, _)| fault.point == point)
    }

    /// Records the call and returns the error of the first fault that fires,
    /// with the index of the member whose entity matched.
    fn decide(
        &self,
        point: FaultPoint,
        entities: &[Option<String>],
    ) -> Option<(FaultError, usize)> {
        if let Some(trace) = &self.trace {
            trace
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(TracedCall {
                    point,
                    entities: entities.iter().flatten().cloned().collect(),
                });
        }
        let mut fired = None;
        for (fault, count) in &self.faults {
            if fault.point != point {
                continue;
            }
            let member = match &fault.entity {
                None => Some(0),
                Some(code) => entities
                    .iter()
                    .position(|entity| entity.as_deref() == Some(code.as_str())),
            };
            let Some(member) = member else {
                continue;
            };
            let call = count.fetch_add(1, Ordering::SeqCst) + 1;
            let is_in_window = call >= fault.first_call
                && fault
                    .calls
                    .is_none_or(|calls| call - fault.first_call < calls);
            if is_in_window && fired.is_none() {
                fired = Some((fault.error, member));
            }
        }
        fired
    }
}

fn injected_error(
    point: FaultPoint,
    error: FaultError,
    member: usize,
    members: usize,
) -> StorageError {
    match error {
        FaultError::ConditionalFailed if point == FaultPoint::TransactWrite => {
            let reasons = (0..members.max(1))
                .map(|index| {
                    if index == member {
                        CancellationReason::conditional_check_failed(None)
                    } else {
                        CancellationReason::none()
                    }
                })
                .collect();
            StorageError::from(StorageEnum::TransactionCanceled { reasons })
        }
        FaultError::ConditionalFailed => StorageError::from(StorageEnum::ConditionalCheckFailed),
        FaultError::Unavailable => StorageError::service_unavailable(1),
        FaultError::Internal => StorageError::internal("injected storage fault"),
    }
}

type FaultCheck<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<()>> + Send + 'a>>;

/// The key of an update, delete or condition check member.
fn member_key(item: &TransactWriteItem) -> Option<(&TableName, &KeyAttributes)> {
    item.update
        .as_ref()
        .map(|update| (&update.table_name, &update.key))
        .or_else(|| {
            item.delete
                .as_ref()
                .map(|delete| (&delete.table_name, &delete.key))
        })
        .or_else(|| {
            item.condition_check
                .as_ref()
                .map(|check| (&check.table_name, &check.key))
        })
}

/// The stored entity type attribute (`storage_types`' private
/// `ENTITY_TYPE_ATTR`).
const ENTITY_TYPE_ATTR: &str = "et";

fn entity_of(item: &WireItem) -> Option<String> {
    item.string_attribute(ENTITY_TYPE_ATTR)
        .ok()
        .flatten()
        .map(std::borrow::Cow::into_owned)
}

impl DatabaseManager {
    /// Installs the plan; a manager takes one plan for its lifetime.
    pub fn install_fault_plan(&self, plan: Arc<FaultPlan>) -> Result<(), Arc<FaultPlan>> {
        self.fault_plan.set(plan)
    }

    pub(super) fn watching_fault_plan(&self, point: FaultPoint) -> Option<&Arc<FaultPlan>> {
        self.fault_plan.get().filter(|plan| plan.is_watching(point))
    }

    /// Checks a put before the call, or a read after it, by the items it
    /// writes or returned.
    pub(super) fn check_items<'a>(
        plan: &FaultPlan,
        point: FaultPoint,
        items: impl Iterator<Item = &'a WireItem>,
    ) -> StorageResult<()> {
        let entities: Vec<_> = items.map(entity_of).collect();
        Self::fail_if_fired(plan, point, &entities)
    }

    /// Checks a key-addressed update or delete by the stored item's type.
    /// Boxed as `dyn`, so the entry points' future types stay as deep as
    /// without the feature.
    pub(super) fn check_keyed_write<'a>(
        &'a self,
        plan: &'a FaultPlan,
        point: FaultPoint,
        table_name: &'a TableName,
        key: &'a KeyAttributes,
    ) -> FaultCheck<'a> {
        Box::pin(async move {
            let entity = self.load_stored_entity(table_name, key).await;
            Self::fail_if_fired(plan, point, &[entity])
        })
    }

    /// Checks a transaction by each member's entity type; boxed like
    /// `check_keyed_write`.
    pub(super) fn check_transaction<'a>(
        &'a self,
        plan: &'a FaultPlan,
        items: &'a [TransactWriteItem],
    ) -> FaultCheck<'a> {
        Box::pin(async move {
            let mut entities = Vec::with_capacity(items.len());
            for item in items {
                let entity = match &item.put {
                    Some(put) => entity_of(&put.item),
                    None => match member_key(item) {
                        Some((table, key)) => self.load_stored_entity(table, key).await,
                        None => None,
                    },
                };
                entities.push(entity);
            }
            Self::fail_if_fired(plan, FaultPoint::TransactWrite, &entities)
        })
    }

    fn fail_if_fired(
        plan: &FaultPlan,
        point: FaultPoint,
        entities: &[Option<String>],
    ) -> StorageResult<()> {
        match plan.decide(point, entities) {
            Some((error, member)) => Err(injected_error(point, error, member, entities.len())),
            None => Ok(()),
        }
    }

    /// The stored item's entity type, read without faults or the table
    /// stamp check; `None` when absent or unreadable.
    async fn load_stored_entity(
        &self,
        table_name: &TableName,
        key: &KeyAttributes,
    ) -> Option<String> {
        let mut request = GetItemRequest::new(table_name.clone(), key.clone());
        request.consistent_read = Some(true);
        self.run_dynamo_admitted(
            ROUTED_DEFAULT_CONNECTION_ID,
            AdmissionClass::PointRead,
            |dynamo| async move { dynamo.get_item(request).await },
        )
        .await
        .ok()?
        .item
        .as_ref()
        .and_then(entity_of)
    }
}
