//! Shared TransactWriteItems validation, replay, and one-attempt execution.

use std::{future::Future, sync::Arc};

use storage_backfill::GsiProjectionLifecycle;
use storage_types::{
    AttemptDeadline, BoundTableInfo, CancellationReason, DeleteItemRequest,
    DynamoRequestValidate as _, KeyAttributes, PutItemRequest, StorageEnum, StorageError,
    StorageResult, TableName, TimestampMillis, TransactConditionCheckRequest, TransactWriteItem,
    TransactWriteItemsRequest, TransactWriteItemsResponse, UpdateItemRequest,
    condition::CompiledCondition, context::WrappedError as _,
    return_values_on_condition_check_failure_all_old, transact_key_fingerprint,
    transaction_canceled_for_indexed_reasons, transaction_cancellation_reason_at,
    transaction_write_binding_error_with_len, validate_transact_key,
};

use crate::{
    BoundDeleteItem, BoundPutItem, BoundUpdateItem, DeleteItemShape, ItemWriteAttempt,
    ItemWriteObservation, ItemWriteObservationRead, PutItemShape, SemanticDecision,
    UpdateItemShape,
    dynamo_write_execution::AcceptedWriteMember,
    transact_idempotency::{TransactTokenRequest, encode_transact_receipt},
};

/// Where one transact receipt lives. A plain request token uses the
/// receipt table. A scheduled-job effect uses its execution's receipt
/// group in the scheduled-job data keyspace, so the job store removes it
/// with the execution.
#[derive(Clone, Copy, Debug)]
pub enum ReceiptSlot<'a> {
    Request(&'a str),
    JobEffect(&'a scheduled_bg_jobs::store::StoreKey),
}

/// The lowerer only protects and stores opaque bytes. Token identity, expiry,
/// replay, and response decisions are shared across all five drivers.
pub trait DynamoTransactWriteAttempt: ItemWriteAttempt + crate::CatalogAttempt {
    fn read_write_observations(
        &mut self,
        batch: crate::WriteObservationBatch<'_>,
    ) -> impl Future<Output = StorageResult<crate::WriteObservationBatchResult>> + Send {
        crate::read_write_observations_default(self, batch)
    }

    /// Loads an ordered scheduled-job row with conflict protection in this
    /// same native attempt. Unsupported adapters must fail closed.
    fn read_scheduled_jobs(
        &mut self,
        _keys: &[scheduled_bg_jobs::store::StoreKey],
    ) -> impl Future<Output = StorageResult<Vec<Option<Vec<u8>>>>> + Send {
        async {
            Err(StorageError::unsupported(
                "atomic scheduled-job effects unavailable",
            ))
        }
    }

    fn read_transact_receipt(
        &mut self,
        slot: ReceiptSlot<'_>,
    ) -> impl Future<Output = StorageResult<Option<Vec<u8>>>> + Send;

    fn stage_transact_receipt(
        &mut self,
        slot: ReceiptSlot<'_>,
        receipt: Vec<u8>,
    ) -> StorageResult<()>;
}

pub struct DynamoTransactWriteShape {
    members: Vec<MemberShape>,
    token: Option<TransactTokenRequest>,
    effect_authority: Option<crate::job_write_authority::JobWriteAuthority>,
}

enum MemberShape {
    Put(Arc<PutItemShape>),
    Update(Arc<UpdateItemShape>),
    Delete(Arc<DeleteItemShape>),
    Check(Arc<ConditionCheckShape>),
}

struct ConditionCheckShape {
    table_name: TableName,
    key: KeyAttributes,
    condition: CompiledCondition,
    return_old_on_failure: bool,
}

struct BoundConditionCheck {
    table: Arc<BoundTableInfo>,
    shape: Arc<ConditionCheckShape>,
}

enum BoundMember {
    Put(Box<BoundPutItem>),
    Update(BoundUpdateItem),
    Delete(Box<BoundDeleteItem>),
    Check(BoundConditionCheck),
}

type AcceptedTransactWriteMember = AcceptedWriteMember<()>;

impl MemberShape {
    fn table_name(&self) -> &TableName {
        match self {
            Self::Put(shape) => &shape.table_name,
            Self::Update(shape) => &shape.table_name,
            Self::Delete(shape) => &shape.table_name,
            Self::Check(shape) => &shape.table_name,
        }
    }

    fn bind(&self, table: Arc<BoundTableInfo>) -> StorageResult<BoundMember> {
        if matches!(self, Self::Check(_)) {
            table.require_data_readable()?;
        } else {
            table.require_local_writes()?;
        }
        let key = match &self {
            Self::Put(_) => None,
            Self::Update(shape) => Some(shape.key()),
            Self::Delete(shape) => Some(shape.key()),
            Self::Check(shape) => Some(&shape.key),
        };
        if let Some(key) = key {
            validate_transact_key(&table.info, key)
                .map_err(storage_types::batch_write_key_validation_error)?;
        }
        match self {
            Self::Put(shape) => Arc::clone(shape)
                .bind_table(table)
                .map(Box::new)
                .map(BoundMember::Put),
            Self::Update(shape) => Arc::clone(shape)
                .bind_validated_key(table)
                .map(BoundMember::Update),
            Self::Delete(shape) => Arc::clone(shape)
                .bind_validated_key(table)
                .map(Box::new)
                .map(BoundMember::Delete),
            Self::Check(shape) => Ok(BoundMember::Check(BoundConditionCheck {
                table,
                shape: Arc::clone(shape),
            })),
        }
    }
}

impl BoundMember {
    fn target(&self) -> (&BoundTableInfo, &KeyAttributes) {
        match self {
            Self::Put(bound) => (&bound.table, &bound.key),
            Self::Update(bound) => (&bound.table, &bound.key),
            Self::Delete(bound) => (&bound.table, &bound.key),
            Self::Check(bound) => (&bound.table, &bound.shape.key),
        }
    }
}

impl DynamoTransactWriteShape {
    pub fn try_from_request(
        request: TransactWriteItemsRequest,
        endpoint: &storage_types::MessagingIdentity,
        caller_identity: Option<crate::CallerRequestIdentity>,
    ) -> StorageResult<Self> {
        request
            .validate_for_dynamodb()
            .map_err(StorageError::raw_validation)?;
        let token = TransactTokenRequest::try_from_request(&request, caller_identity)?;
        let mut members = Vec::with_capacity(request.transact_items.len());
        for (index, item) in request.transact_items.into_iter().enumerate() {
            if let Some((action, table)) = item.named_table() {
                table.validate_transaction_region(endpoint, index + 1, action)?;
            }
            members.push(MemberShape::try_from(item)?);
        }
        Ok(Self {
            members,
            token,
            effect_authority: None,
        })
    }

    /// Requires a runtime-issued witness and binds receipt replay to its
    /// logical execution rather than its replaceable claim generation.
    pub(crate) fn authorize_effect(
        mut self,
        authority: crate::job_write_authority::JobWriteAuthority,
    ) -> StorageResult<Self> {
        let token = self.token.as_mut().ok_or_else(|| {
            StorageError::validation("scheduled-job effects require a replay token")
        })?;
        token.authorize_effect(&authority)?;
        self.effect_authority = Some(authority);
        Ok(self)
    }

    pub fn bind(
        self: Arc<Self>,
        lookup: StorageResult<impl Fn(&TableName) -> StorageResult<Arc<BoundTableInfo>>>,
        deadline: AttemptDeadline,
    ) -> BoundTransactWrite {
        let receipt = self.token.is_some().then(|| Arc::clone(&self));
        let members = match lookup {
            Ok(lookup) => bind_members(&self.members, lookup),
            Err(error) if matches!(error.as_ref(), StorageEnum::TableNotFound { .. }) => {
                Ok(SemanticDecision::Rejected(error))
            }
            Err(error) => Err(error),
        };
        BoundTransactWrite {
            members,
            receipt,
            deadline,
            effect_authority: self.effect_authority.clone(),
        }
    }

    pub(crate) fn token(&self) -> Option<&TransactTokenRequest> {
        self.token.as_ref()
    }

    pub fn table_names(&self) -> Vec<TableName> {
        let mut names = Vec::new();
        for member in &self.members {
            if !names.contains(member.table_name()) {
                names.push(member.table_name().clone());
            }
        }
        names
    }
}

/// The first member that fails its table's schema cancels the transaction;
/// duplicate items are rejected only after every member has bound.
fn bind_members(
    members: &[MemberShape],
    lookup: impl Fn(&TableName) -> StorageResult<Arc<BoundTableInfo>>,
) -> StorageResult<SemanticDecision<Vec<BoundMember>>> {
    let total = members.len();
    let mut bound = Vec::with_capacity(total);
    for (ordinal, member) in members.iter().enumerate() {
        let table = match lookup(member.table_name()) {
            Ok(table) => table,
            Err(error) if matches!(error.as_ref(), StorageEnum::TableNotFound { .. }) => {
                return Ok(SemanticDecision::Rejected(error));
            }
            Err(error) => return Err(error),
        };
        match member.bind(table) {
            Ok(item) => bound.push(item),
            Err(error)
                if matches!(
                    error.as_ref(),
                    StorageEnum::Validation { .. }
                        | StorageEnum::RawValidation { .. }
                        | StorageEnum::KeyValidation(_)
                ) =>
            {
                return Ok(SemanticDecision::Rejected(
                    transaction_write_binding_error_with_len(ordinal, total, error),
                ));
            }
            Err(error) => return Err(error),
        }
    }
    if has_duplicate_targets(&bound)? {
        return Ok(SemanticDecision::Rejected(
            storage_types::duplicate_transact_item_error(),
        ));
    }
    Ok(SemanticDecision::Accepted(bound))
}

fn has_duplicate_targets(members: &[BoundMember]) -> StorageResult<bool> {
    // String keys already compare by value regardless of attribute order.
    // Binary and numeric spellings still need canonical fingerprints.
    if members.iter().all(|member| {
        member
            .target()
            .1
            .iter()
            .all(|(_, value)| matches!(value, storage_types::AttributeValue::S(_)))
    }) {
        return Ok(members.iter().enumerate().any(|(index, member)| {
            let (table, key) = member.target();
            members[..index].iter().any(|previous| {
                let (other, other_key) = previous.target();
                table.info.table_name.dynamodb_resource_name()
                    == other.info.table_name.dynamodb_resource_name()
                    && key == other_key
            })
        }));
    }
    let mut seen = Vec::with_capacity(members.len());
    for member in members {
        let (table, key) = member.target();
        let fingerprint = transact_key_fingerprint(&table.info, key)?;
        if seen.contains(&fingerprint) {
            return Ok(true);
        }
        seen.push(fingerprint);
    }
    Ok(false)
}

pub struct BoundTransactWrite {
    /// The shape of a tokenized request, whose receipt is staged.
    receipt: Option<Arc<DynamoTransactWriteShape>>,
    /// The attempt's deadline, which bounds when it can commit.
    deadline: AttemptDeadline,
    members: StorageResult<SemanticDecision<Vec<BoundMember>>>,
    effect_authority: Option<crate::job_write_authority::JobWriteAuthority>,
}

impl BoundTransactWrite {
    pub(crate) fn indexed_put_items(&mut self) -> Vec<&BoundPutItem> {
        let Ok(SemanticDecision::Accepted(members)) = &mut self.members else {
            return Vec::new();
        };
        crate::dynamo_bound_write::index_put_items(members.iter_mut().filter_map(|member| {
            match member {
                BoundMember::Put(item) => Some(item.as_mut()),
                _ => None,
            }
        }))
    }

    pub(crate) async fn accept_observations<A: DynamoTransactWriteAttempt>(
        self,
        attempt: &mut A,
        clock: &dyn storage_types::Clock,
        observations: storage_types::Exact<(ItemWriteObservation, GsiProjectionLifecycle)>,
    ) -> StorageResult<SemanticDecision<AcceptedTransactWrite>> {
        let authority = self.effect_authority.as_ref();
        let members = match self.members? {
            SemanticDecision::Accepted(members) => members,
            SemanticDecision::Rejected(error) => {
                Self::check_effect_authority(authority, attempt, clock).await?;
                return Ok(SemanticDecision::Rejected(error));
            }
        };
        // The job rows are read with a row lock, which assigns the Postgres
        // transaction ID. Read them after the item locks so that the stream
        // positions of this attempt follow the item lock order.
        let accepted = accept_members(members, observations)?;
        Self::check_effect_authority(authority, attempt, clock).await?;
        let members = match accepted {
            SemanticDecision::Accepted(members) => members,
            SemanticDecision::Rejected(error) => return Ok(SemanticDecision::Rejected(error)),
        };
        // The receipt records the latest instant this attempt can still commit.
        let receipt = self
            .receipt
            .map(|shape| PreparedTransactReceipt::try_new(shape, self.deadline, clock))
            .transpose()?;
        Ok(SemanticDecision::Accepted(AcceptedTransactWrite {
            members,
            receipt,
        }))
    }

    async fn check_effect_authority<A: DynamoTransactWriteAttempt>(
        authority: Option<&crate::job_write_authority::JobWriteAuthority>,
        attempt: &mut A,
        clock: &dyn storage_types::Clock,
    ) -> StorageResult<()> {
        if let Some(authority) = authority {
            let values = attempt
                .read_scheduled_jobs(authority.observation_keys())
                .await?
                .into_iter()
                .map(|value| value.map(bytes::Bytes::from))
                .collect::<Vec<_>>();
            let valid = authority
                .matches_observations(
                    &values,
                    scheduled_bg_jobs::Timestamp::from_millis(clock.now().timestamp_millis()),
                )
                .map_err(|_| StorageError::internal("scheduled-job authority is corrupt"))?;
            if !valid {
                return Err(StorageEnum::ConditionalCheckFailed.into());
            }
        }
        Ok(())
    }

    pub(crate) fn observation_reads(&self) -> Vec<ItemWriteObservationRead<'_>> {
        let Ok(SemanticDecision::Accepted(members)) = &self.members else {
            return Vec::new();
        };
        members
            .iter()
            .map(|member| {
                let (table, key) = member.target();
                match member {
                    BoundMember::Check(_) => ItemWriteObservationRead::ConditionCheck(table, key),
                    _ => ItemWriteObservationRead::Write(table, key),
                }
            })
            .collect()
    }

    pub(crate) fn needs_history(&self) -> bool {
        matches!(&self.members, Ok(SemanticDecision::Accepted(members)) if members.iter().any(|member| match member {
            BoundMember::Put(item) => item.table.info.requires_stream_entry(),
            BoundMember::Update(item) => item.table.info.requires_stream_entry(),
            BoundMember::Delete(item) => item.table.info.requires_stream_entry(),
            BoundMember::Check(_) => false,
        }))
    }
}

pub struct AcceptedTransactWrite {
    members: Vec<AcceptedTransactWriteMember>,
    receipt: Option<PreparedTransactReceipt>,
}

struct PreparedTransactReceipt {
    shape: Arc<DynamoTransactWriteShape>,
    bytes: Vec<u8>,
}

impl PreparedTransactReceipt {
    fn try_new(
        shape: Arc<DynamoTransactWriteShape>,
        deadline: AttemptDeadline,
        clock: &dyn storage_types::Clock,
    ) -> StorageResult<Self> {
        let token = shape
            .token
            .as_ref()
            .ok_or_else(|| StorageError::internal("prepared receipt lacks a token"))?;
        let remaining = deadline.settle().remaining().as_millis();
        let commit_by = clock.now() + i64::try_from(remaining).unwrap_or(i64::MAX);
        let bytes = encode_transact_receipt(token, commit_by)?;
        Ok(Self { shape, bytes })
    }
}

impl AcceptedTransactWrite {
    pub async fn apply<A: DynamoTransactWriteAttempt>(
        self,
        attempt: &mut A,
        captured_at: TimestampMillis,
    ) -> StorageResult<TransactWriteItemsResponse> {
        infrastructure_provider::with_physical_record_attempt!(attempt, attempt, {
            for member in self.members {
                member.prepare_effects(attempt, captured_at).await?;
            }

            let response = TransactWriteItemsResponse {
                consumed_capacity: None,
                item_collection_metrics: None,
            };
            if let Some(receipt) = self.receipt {
                let request = receipt
                    .shape
                    .token
                    .as_ref()
                    .ok_or_else(|| StorageError::internal("prepared receipt lacks a token"))?;
                attempt.stage_transact_receipt(request.slot(), receipt.bytes)?;
            }
            Ok(response)
        })
    }
}

fn accept_members(
    bound: Vec<BoundMember>,
    observations: storage_types::Exact<(ItemWriteObservation, GsiProjectionLifecycle)>,
) -> StorageResult<SemanticDecision<Vec<AcceptedTransactWriteMember>>> {
    let total = bound.len();
    let mut accepted = Vec::with_capacity(total);
    let mut reasons = None;
    for (ordinal, (item, observation)) in bound.into_iter().zip(observations).enumerate() {
        match accept_member(item, observation)? {
            SemanticDecision::Accepted(member) => accepted.push(member),
            SemanticDecision::Rejected(error) => {
                let error = match error.into_transact_empty_key_validation() {
                    Ok(validation) => return Err(validation),
                    Err(error) => error,
                };
                let reasons = reasons.get_or_insert_with(|| vec![None; total]);
                reasons[ordinal] = Some(cancellation_reason(&error).ok_or_else(|| {
                    StorageError::internal("transaction rejection has no cancellation reason")
                })?);
            }
        }
    }
    if let Some(error) = reasons.and_then(transaction_canceled_for_indexed_reasons) {
        return Ok(SemanticDecision::Rejected(error));
    }
    Ok(SemanticDecision::Accepted(accepted))
}

fn accept_member(
    member: BoundMember,
    (observed, lifecycle): (ItemWriteObservation, GsiProjectionLifecycle),
) -> StorageResult<SemanticDecision<AcceptedTransactWriteMember>> {
    Ok(match member {
        BoundMember::Put(bound) => bound
            .accept_old(observed, lifecycle)?
            .map(|(accepted, _)| AcceptedTransactWriteMember::Upsert(Box::new(accepted))),
        BoundMember::Update(bound) => {
            bound.accept_old(observed, lifecycle)?.map(|(accepted, _)| {
                accepted.map_or(AcceptedTransactWriteMember::NoChange, |item| {
                    AcceptedTransactWriteMember::Upsert(Box::new(item))
                })
            })
        }
        BoundMember::Delete(bound) => bound
            .accept_old(observed, lifecycle)?
            .map(|accepted| AcceptedTransactWriteMember::Delete(Box::new(accepted))),
        BoundMember::Check(bound) => {
            check_condition(bound, observed)?.map(AcceptedTransactWriteMember::ConditionCheck)
        }
    })
}

fn check_condition(
    bound: BoundConditionCheck,
    observed: ItemWriteObservation,
) -> StorageResult<SemanticDecision<()>> {
    let old = crate::dynamo_put_item::ObservedWrite::try_new(observed, &bound.shape.key)?;
    crate::dynamo_put_item::check_write_condition(
        Some(&bound.shape.condition),
        old.item.as_deref(),
        bound.shape.return_old_on_failure,
    )
}

fn cancellation_reason(error: &StorageError) -> Option<CancellationReason> {
    match error.to_enum() {
        StorageEnum::ConditionalCheckFailedWithItem { item } => Some(
            CancellationReason::conditional_check_failed(Some(item.clone())),
        ),
        _ => transaction_cancellation_reason_at(error, 0),
    }
}

impl TryFrom<TransactWriteItem> for MemberShape {
    type Error = StorageError;

    fn try_from(item: TransactWriteItem) -> StorageResult<Self> {
        match (item.put, item.update, item.delete, item.condition_check) {
            (Some(put), None, None, None) => {
                let mut request = PutItemRequest::new(put.table_name, put.item);
                request.indexers = put.indexers;
                request.condition_expression = put.condition_expression;
                request.expression_attribute_names = put.expression_attribute_names;
                request.expression_attribute_values = put.expression_attribute_values;
                request.return_values_on_condition_check_failure =
                    put.return_values_on_condition_check_failure;
                PutItemShape::from_validated_request(request)
                    .map(Arc::new)
                    .map(Self::Put)
            }
            (None, Some(update), None, None) => {
                UpdateItemShape::from_validated_request(UpdateItemRequest {
                    table_name: update.table_name,
                    key: update.key,
                    indexers: update.indexers,
                    update_expression: Some(update.update_expression),
                    attribute_updates: None,
                    condition_expression: update.condition_expression,
                    expression_attribute_names: update.expression_attribute_names,
                    expression_attribute_values: update.expression_attribute_values,
                    expected: None,
                    conditional_operator: None,
                    return_values: None,
                    return_consumed_capacity: None,
                    return_item_collection_metrics: None,
                    return_values_on_condition_check_failure: update
                        .return_values_on_condition_check_failure,
                })
                .map(Arc::new)
                .map(Self::Update)
            }
            (None, None, Some(delete), None) => {
                let mut request = DeleteItemRequest::new(delete.table_name, delete.key);
                request.condition_expression = delete.condition_expression;
                request.expression_attribute_names = delete.expression_attribute_names;
                request.expression_attribute_values = delete.expression_attribute_values;
                request.return_values_on_condition_check_failure =
                    delete.return_values_on_condition_check_failure;
                DeleteItemShape::from_validated_request(request)
                    .map(Arc::new)
                    .map(Self::Delete)
            }
            (None, None, None, Some(check)) => {
                condition_check_shape(check).map(Arc::new).map(Self::Check)
            }
            _ => Err(StorageError::validation(
                "Each TransactWriteItem must contain exactly one operation",
            )),
        }
    }
}

fn condition_check_shape(
    mut check: TransactConditionCheckRequest,
) -> StorageResult<ConditionCheckShape> {
    let condition = CompiledCondition::compile_write(
        Some(check.condition_expression),
        check.expression_attribute_names,
        check.expression_attribute_values,
    )?
    .ok_or_else(|| StorageError::validation("ConditionCheck requires a condition"))?;
    check.key.normalize_for_write();
    Ok(ConditionCheckShape {
        table_name: check.table_name,
        key: check.key,
        condition,
        return_old_on_failure: return_values_on_condition_check_failure_all_old(
            check.return_values_on_condition_check_failure.as_ref(),
        ),
    })
}
