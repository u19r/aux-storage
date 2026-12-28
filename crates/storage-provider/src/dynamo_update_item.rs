//! Shared UpdateItem decision; PutItem owns the same physical upsert effects.

use std::sync::Arc;

use storage_backfill::GsiProjectionLifecycle;
use storage_types::{
    AttributeMap, AttributeValue, BoundTableInfo, DynamoRequestValidate, IndexerDeclaration,
    KeyAttributes, LogicalItemSize, ReturnValuesOldNewUpdated, StorageEnum, StorageError,
    StorageResult, TableName, UpdateItemRequest, UpdateItemResponse,
    condition::{CompiledCondition, PathElement},
    return_values_on_condition_check_failure_all_old, validate_transact_key,
};

use crate::{
    AcceptedUpsert, ItemWriteObservation, SemanticDecision,
    dynamo_put_item::ObservedWrite,
    update_logic::{
        UpdateOperand, UpdateOperation, apply_update_operations, parse_update_expression,
        updated_attribute_map, updated_attribute_map_borrowed,
    },
};

pub struct UpdateItemShape {
    pub table_name: TableName,
    key: KeyAttributes,
    pub(crate) operations: Vec<UpdateOperation>,
    indexers: Option<Vec<String>>,
    condition: Option<CompiledCondition>,
    return_values: Option<ReturnValuesOldNewUpdated>,
    return_old_on_condition_failure: bool,
}

fn reject_key_attribute_updates(
    key_schema: &[storage_types::KeySchemaElement],
    operations: &[UpdateOperation],
) -> StorageResult<()> {
    for operation in operations {
        let root = operation.field_path().root();
        if key_schema.iter().any(|key| key.attribute_name == root) {
            return Err(StorageError::validation(format!(
                "One or more parameter values were invalid: Cannot update attribute {root}. This \
                 attribute is part of the key"
            )));
        }
    }
    Ok(())
}

// AWS counts every SET and ADD target name and literal operand at its stored
// size before it evaluates the condition or reads the item, so an operand the
// update would not use still counts. REMOVE, DELETE and path operands do not.
// See docs/evidence/dynamodb-expression-cursor-aws-probe.md.
fn validate_update_operand_bytes(operations: &[UpdateOperation]) -> StorageResult<()> {
    let mut bytes = 0;
    for operation in operations {
        bytes += match operation {
            UpdateOperation::Remove { .. } | UpdateOperation::Delete { .. } => continue,
            UpdateOperation::Set { value, .. }
            | UpdateOperation::Add { value, .. }
            | UpdateOperation::SetIfNotExists { operand: value, .. } => value_bytes(value)?,
            UpdateOperation::SetExpression { value, .. } => operand_bytes(value)?,
            UpdateOperation::SetListAppend {
                operand1, operand2, ..
            } => value_bytes(operand1)? + value_bytes(operand2)?,
        };
        bytes += operation
            .field_path()
            .elements()
            .iter()
            .map(|element| match element {
                PathElement::Name(name) => name.len() as u64,
                PathElement::Index(_) => 0,
            })
            .sum::<u64>();
    }
    // An update without literals or targets has no size to check.
    if bytes == 0 {
        return Ok(());
    }
    LogicalItemSize::validate_update_bytes(bytes)
}

fn operand_bytes(operand: &UpdateOperand) -> StorageResult<u64> {
    match operand {
        UpdateOperand::Path(_) => Ok(0),
        UpdateOperand::Value(value) => value_bytes(value),
        UpdateOperand::IfNotExists { operand, .. } => operand_bytes(operand),
        UpdateOperand::Arithmetic { lhs, rhs, .. } => Ok(operand_bytes(lhs)? + operand_bytes(rhs)?),
        UpdateOperand::ListAppend { operand1, operand2 } => {
            Ok(operand_bytes(operand1)? + operand_bytes(operand2)?)
        }
    }
}

fn value_bytes(value: &AttributeValue) -> StorageResult<u64> {
    LogicalItemSize::sum_attribute_bytes([("", value)])
}

impl UpdateItemShape {
    pub(crate) fn key(&self) -> &KeyAttributes {
        &self.key
    }

    pub fn try_from_request(request: UpdateItemRequest) -> StorageResult<Self> {
        request
            .validate_for_dynamodb()
            .map_err(StorageError::raw_validation)?;
        Self::from_validated_request(request)
    }

    /// Parent batch/transaction validation covers member request fields.
    pub(crate) fn from_validated_request(mut request: UpdateItemRequest) -> StorageResult<Self> {
        let operations = match (
            request.update_expression.as_deref(),
            request.attribute_updates,
        ) {
            (Some(expression), None) => parse_update_expression(
                expression,
                request.expression_attribute_names.as_ref(),
                request.expression_attribute_values.as_ref(),
            )?,
            (None, Some(_)) => {
                return Err(StorageError::validation(
                    "AttributeUpdates is not supported; use UpdateExpression",
                ));
            }
            (None, None) => Vec::new(),
            (Some(_), Some(_)) => {
                return Err(StorageError::validation(
                    "UpdateItem cannot combine UpdateExpression and AttributeUpdates",
                ));
            }
        };
        validate_update_operand_bytes(&operations)?;
        let condition = CompiledCondition::compile_write(
            request.condition_expression,
            request.expression_attribute_names,
            request.expression_attribute_values,
        )?;
        request.key.normalize_for_write();
        Ok(Self {
            table_name: request.table_name,
            key: request.key,
            operations,
            indexers: request.indexers,
            condition,
            return_values: request.return_values,
            return_old_on_condition_failure: return_values_on_condition_check_failure_all_old(
                request.return_values_on_condition_check_failure.as_ref(),
            ),
        })
    }

    pub fn bind_table(
        self: Arc<Self>,
        table: Arc<BoundTableInfo>,
    ) -> StorageResult<BoundUpdateItem> {
        table.require_table_created()?;
        validate_transact_key(&table.info, &self.key)?;
        self.bind_validated_key(table)
    }

    /// Transaction members already checked this key against this table
    /// with the transaction's key error mapping.
    pub(crate) fn bind_validated_key(
        self: Arc<Self>,
        table: Arc<BoundTableInfo>,
    ) -> StorageResult<BoundUpdateItem> {
        reject_key_attribute_updates(&table.info.key_schema, &self.operations)?;
        Ok(BoundUpdateItem {
            table,
            key: self.key.clone(),
            shape: self,
        })
    }
}

pub struct BoundUpdateItem {
    pub table: Arc<BoundTableInfo>,
    pub key: KeyAttributes,
    shape: Arc<UpdateItemShape>,
}

impl BoundUpdateItem {
    pub fn accept_old(
        self,
        observed: ItemWriteObservation,
        lifecycle: GsiProjectionLifecycle,
    ) -> StorageResult<SemanticDecision<(Option<AcceptedUpsert>, UpdateReturnShape)>> {
        let old = ObservedWrite::try_new(observed, &self.key)?;
        // The only decode of the old image: condition, failure item, response
        // and update base.
        let old_map = old
            .item
            .as_deref()
            .map(AttributeMap::try_from)
            .transpose()?;
        if let Some(condition) = self.shape.condition.as_ref() {
            let absent = AttributeMap::new();
            if !condition.matches(old_map.as_ref().unwrap_or(&absent)) {
                let error = match (self.shape.return_old_on_condition_failure, old_map) {
                    (true, Some(item)) => StorageEnum::ConditionalCheckFailedWithItem { item },
                    _ => StorageEnum::ConditionalCheckFailed,
                };
                return Ok(SemanticDecision::Rejected(error.into()));
            }
        }
        let old_response = match self.shape.return_values {
            Some(ReturnValuesOldNewUpdated::AllOld) => old_map.clone(),
            Some(ReturnValuesOldNewUpdated::UpdatedOld) => old_map
                .as_ref()
                .and_then(|item| updated_attribute_map_borrowed(&self.shape.operations, item)),
            _ => None,
        };
        let base = old_map.unwrap_or_else(|| AttributeMap::from(&self.key));
        let indexers = self
            .shape
            .indexers
            .clone()
            .unwrap_or_else(|| old.indexers.clone());
        let updated = match self.evaluate_updated_item(base, indexers)? {
            SemanticDecision::Accepted(updated) => updated,
            SemanticDecision::Rejected(error) => return Ok(SemanticDecision::Rejected(error)),
        };
        // Removing a top-level attribute or set members from an absent item
        // leaves it absent. Validate and evaluate first so malformed operands
        // and document paths retain their normal errors. Empty requests and
        // combined actions keep their existing upsert behavior.
        if old.item.is_none()
            && matches!(self.shape.operations.as_slice(),
                [UpdateOperation::Remove { field } | UpdateOperation::Delete { field, .. }]
                if field.top_level().is_some())
        {
            return Ok(SemanticDecision::Accepted((
                None,
                UpdateReturnShape { attributes: None },
            )));
        }
        SemanticDecision::try_from(
            self.accept_updated_item(old, lifecycle, updated, old_response)
                .map(|(item, response)| (Some(item), response)),
        )
    }

    fn evaluate_updated_item(
        &self,
        base: AttributeMap,
        indexers: Vec<String>,
    ) -> StorageResult<SemanticDecision<(AttributeMap, LogicalItemSize, IndexerDeclaration)>> {
        let result: StorageResult<(AttributeMap, LogicalItemSize, IndexerDeclaration)> = (|| {
            let mut updated = apply_update_operations(base, &self.shape.operations)?
                .with_verified_keys(&self.key)?;
            updated.normalize_for_write();
            let item_size = LogicalItemSize::try_from_updated_entries(updated.iter())?;
            let declaration = IndexerDeclaration::try_new(indexers, self.table.info.max_indexers)?;
            storage_types::validate_logical_item(&updated, &declaration)?;
            Ok((updated, item_size, declaration))
        })(
        );
        SemanticDecision::try_from(result)
    }

    fn accept_updated_item(
        self,
        old: ObservedWrite,
        lifecycle: GsiProjectionLifecycle,
        (updated, item_size, declaration): (AttributeMap, LogicalItemSize, IndexerDeclaration),
        old_response: Option<AttributeMap>,
    ) -> StorageResult<(AcceptedUpsert, UpdateReturnShape)> {
        let new_item = storage_types::VerifiedWireItem::encode_key_complete(&updated)?;
        let attributes = match self.shape.return_values {
            Some(ReturnValuesOldNewUpdated::AllOld | ReturnValuesOldNewUpdated::UpdatedOld) => {
                old_response
            }
            Some(ReturnValuesOldNewUpdated::AllNew) => Some(updated),
            Some(ReturnValuesOldNewUpdated::UpdatedNew) => {
                updated_attribute_map(&self.shape.operations, updated)
            }
            None | Some(ReturnValuesOldNewUpdated::None) => None,
        };
        let prepared_gsi = storage_backfill::PreparedGsiPut::try_new(
            &self.table.info,
            new_item.shared(),
            &declaration,
        )
        .map_err(StorageError::for_index_key_update)?;
        let history_route =
            crate::dynamo_write_execution::prepare_history_route(&self.table, &self.key)?;
        let accepted = AcceptedUpsert {
            preparation_slot: None,
            history_route,
            ttl: crate::dynamo_put_item::UpsertTtlPreparation::ObservedItem,
            table: self.table,
            key: self.key,
            new_item,
            item_size,
            old_item: old.item,
            declaration,
            old_indexers: old.indexers,
            old_provenance: old.provenance,
            old_marker: old.marker,
            regional: None,
            gsi_lifecycle: lifecycle,
            prepared_gsi,
        };
        Ok((accepted, UpdateReturnShape { attributes }))
    }
}

/// The response attributes, shaped from the maps the accept step already held.
pub struct UpdateReturnShape {
    attributes: Option<AttributeMap>,
}

impl UpdateReturnShape {
    pub(crate) fn into_response(self) -> UpdateItemResponse {
        UpdateItemResponse {
            attributes: self.attributes,
            consumed_capacity: None,
        }
    }
}
