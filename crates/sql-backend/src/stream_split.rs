//! Physical SQL rows for one shared SystemStream split decision.

use std::borrow::Cow;

use storage_provider::SYSTEM_STREAM_SNAPSHOT_BYTES;
use storage_types::{ReadProtection, StorageEnum, StorageError, StorageResult, storage_serde};
use stream_provider::{
    SystemStreamHistory, SystemStreamSplitOperationId, SystemStreamSplitReceipt,
};

use crate::{
    SqlAttempt, SqlEngine, SqlLayout, SqlStatement, SqlValue,
    sql_template::sql_template,
    stream_history::{decode_history_page, history_statement},
};

pub(crate) async fn read_split_state<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    parent: &storage_types::SystemStreamLineageId,
    operation_id: &SystemStreamSplitOperationId,
) -> StorageResult<(SystemStreamHistory, Option<SystemStreamSplitReceipt>)> {
    let receipt = SqlStatement::new(
        sql_template!(engine,
            "SELECT receipt_blob FROM " ["sys_system_stream_splits"],
            " WHERE scope_key = 'system' AND operation_id = " {1},
        ),
        vec![SqlValue::Text(operation_id.as_str().to_owned())],
    );
    let [history, receipt] = attempt
        .query_batch_protected(
            vec![
                (
                    history_statement(engine, crate::stream_history::HistoryRead::Split(parent)),
                    ReadProtection::Snapshot,
                ),
                (receipt, ReadProtection::Snapshot),
            ],
            SYSTEM_STREAM_SNAPSHOT_BYTES,
        )
        .await?
        .try_into()
        .map_err(|_| unavailable())?;
    let history = decode_history_page(history, engine)?;
    if receipt.more || receipt.rows.len() > 1 {
        return Err(unavailable());
    }
    let receipt = receipt
        .rows
        .first()
        .map(|row| match row.value(crate::ColumnIndex::new(0))? {
            SqlValue::Blob(bytes) => storage_serde::from_bytes(bytes),
            _ => Err(unavailable()),
        })
        .transpose()?;
    Ok((history, receipt))
}

pub(crate) async fn write_split<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    plan: &stream_provider::SystemStreamSplitPlan,
) -> StorageResult<()> {
    let stream_provider::SystemStreamSplitPlan::KnownEnd(receipt) = plan else {
        return Err(unavailable());
    };
    let split = &receipt.split;
    let scope = split.source_scope();
    let parent = split.sealed_parent();
    let generation = i64::try_from(scope.generation()).map_err(|_| unavailable())?;
    let sealed_after = i64::try_from(receipt.sealed_after_offset).map_err(|_| unavailable())?;
    let mut parent_check = Cow::Borrowed("");
    let mut parent_params = vec![
        SqlValue::Integer(sealed_after),
        SqlValue::Text(parent.shard_id().as_str().to_owned()),
        SqlValue::Text(parent.lineage_id().as_str().to_owned()),
    ];
    if engine.engine() != SqlEngine::Postgres {
        parent_check = sql_template!(engine,
            " AND EXISTS (SELECT 1 FROM " ["sys_system_stream_sequences"],
            " WHERE scope_key = 'system' AND shard_id = " {4}, " AND next_offset = " {5},
            ")",
        );
        parent_params.extend([
            SqlValue::Text(parent.shard_id().as_str().to_owned()),
            SqlValue::Integer(sealed_after),
        ]);
    }
    let mut writes = vec![SqlStatement::new(
        format!(
            "UPDATE {} SET sealed = TRUE, sealed_after_offset = {} WHERE scope_key = 'system' AND \
             shard_id = {} AND lineage_id = {} AND sealed = FALSE AND sealed_after_offset IS \
             NULL{parent_check}",
            engine.relation_name("sys_system_stream_lineage"),
            engine.engine().placeholder(1),
            engine.engine().placeholder(2),
            engine.engine().placeholder(3),
        ),
        parent_params,
    )];
    for child in split.children() {
        let lineage = child.lineage();
        let initial = i64::try_from(child.initial_sequence().get()).map_err(|_| unavailable())?;
        writes.push(SqlStatement::new(
            sql_template!(engine,
                "INSERT INTO " ["sys_system_stream_lineage"],
                " (scope_key, shard_id, lineage_id, parent_lineage_id, sealed, \
                 initial_sequence) VALUES ('system', " {1},
                ", " {2}, ", " {3}, ", FALSE, " {4}, ")",
            ),
            vec![
                SqlValue::Text(lineage.shard_id().as_str().to_owned()),
                SqlValue::Text(lineage.lineage_id().as_str().to_owned()),
                SqlValue::Text(parent.lineage_id().as_str().to_owned()),
                SqlValue::Integer(initial),
            ],
        ));
        if engine.engine() == SqlEngine::Postgres {
            continue;
        }
        writes.push(SqlStatement::new(
            sql_template!(engine,
                "INSERT INTO " ["sys_system_stream_sequences"],
                " (scope_key, shard_id, next_offset) VALUES ('system', " {1}, ", " {2}, ")",
            ),
            vec![
                SqlValue::Text(lineage.shard_id().as_str().to_owned()),
                SqlValue::Integer(initial),
            ],
        ));
    }
    writes.push(SqlStatement::new(
        sql_template!(engine,
            "INSERT INTO " ["sys_system_stream_splits"],
            " (scope_key, operation_id, receipt_blob) VALUES ('system', " {1}, ", " {2},
            ")",
        ),
        vec![
            SqlValue::Text(split.operation_id().as_str().to_owned()),
            SqlValue::Blob(storage_serde::to_bytes(receipt)?),
        ],
    ));
    // Publish a topology change without changing the scope incarnation.
    // The exclusive scope-table lock drains prior writers before the parent
    // tail read. Later writers observe the new route after acquiring their
    // compatible lock.
    writes.push(SqlStatement::new(
        sql_template!(engine,
            "UPDATE " ["sys_system_stream_scope"],
            " SET scope_id = scope_id WHERE scope_key = 'system' AND scope_id = " {1},
            " AND generation = " {2},
        ),
        vec![
            SqlValue::Text(scope.scope_id().as_str().to_owned()),
            SqlValue::Integer(generation),
        ],
    ));
    if attempt
        .execute_batch(writes)
        .await?
        .into_iter()
        .any(|changed| changed != 1)
    {
        return Err(unavailable());
    }
    Ok(())
}

fn unavailable() -> StorageError {
    StorageEnum::HistoryUnavailable.into()
}
