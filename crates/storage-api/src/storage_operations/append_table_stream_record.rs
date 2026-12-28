use http_error::HttpApiError;
use storage::DatabaseManager;
use storage_types::TableName;

use crate::types::Response;

pub(crate) async fn append_table_stream_record(
    db: &DatabaseManager,
    payload: serde_json::Value,
) -> Result<Response, HttpApiError> {
    let (table, data) = read_table_append(&payload)?;
    let id = db
        .append_table_stream_record(&table, data.as_bytes())
        .await
        .map_err(crate::errors::dynamodb_storage_error)?;
    Ok(Response::Raw(serde_json::json!({
        "Message": "Table stream record appended", "StreamItemId": id.to_string()
    })))
}

fn read_table_append(
    payload: &serde_json::Value,
) -> Result<(storage_types::TableHistoryTarget, &str), HttpApiError> {
    let table = payload
        .get("TableName")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            HttpApiError::validation_error("TableName is required for a table stream append")
        })?;
    let data = payload
        .get("Data")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            HttpApiError::validation_error("Data is required for a table stream append")
        })?;
    let id = payload
        .get("TableId")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            HttpApiError::validation_error("TableId is required for a table stream append")
        })?;
    let target = storage_types::TableHistoryTarget::try_from((TableName::new(table), id))
        .map_err(crate::errors::dynamodb_storage_error)?;
    Ok((target, data))
}
