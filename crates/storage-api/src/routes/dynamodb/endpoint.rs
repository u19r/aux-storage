use std::{future::Future, sync::Arc, time::Instant};

use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response as AxumResponse},
};
use http_error::{ErrorResponse, HttpApiError};
use storage_types::DescribeSystemStreamRequest;

use crate::{
    constants::{
        DYNAMODB_BODY_READ_STAGE as BODY_READ_STAGE, DYNAMODB_ERROR_STATUS as ERROR_STATUS,
        DYNAMODB_JSON_DECODE_STAGE as JSON_DECODE_STAGE, DYNAMODB_MANAGER_STAGE as MANAGER_STAGE,
        DYNAMODB_REQUEST_CONVERT_STAGE as REQUEST_CONVERT_STAGE,
        DYNAMODB_SUCCESS_STATUS as SUCCESS_STATUS,
    },
    errors::{http_api_error_headers, validation_error},
    routes::dynamodb_metrics::{
        DynamoRouteTimer, dynamodb_operation_label, status_label_for_manager,
        status_label_for_parse,
    },
    storage_operations::{describe_system_stream, get_stream_records},
    types::{AppState, Response as ApiResponse, UpdateContinuousBackupsRequest},
};

#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct DynamoError {
    pub(crate) status: StatusCode,
    pub(crate) headers: Box<HeaderMap>,
    pub(crate) body: Box<Json<ErrorResponse>>,
}

impl DynamoError {
    fn new(status: StatusCode, headers: HeaderMap, body: Json<ErrorResponse>) -> Self {
        Self {
            status,
            headers: Box::new(headers),
            body: Box::new(body),
        }
    }
}

impl IntoResponse for DynamoError {
    fn into_response(self) -> AxumResponse {
        (self.status, *self.headers, *self.body).into_response()
    }
}

macro_rules! execute_try_into_operation {
    ($body:expr, $timer:expr, $manager_call:expr) => {
        execute_try_into_operation!($body, $timer, $manager_call, |_| Ok(()))
    };
    ($body:expr, $timer:expr, $manager_call:expr, $check_wire_shape:expr) => {{
        let request = parse_try_into_request_timed($body, $timer, $check_wire_shape)?;
        record_manager_stage($timer, $manager_call(request)).await?
    }};
}

macro_rules! execute_dynamo_json_operation {
    ($body:expr, $timer:expr, $request_ty:ty, $manager_call:expr) => {{
        let request = parse_dynamo_json_request_timed::<$request_ty>(
            $body,
            $timer,
            try_from_capacity_error::<$request_ty>,
        )?;
        record_manager_stage($timer, $manager_call(request)).await?
    }};
}

macro_rules! execute_json_operation {
    ($body:expr, $timer:expr, $request_ty:ty, $manager_call:expr) => {{
        let request = parse_json_request_timed::<$request_ty>($body, $timer)?;
        record_manager_stage($timer, $manager_call(request)).await?
    }};
}

#[cfg_attr(feature = "openapi", utoipa::path(
    post,
    path = "/",
    summary = "Execute a DynamoDB-compatible storage operation.",
    description = "Sends a DynamoDB-compatible JSON-RPC request through the storage API using the `x-amz-target` header. `DynamoDB_20120810.QuerySourcePage` is an Aux extension, not a standard DynamoDB operation. It accepts a snake_case QueryTableRequest and runs the same query as the Rust query_table method, but returns each item together with its decoded storage key (ItemKey). The key contains table/index identity and partition/sort key values, not raw backend key bytes or SQL row locations. Both methods return evaluated item/byte counts and a continuation token. projection_expression applies to returned items; an index query returns its stored projection without fetching complete base-table items. Use query_table for ordinary item reads, query_table_stored_entity for automatic typed entity identity checks, or QuerySourcePage when code needs the storage key separately from item attributes. It requires an Aux server; AWS DynamoDB does not implement it.",
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "DynamoDB operation successful", body = serde_json::Value),
        (status = 400, description = "Bad request", body = ErrorResponse),
        (status = 404, description = "Resource not found", body = ErrorResponse),
        (status = 503, description = "Admission overloaded", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse)
    ),
    params(
        ("x-amz-target" = String, Header, description = "DynamoDB operation target (e.g., DynamoDB_20120810.CreateTable)")
    ),
    extensions(
        ("x-aux-audience" = json!("internal_private")),
        ("x-aux-internal" = json!(true)),
    )))]
pub async fn dynamodb_endpoint(
    State(app_state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<AxumResponse, DynamoError> {
    let target = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let operation = dynamodb_operation_label(target);
    let timer = DynamoRouteTimer::new(operation);
    let result = execute_dynamodb_operation(&app_state, target, &body, &timer).await;
    timer.record_request(status_label(&result));
    result
}

macro_rules! execute_contract_operation {
    (@decode $body:expr, $timer:expr, $request:ty, convert, $call:expr) => {
        {
            let request = parse_try_into_request_timed::<$request>($body, $timer, |_| Ok(()))?;
            record_manager_stage($timer, $call(request)).await?
        }
    };
    (@decode $body:expr, $timer:expr, $request:ty, table, $call:expr) => {{
        let request = parse_try_into_request_timed::<$request>($body, $timer, table_name_wire_type)?;
        record_manager_stage($timer, $call(request)).await?
    }};
    (@decode $body:expr, $timer:expr, $request:ty, batch_write, $call:expr) => {{
        let request =
            parse_dynamo_json_request_timed::<$request>($body, $timer, try_from_capacity_error::<$request>)
                .map_err(|error| batch_write_wire_error($body, error))?;
        record_manager_stage($timer, $call(request)).await?
    }};
    (@decode $body:expr, $timer:expr, $request:ty, dynamo, $call:expr) => {
        execute_dynamo_json_operation!($body, $timer, $request, $call)
    };
    (@decode $body:expr, $timer:expr, $request:ty, transact_write, $call:expr) => {{
        let request = parse_dynamo_json_request_timed::<$request>($body, $timer, |body| {
            storage_types::transact_write_capacity_error(body)
        })?;
        record_manager_stage($timer, $call(request)).await?
    }};
    (@decode $body:expr, $timer:expr, $request:ty, read_sequence, $call:expr) => {{
        let request =
            parse_dynamo_json_request_timed::<$request>($body, $timer, read_sequence_capacity_error)?;
        record_manager_stage($timer, $call(request)).await?
    }};
    (@decode $body:expr, $timer:expr, $request:ty, json, $call:expr) => {
        execute_json_operation!($body, $timer, $request, $call)
    };
    ($(
        $action:ident: $target:literal,
        $remote:ident, $manager:ident, $request:ident, $response:ident,
        $decoder:ident, $metric:literal, $replay:ident, $admission:ident;
    )+) => {
        async fn execute_dynamodb_operation(
            state: &AppState,
            target: &str,
            body: &Bytes,
            timer: &DynamoRouteTimer,
        ) -> Result<AxumResponse, DynamoError> {
            timer.record_already_completed_stage(BODY_READ_STAGE, SUCCESS_STATUS);
            let db = &state.db_manager;
            let response = match target {
                $($target => {
                    execute_contract_operation!(@decode body, timer, storage_types::$request, $decoder,
                        |request| manager_call(db.$manager(request), ApiResponse::$action))
                })+

                "DynamoDB_20120810.DescribeEndpoints" => {
                    #[derive(serde::Deserialize)]
                    struct DescribeEndpointsRequest {}
                    let _: DescribeEndpointsRequest = parse_json_request_timed(body, timer)?;
                    let address = state
                        .dynamodb_discovery_authority
                        .as_deref()
                        .ok_or_else(|| {
                            with_empty_error_headers(validation_error(
                                "Endpoint discovery is not configured",
                            ))
                        })?;
                    ApiResponse::Raw(serde_json::json!({
                        "Endpoints": [{"Address": address, "CachePeriodInMinutes": 60}]
                    }))
                }
                "DynamoDB_20120810.CreateTable" => {
                    execute_try_into_operation!(body, timer, |request| manager_call(
                        db.create_table_request(request),
                        ApiResponse::CreateTable
                    ), table_name_wire_type)
                }
                "DynamoDB_20120810.UpdateTable" => {
                    execute_try_into_operation!(body, timer, |request| {
                        // Boxed: the replica-routing future is large, and the
                        // dispatch future is as large as its largest arm, which
                        // overflowed the stack of every route in debug builds.
                        manager_call(Box::pin(db.update_table(request)), ApiResponse::UpdateTable)
                    })
                }
                "DynamoDB_20120810.GetStreamRecords" => {
                    execute_try_into_operation!(body, timer, |request| { get_stream_records(db, request) })
                }
                "DynamoDB_20120810.DescribeSystemStream" => {
                    execute_try_into_operation!(body, timer, |request: DescribeSystemStreamRequest| {
                        describe_system_stream(db, request)
                    })
                }
                "DynamoDB_20120810.UpdateContinuousBackups" => {
                    execute_json_operation!(body, timer, UpdateContinuousBackupsRequest, |request| {
                        async move { update_continuous_backups(request) }
                    })
                }
                "DynamoDB_20120810.QuerySourcePage" => {
                    execute_json_operation!(body, timer, storage_types::QueryTableRequest, |request| {
                        manager_call(db.query_source_page(request), ApiResponse::QuerySourcePage)
                    })
                }
                _ => {
                    return Err(with_empty_error_headers(validation_error(format!(
                        "Unknown operation: {target}"
                    ))));
                }
            };

            timer.response_to_http(response)
        }

    };
}

storage_types::dynamo_operation_contract!(execute_contract_operation);

fn update_continuous_backups(
    request: UpdateContinuousBackupsRequest,
) -> Result<ApiResponse, HttpApiError> {
    let UpdateContinuousBackupsRequest {
        table_name,
        point_in_time_recovery_specification,
    } = request;
    let _ = (
        table_name,
        point_in_time_recovery_specification.point_in_time_recovery_enabled,
    );
    Err(HttpApiError::validation_error(
        "UpdateContinuousBackups is not yet supported on the AuxFn storage compatibility surface",
    ))
}

async fn manager_call<T>(
    operation: impl Future<Output = storage_types::StorageResult<T>>,
    respond: fn(T) -> ApiResponse,
) -> Result<ApiResponse, HttpApiError> {
    operation
        .await
        .map(respond)
        .map_err(crate::errors::dynamodb_storage_error)
}

async fn record_manager_stage<F>(
    timer: &DynamoRouteTimer,
    future: F,
) -> Result<ApiResponse, DynamoError>
where
    F: Future<Output = Result<ApiResponse, HttpApiError>>,
{
    let started = Instant::now();
    let result = future.await;
    timer.record_stage(MANAGER_STAGE, status_label_for_manager(&result), started);
    if let Err(error) = &result {
        if is_conditional_check_failed_api_error(error) {
            tracing::info!(
                error_type = %error.error_type,
                status_code = error.status_code,
                "dynamodb manager operation failed before protocol mapping"
            );
        } else {
            tracing::warn!(
                error_type = %error.error_type,
                status_code = error.status_code,
                "dynamodb manager operation failed before protocol mapping"
            );
        }
    }
    result.map_err(http_api_error_to_dynamo_error)
}

pub(crate) fn is_conditional_check_failed_api_error(error: &HttpApiError) -> bool {
    error
        .error_type
        .ends_with("ConditionalCheckFailedException")
}

/// DynamoDB table control operations distinguish a JSON token-type error from a
/// well-formed string whose value does not satisfy the table-name constraints.
fn table_name_wire_type(payload: &serde_json::Value) -> Result<(), DynamoError> {
    use serde_json::Value;
    let message = match payload.get("TableName") {
        Some(Value::Number(number)) if number.is_f64() => {
            Some("DECIMAL_VALUE cannot be converted to String")
        }
        Some(Value::Number(_)) => Some("NUMBER_VALUE cannot be converted to String"),
        Some(Value::Bool(true)) => Some("TRUE_VALUE cannot be converted to String"),
        Some(Value::Bool(false)) => Some("FALSE_VALUE cannot be converted to String"),
        Some(Value::Object(_)) => Some("Start of structure or map found where not expected"),
        Some(Value::Array(_)) => None,
        _ => return Ok(()),
    };
    Err(serialization_error(message))
}

fn batch_write_wire_error(body: &Bytes, error: DynamoError) -> DynamoError {
    // Only malformed batches reach this path. Inspect just the RequestItems
    // token, without decoding a second copy of valid items or unrelated request
    // fields.
    #[derive(serde::Deserialize)]
    struct Fields<'a> {
        #[serde(borrow, rename = "RequestItems")]
        request_items: Option<&'a serde_json::value::RawValue>,
    }
    let Ok(fields) = serde_json::from_slice::<Fields>(body) else {
        return error;
    };
    match fields
        .request_items
        .and_then(|value| value.get().as_bytes().first())
    {
        Some(b'[') => serialization_error(None),
        Some(b'"' | b'0'..=b'9' | b'-' | b't' | b'f') => {
            serialization_error(Some("Unexpected field type"))
        }
        _ => error,
    }
}

fn serialization_error(message: Option<&str>) -> DynamoError {
    with_empty_error_headers((
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error_type: "com.amazon.coral.service#SerializationException".to_owned(),
            transaction_message: message.map(str::to_owned),
            ..Default::default()
        }),
    ))
}

fn parse_try_into_request_timed<T>(
    body: &Bytes,
    timer: &DynamoRouteTimer,
    check_wire_shape: impl FnOnce(&serde_json::Value) -> Result<(), DynamoError>,
) -> Result<T, DynamoError>
where
    T: TryFrom<serde_json::Value, Error = String>,
{
    let started = Instant::now();
    // TODO: benchmark direct typed decoding against this Value-based conversion
    // path.
    let payload = parse_json_value(body).map_err(with_empty_error_headers);
    timer.record_stage(JSON_DECODE_STAGE, status_label_for_parse(&payload), started);
    let payload = payload?;
    let started = Instant::now();
    let result = check_wire_shape(&payload).and_then(|()| {
        payload
            .try_into()
            .map_err(|message| with_empty_error_headers(validation_error(message)))
    });
    timer.record_stage(
        REQUEST_CONVERT_STAGE,
        status_label_for_parse(&result),
        started,
    );
    result
}

// Shared Dynamo operation shapes own request validation, including direct
// callers.
fn parse_dynamo_json_request_timed<T>(
    body: &Bytes,
    timer: &DynamoRouteTimer,
    explain_capacity_error: impl FnOnce(&Bytes) -> Option<String>,
) -> Result<T, DynamoError>
where
    T: serde::de::DeserializeOwned,
{
    let started = Instant::now();
    let result = parse_json_request_format(body, explain_capacity_error);
    timer.record_stage(JSON_DECODE_STAGE, status_label_for_parse(&result), started);
    result
}

fn parse_json_request_timed<T>(body: &Bytes, timer: &DynamoRouteTimer) -> Result<T, DynamoError>
where T: serde::de::DeserializeOwned {
    let started = Instant::now();
    let result = parse_json_request(body).map_err(with_empty_error_headers);
    timer.record_stage(JSON_DECODE_STAGE, status_label_for_parse(&result), started);
    result
}

fn status_label(result: &Result<AxumResponse, DynamoError>) -> &'static str {
    if result.is_ok() {
        SUCCESS_STATUS
    } else {
        ERROR_STATUS
    }
}

#[expect(
    clippy::result_large_err,
    reason = "test helpers and legacy route parsers use Axum JSON error tuples"
)]
#[cfg(any(test, feature = "internal-test-routes"))]
pub(crate) fn parse_try_into_request<T>(
    body: &Bytes,
) -> Result<T, (StatusCode, Json<ErrorResponse>)>
where T: TryFrom<serde_json::Value, Error = String> {
    let payload = parse_json_value(body)?;
    payload.try_into().map_err(validation_error)
}

#[expect(
    clippy::result_large_err,
    reason = "test helpers and legacy route parsers use Axum JSON error tuples"
)]
pub(crate) fn parse_json_request<T>(body: &Bytes) -> Result<T, (StatusCode, Json<ErrorResponse>)>
where T: serde::de::DeserializeOwned {
    serde_json::from_slice(body).map_err(|error| strip_error_headers(invalid_json_error(&error)))
}

/// A typed decode reports an unknown `ReturnConsumedCapacity` as a serde enum
/// error; the operation's own validation text replaces it.
pub(crate) fn parse_json_request_format<T>(
    body: &Bytes,
    explain_capacity_error: impl FnOnce(&Bytes) -> Option<String>,
) -> Result<T, DynamoError>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_slice(body).map_err(|error| {
        let is_capacity_variant = error.classify() == serde_json::error::Category::Data
            && error
                .to_string()
                .contains("expected one of `NONE`, `TOTAL`, `INDEXES`");
        if is_capacity_variant && let Some(message) = explain_capacity_error(body) {
            return with_empty_error_headers(validation_error(message));
        }

        match error.classify() {
            serde_json::error::Category::Syntax | serde_json::error::Category::Eof => {
                invalid_json_error(&error)
            }
            serde_json::error::Category::Data | serde_json::error::Category::Io => {
                with_empty_error_headers(validation_error(format!(
                    "Invalid request format: {error}"
                )))
            }
        }
    })
}

pub(crate) fn try_from_capacity_error<T>(body: &Bytes) -> Option<String>
where T: TryFrom<serde_json::Value, Error = String> {
    let value = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    T::try_from(value).err()
}

/// ReadSequence has no `serde_json::Value` conversion; read only the rejected
/// token instead of decoding the request a second time.
fn read_sequence_capacity_error(body: &Bytes) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Fields<'a> {
        #[serde(borrow, rename = "ReturnConsumedCapacity")]
        return_consumed_capacity: Option<std::borrow::Cow<'a, str>>,
    }
    let value = serde_json::from_slice::<Fields>(body)
        .ok()?
        .return_consumed_capacity?;
    Some(
        storage_types::ReadSequenceValidationError::InvalidReturnConsumedCapacity {
            value: value.into_owned(),
        }
        .to_string(),
    )
}

#[expect(
    clippy::result_large_err,
    reason = "test helpers and legacy route parsers use Axum JSON error tuples"
)]
pub(crate) fn parse_json_value(
    body: &Bytes,
) -> Result<serde_json::Value, (StatusCode, Json<ErrorResponse>)> {
    serde_json::from_slice(body).map_err(|error| strip_error_headers(invalid_json_error(&error)))
}

macro_rules! encode_contract_response {
    (@encode GetItem, $response:ident) => { crate::get_item_response::into_http_response($response) };
    (@encode Query, $response:ident) => { crate::item_page_response::into_http_response($response) };
    (@encode Scan, $response:ident) => { crate::item_page_response::into_http_response($response) };
    (@encode BatchGetItem, $response:ident) => { crate::item_page_response::into_http_response($response) };
    (@encode $action:ident, $response:ident) => { json_response($response) };
    ($(
        $action:ident: $target:literal,
        $remote:ident, $manager:ident, $request:ident, $response:ident,
        $decoder:ident, $metric:literal, $replay:ident, $admission:ident;
    )+) => {
        pub(crate) fn response_to_http(response: ApiResponse) -> AxumResponse {
            match response {
                $(ApiResponse::$action(resp) => encode_contract_response!(@encode $action, resp),)+
                ApiResponse::CreateTable(resp) => json_response(resp),
                ApiResponse::QuerySourcePage(resp) => json_response(resp),
                ApiResponse::UpdateTable(resp) => json_response(resp),
                ApiResponse::GetStreamRecords(resp) => json_response(resp),
                ApiResponse::DescribeSystemStream(resp) => json_response(resp),
                ApiResponse::Raw(value) => json_response(value),
            }
        }

    };
}

storage_types::dynamo_operation_contract!(encode_contract_response);

fn json_response<T>(payload: T) -> AxumResponse
where T: serde::Serialize {
    Json(payload).into_response()
}

#[cold]
#[inline(never)]
fn invalid_json_error(error: &serde_json::Error) -> DynamoError {
    with_empty_error_headers(validation_error(format!("Invalid JSON: {error}")))
}

fn with_empty_error_headers(error: (StatusCode, Json<ErrorResponse>)) -> DynamoError {
    let (status, body) = error;
    DynamoError::new(status, HeaderMap::new(), body)
}

fn strip_error_headers(error: DynamoError) -> (StatusCode, Json<ErrorResponse>) {
    (error.status, *error.body)
}

fn http_api_error_to_dynamo_error(error: HttpApiError) -> DynamoError {
    let headers = http_api_error_headers(&error);
    let (status, body) = <(StatusCode, Json<ErrorResponse>)>::from(error);
    DynamoError::new(status, headers, body)
}
