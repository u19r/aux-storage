use std::{sync::LazyLock, time::Instant};

use axum::response::Response as AxumResponse;
use http_error::HttpApiError;
use metrics::{Counter, Histogram};

use crate::{
    constants::{
        DYNAMODB_BODY_READ_STAGE as BODY_READ_STAGE, DYNAMODB_ERROR_STATUS as ERROR_STATUS,
        DYNAMODB_JSON_DECODE_STAGE as JSON_DECODE_STAGE, DYNAMODB_MANAGER_STAGE as MANAGER_STAGE,
        DYNAMODB_OPERATIONS, DYNAMODB_REQUEST_CONVERT_STAGE as REQUEST_CONVERT_STAGE,
        DYNAMODB_RESPONSE_ENCODE_STAGE as RESPONSE_ENCODE_STAGE, DYNAMODB_STAGES,
        DYNAMODB_STATUS_UNKNOWN_OPERATION as UNKNOWN_OPERATION, DYNAMODB_STATUSES,
        DYNAMODB_SUCCESS_STATUS as SUCCESS_STATUS,
        STORAGE_API_DYNAMODB_REQUEST_LATENCY_MICROS_TOTAL_METRIC,
        STORAGE_API_DYNAMODB_REQUEST_LATENCY_MS_METRIC, STORAGE_API_DYNAMODB_REQUESTS_TOTAL_METRIC,
        STORAGE_API_DYNAMODB_STAGE_LATENCY_MS_METRIC, STORAGE_API_DYNAMODB_STAGE_TOTAL_METRIC,
    },
    routes::dynamodb::{DynamoError, response_to_http},
    types::Response as ApiResponse,
};

struct RequestMetricHandles {
    requests_total: Counter,
    latency_micros_total: Counter,
    latency_ms: Histogram,
}

struct StageMetricHandles {
    total: Counter,
    latency_ms: Histogram,
}

static REQUEST_METRICS: LazyLock<Vec<RequestMetricHandles>> = LazyLock::new(|| {
    let mut handles = Vec::with_capacity(DYNAMODB_OPERATIONS.len() * DYNAMODB_STATUSES.len());
    for operation in DYNAMODB_OPERATIONS {
        for status in DYNAMODB_STATUSES {
            handles.push(RequestMetricHandles {
                requests_total: metrics::counter!(
                    STORAGE_API_DYNAMODB_REQUESTS_TOTAL_METRIC.name(),
                    "operation" => *operation,
                    "status" => *status,
                ),
                latency_micros_total: metrics::counter!(
                    STORAGE_API_DYNAMODB_REQUEST_LATENCY_MICROS_TOTAL_METRIC.name(),
                    "operation" => *operation,
                    "status" => *status,
                ),
                latency_ms: metrics::histogram!(
                    STORAGE_API_DYNAMODB_REQUEST_LATENCY_MS_METRIC.name(),
                    "operation" => *operation,
                    "status" => *status,
                ),
            });
        }
    }
    handles
});

static STAGE_METRICS: LazyLock<Vec<StageMetricHandles>> = LazyLock::new(|| {
    let mut handles = Vec::with_capacity(
        DYNAMODB_OPERATIONS.len() * DYNAMODB_STAGES.len() * DYNAMODB_STATUSES.len(),
    );
    for operation in DYNAMODB_OPERATIONS {
        for stage in DYNAMODB_STAGES {
            for status in DYNAMODB_STATUSES {
                handles.push(StageMetricHandles {
                    total: metrics::counter!(
                        STORAGE_API_DYNAMODB_STAGE_TOTAL_METRIC.name(),
                        "operation" => *operation,
                        "stage" => *stage,
                        "status" => *status,
                    ),
                    latency_ms: metrics::histogram!(
                        STORAGE_API_DYNAMODB_STAGE_LATENCY_MS_METRIC.name(),
                        "operation" => *operation,
                        "stage" => *stage,
                        "status" => *status,
                    ),
                });
            }
        }
    }
    handles
});

fn record_dynamodb_stage_duration(
    operation: &'static str,
    stage: &'static str,
    status: &'static str,
    elapsed_ms: f64,
) {
    let handles = stage_metric_handles(operation, stage, status);
    handles.total.increment(1);
    handles.latency_ms.record(elapsed_ms);
}

pub(super) struct DynamoRouteTimer {
    operation: &'static str,
    request_started: Instant,
}

impl DynamoRouteTimer {
    pub(super) fn new(operation: &'static str) -> Self {
        Self {
            operation,
            request_started: Instant::now(),
        }
    }

    pub(super) fn record_request(&self, status: &'static str) {
        record_dynamodb_request(self.operation, status, self.request_started);
    }

    pub(super) fn record_stage(&self, stage: &'static str, status: &'static str, started: Instant) {
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        record_dynamodb_stage_duration(self.operation, stage, status, elapsed_ms);
    }

    pub(super) fn record_already_completed_stage(&self, stage: &'static str, status: &'static str) {
        record_dynamodb_stage_duration(self.operation, stage, status, 0.0);
    }

    pub(super) fn response_to_http(
        &self,
        response: ApiResponse,
    ) -> Result<AxumResponse, DynamoError> {
        let started = Instant::now();
        let response = response_to_http(response);
        self.record_stage(RESPONSE_ENCODE_STAGE, SUCCESS_STATUS, started);
        Ok(response)
    }
}

pub(super) fn status_label_for_manager(result: &Result<ApiResponse, HttpApiError>) -> &'static str {
    if result.is_ok() {
        SUCCESS_STATUS
    } else {
        ERROR_STATUS
    }
}

pub(super) fn status_label_for_parse<T>(result: &Result<T, DynamoError>) -> &'static str {
    if result.is_ok() {
        SUCCESS_STATUS
    } else {
        ERROR_STATUS
    }
}

macro_rules! label_dynamo_operation {
    ($(
        $action:ident: $target:literal,
        $remote:ident, $manager:ident, $request:ident, $response:ident,
        $decoder:ident, $metric:literal, $replay:ident, $admission:ident;
    )+) => {
        pub(super) fn dynamodb_operation_label(target: &str) -> &'static str {
            match target {
                $($target => $metric,)+
                "DynamoDB_20120810.CreateTable" => "create_table",
                    "DynamoDB_20120810.DescribeEndpoints" => "describe_endpoints",
                "DynamoDB_20120810.GetStreamRecords" => "get_stream_records",
                "DynamoDB_20120810.QuerySourcePage" => "query_source_page",
                "DynamoDB_20120810.UpdateContinuousBackups" => "update_continuous_backups",
                "DynamoDB_20120810.UpdateTable" => "update_table",
                _ => UNKNOWN_OPERATION,
            }
        }

    };
}

storage_types::dynamo_operation_contract!(label_dynamo_operation);

fn record_dynamodb_request(operation: &'static str, status: &'static str, started: Instant) {
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let elapsed_micros = (elapsed_ms * 1000.0).max(0.0).round() as u64;
    let handles = request_metric_handles(operation, status);
    handles.requests_total.increment(1);
    handles.latency_micros_total.increment(elapsed_micros);
    handles.latency_ms.record(elapsed_ms);
}

fn request_metric_handles(
    operation: &'static str,
    status: &'static str,
) -> &'static RequestMetricHandles {
    let index = operation_index(operation) * DYNAMODB_STATUSES.len() + status_index(status);
    &REQUEST_METRICS[index]
}

fn stage_metric_handles(
    operation: &'static str,
    stage: &'static str,
    status: &'static str,
) -> &'static StageMetricHandles {
    let index = ((operation_index(operation) * DYNAMODB_STAGES.len()) + stage_index(stage))
        * DYNAMODB_STATUSES.len()
        + status_index(status);
    &STAGE_METRICS[index]
}

fn operation_index(operation: &'static str) -> usize {
    match operation {
        "batch_get_item" => 0,
        "batch_write_item" => 1,
        "create_table" => 2,
        "delete_item" => 3,
        "delete_table" => 4,
        "describe_table" => 5,
        "describe_time_to_live" => 6,
        "get_item" => 7,
        "get_stream_records" => 8,
        "list_tables" => 9,
        "put_item" => 10,
        "query" => 11,
        "scan" => 12,
        "transact_get_items" => 13,
        "transact_write_items" => 14,
        "update_continuous_backups" => 15,
        "update_item" => 16,
        "update_table" => 17,
        "update_time_to_live" => 18,
        _ => 19,
    }
}

fn stage_index(stage: &'static str) -> usize {
    match stage {
        BODY_READ_STAGE => 0,
        JSON_DECODE_STAGE => 1,
        REQUEST_CONVERT_STAGE => 2,
        MANAGER_STAGE => 3,
        RESPONSE_ENCODE_STAGE => 4,
        _ => 3,
    }
}

fn status_index(status: &'static str) -> usize {
    match status {
        SUCCESS_STATUS => 0,
        _ => 1,
    }
}
