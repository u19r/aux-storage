//! CreateTable public errors from the authoritative DynamoDB fixture suite.
//!
//! The fixture snapshot is from ../dynamo-conformance at
//! 2158288d7883de4be6c17da00226d8398faa723a.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::{Value, json};
use storage_observability_test_support::observation::observe;
use storage_types::{
    CreateTableRequest, DescribeTableRequest, GetItemRequest, ListTablesRequest, PutItemRequest,
    QueryRequest, TableName,
};

use super::test_support::{ConformanceFixtures, TestStore, assert_conformance_body};

static FIXTURES: ConformanceFixtures = ConformanceFixtures::new();

async fn assert_create_table_case(store: &TestStore, case: &Value) {
    assert_eq!(case["operation"], "CreateTable");
    let source = case["source"].as_str().expect("fixture source");
    let table = TableName::new(case["request"]["TableName"].as_str().expect("table name"));
    let duplicate = source == "400/duplicate_table_name.json";
    let before = if duplicate {
        store
            .create_conformance_table("basic_pk_sk", table.clone())
            .await;
        let described = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .expect("describe existing table");
        Some(serde_json::to_value(described).expect("serialize existing table"))
    } else {
        None
    };

    let parsed = observe(async { CreateTableRequest::try_from(case["request"].clone()) }).await;
    parsed.assert_no_warning_or_error();
    parsed.assert_database_calls_exact(&[]);
    let (status, body) = match parsed.result {
        Err(message) => (
            400,
            json!({
                "__type": "com.amazon.coral.validate#ValidationException",
                "message": message,
            }),
        ),
        Ok(request) => {
            let observed = observe(store.operations.create_table(request)).await;
            observed.assert_no_warning_or_error();
            let error = observed.result.expect_err("CreateTable fixture must fail");
            let (status, axum::Json(body)): (_, axum::Json<http_error::ErrorResponse>) =
                http_error::HttpApiError::from(error).into();
            (
                status.as_u16(),
                serde_json::to_value(body).expect("serialize CreateTable error"),
            )
        }
    };
    assert_eq!(status, case["expected"]["status"].as_u64().unwrap() as u16);
    assert_conformance_body(&body, &case["expected"]["body"], source);

    let listed = store
        .operations
        .list_tables(ListTablesRequest {
            exclusive_start_table_name: None,
            limit: None,
        })
        .await
        .expect("list tables after rejected CreateTable");
    assert_eq!(
        listed.table_names,
        if duplicate {
            vec![table.clone()]
        } else {
            vec![]
        }
    );
    if let Some(before) = before {
        let after = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .expect("describe existing table after rejection");
        assert_conformance_body(
            &serde_json::to_value(after).expect("serialize unchanged table"),
            &before,
            source,
        );
    }
    if case["assert_missing_describe"] == true {
        let error = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .expect_err("refused create must leave no describable table");
        let (_, axum::Json(error)): (_, axum::Json<http_error::ErrorResponse>) =
            http_error::HttpApiError::from(error).into();
        assert_eq!(
            error.error_type.rsplit('#').next(),
            Some("ResourceNotFoundException")
        );
        assert_eq!(
            error.message,
            format!("Requested resource not found: Table: {table} not found")
        );
    }
    if let Some(control) = case.get("control_request") {
        let table = TableName::new(control["TableName"].as_str().unwrap());
        store
            .operations
            .create_table(CreateTableRequest::try_from(control.clone()).unwrap())
            .await
            .expect("valid GSI control must be accepted");
        let described = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .expect("describe accepted GSI control");
        let described = serde_json::to_value(described).unwrap();
        assert_eq!(described["Table"]["TableStatus"], "ACTIVE");
        assert_eq!(described["Table"]["KeySchema"], control["KeySchema"]);
        let listed = store
            .operations
            .list_tables(ListTablesRequest {
                exclusive_start_table_name: None,
                limit: None,
            })
            .await
            .expect("accepted control appears in table inventory");
        assert!(listed.table_names.contains(&table));
        if let Some(indexes) = control.get("GlobalSecondaryIndexes") {
            assert_eq!(
                described["Table"]["GlobalSecondaryIndexes"]
                    .as_array()
                    .unwrap()
                    .len(),
                indexes.as_array().unwrap().len()
            );
            assert_eq!(
                described["Table"]["GlobalSecondaryIndexes"][0]["IndexName"],
                indexes[0]["IndexName"]
            );
            assert_eq!(
                described["Table"]["GlobalSecondaryIndexes"][0]["KeySchema"],
                indexes[0]["KeySchema"]
            );
            assert_eq!(
                described["Table"]["GlobalSecondaryIndexes"][0]["Projection"],
                indexes[0]["Projection"]
            );
        }
        if control.get("LocalSecondaryIndexes").is_some() {
            assert!(
                described["Table"].get("LocalSecondaryIndexes").is_none(),
                "accepted LSI declarations validate shape without creating indexes"
            );
        }
        if let Some(items) = case.get("control_items").and_then(Value::as_array) {
            for item in items {
                store
                    .operations
                    .put_item(
                        PutItemRequest::try_from(json!({
                            "TableName": control["TableName"], "Item": item
                        }))
                        .unwrap(),
                    )
                    .await
                    .expect("write accepted creation control");
                let key: serde_json::Map<String, Value> = control["KeySchema"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|key| {
                        let name = key["AttributeName"].as_str().unwrap();
                        (name.to_owned(), item[name].clone())
                    })
                    .collect();
                let read = store
                    .operations
                    .get_item(
                        GetItemRequest::try_from(json!({
                            "TableName": control["TableName"], "Key": key, "ConsistentRead": true
                        }))
                        .unwrap(),
                    )
                    .await
                    .expect("read accepted creation control");
                assert_eq!(serde_json::to_value(read).unwrap()["Item"], *item);
            }
        }
        if let Some(request) = case.get("control_query") {
            let response = store
                .operations
                .query(QueryRequest::try_from(request.clone()).unwrap())
                .await
                .expect("query accepted creation control");
            assert_eq!(
                serde_json::to_value(response).unwrap()["Items"],
                case["control_query_items"]
            );
        }
    }
}

macro_rules! create_table_case {
    ($name:ident, $source:literal) => {
        #[tokio::test]
        async fn $name() {
            let case = FIXTURES.case(
                include_str!("../fixtures/create_table_cases.jsonl"),
                $source,
            );
            let store = TestStore::new().await;
            let outcome = AssertUnwindSafe(assert_create_table_case(&store, &case))
                .catch_unwind()
                .await;
            store.finish().await;
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
        }
    };
}

// Validation rule: table names must contain at least three characters.
create_table_case!(
    given_short_name_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "400/table_name_too_short.json"
);

// Validation rule: table names reject characters outside the AWS character
// class.
create_table_case!(
    given_slash_in_name_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "400/table_name_invalid_character.json"
);

// Negative rule: an existing table rejects a second create without replacing
// its description.
create_table_case!(
    given_existing_name_when_create_table_runs_then_exact_error_and_original_table_match_aws,
    "400/duplicate_table_name.json"
);

// Validation rule from Cucumber "Attempt to create a table with invalid table
// name": an empty name fails before any catalog access.
create_table_case!(
    given_empty_table_name_when_create_table_runs_then_exact_validation_and_no_table,
    "local/empty_table_name.json"
);

// AWS behavioural suite
// AWS behavioural:
// check_create_table_gsi_key_not_in_attribute_definitions_rejected.py
create_table_case!(
    given_gsi_key_not_in_attribute_definitions_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_gsi_key_not_in_attribute_definitions_rejected.json"
);
// AWS behavioural: check_create_table_invalid_key_schema_fails.py
create_table_case!(
    given_range_key_without_definition_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_invalid_key_schema_fails.json"
);
// AWS behavioural:
// check_create_table_keys_only_gsi_with_non_key_attributes_rejected.py
create_table_case!(
    given_keys_only_gsi_with_non_key_attributes_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_keys_only_gsi_with_non_key_attributes_rejected.json"
);
// AWS behavioural: check_create_table_rejects_invalid_table_class_value.py
// Cost-class response metadata is excluded; typed input and absence remain
// supported.
create_table_case!(
    given_invalid_table_class_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_rejects_invalid_table_class_value.json"
);
// AWS behavioural: check_create_table_attribute_name_over_255_chars_rejected.py
create_table_case!(
    given_key_attribute_names_at_255_and_256_characters_when_tables_are_created_then_boundary_and_absence_match_aws,
    "local/aws-behav/check_create_table_attribute_name_over_255_chars_rejected.json"
);
// The accepted service contract validates LSI declarations but does not create
// LSIs. AWS behavioural:
// check_create_table_lsi_hash_key_differs_from_table_hash_key_rejected.py
create_table_case!(
    given_lsi_hash_different_from_table_when_created_then_exact_shape_error_and_absence_match_aws,
    "local/aws-behav/check_create_table_lsi_hash_key_differs_from_table_hash_key_rejected.json"
);
// AWS behavioural:
// check_create_table_lsi_sort_key_not_in_attribute_definitions_rejected.py
create_table_case!(
    given_lsi_sort_key_without_definition_when_created_then_exact_shape_error_and_absence_match_aws,
    "local/aws-behav/check_create_table_lsi_sort_key_not_in_attribute_definitions_rejected.json"
);
// AWS behavioural: check_create_table_lsi_without_range_key.py
create_table_case!(
    given_lsi_without_base_table_sort_key_when_created_then_exact_shape_error_and_absence_match_aws,
    "local/aws-behav/check_create_table_lsi_without_range_key.json"
);
// AWS behavioural:
// check_create_table_with_six_local_secondary_indexes_rejected.py
create_table_case!(
    given_five_and_six_lsi_declarations_when_created_then_shape_limit_and_absence_match_aws,
    "local/aws-behav/check_create_table_with_six_local_secondary_indexes_rejected.json"
);
// AWS behavioural: check_create_table_key_type_outside_enum_rejected.py
create_table_case!(given_lowercase_hash_key_type_when_created_then_exact_enum_error_absence_and_item_control_match_aws,
    "local/aws-behav/check_create_table_key_type_outside_enum_rejected.json");
// AWS behavioural: check_create_table_gsi_key_type_outside_enum_rejected.py
create_table_case!(
    given_unknown_gsi_key_type_when_created_then_exact_enum_error_and_ordered_control_match_aws,
    "local/aws-behav/check_create_table_gsi_key_type_outside_enum_rejected.json"
);
// AWS behavioural: check_create_table_lsi_key_type_outside_enum_rejected.py
create_table_case!(
    given_unknown_lsi_key_type_when_created_then_exact_enum_error_and_absence_match_aws,
    "local/aws-behav/check_create_table_lsi_key_type_outside_enum_rejected.json"
);
// AWS behavioural:
// check_create_table_lsi_projection_type_outside_enum_rejected.py
create_table_case!(
    given_unknown_lsi_projection_type_when_created_then_exact_enum_error_and_absence_match_aws,
    "local/aws-behav/check_create_table_lsi_projection_type_outside_enum_rejected.json"
);
// AWS behavioural: check_create_table_read_capacity_below_one_rejected.py
create_table_case!(given_zero_and_one_read_capacity_members_when_created_then_model_minimum_and_strong_read_control_match,
    "local/aws-behav/check_create_table_read_capacity_below_one_rejected.json");
// AWS behavioural:
// check_create_table_throughput_validation_precedes_keyschema_validation.py
create_table_case!(given_empty_definitions_with_duplicate_hash_keys_when_created_then_key_schema_error_and_absence_match,
    "local/aws-behav/check_create_table_throughput_validation_precedes_keyschema_validation.json#supported_key_schema");
// AWS behavioural: check_create_table_rejects_malformed_requests.py
create_table_case!(
    given_lsi_include_without_projected_attributes_when_created_then_exact_error_and_absence_match,
    "local/aws-behav/check_create_table_rejects_malformed_requests.json#\
     lsi_include_without_non_key_attributes"
);
// AWS behavioural: check_create_table_rejects_malformed_requests.py
create_table_case!(
    given_gsi_include_without_non_key_attributes_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_rejects_malformed_requests.json#gsi_include_without_non_key_attributes"
);
// AWS behavioural: check_create_table_rejects_malformed_requests.py
create_table_case!(
    given_same_attribute_as_hash_and_range_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_rejects_malformed_requests.json#same_attribute_as_hash_and_range"
);
// AWS behavioural: check_create_table_rejects_malformed_requests.py
create_table_case!(
    given_stream_disabled_with_view_type_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_rejects_malformed_requests.json#stream_disabled_with_view_type"
);
// AWS behavioural: check_create_table_unused_attribute_definitions.py
create_table_case!(
    given_unused_attribute_definition_when_create_table_runs_then_exact_validation_and_no_table_match_aws,
    "local/aws-behav/check_create_table_unused_attribute_definitions.json"
);
// AWS behavioural: check_gsi_key_attribute_must_be_scalar.py
create_table_case!(
    given_gsi_key_typed_list_when_create_table_runs_then_enum_validation_error_match_aws,
    "local/aws-behav/check_gsi_key_attribute_must_be_scalar.json"
);
// AWS behavioural:
// check_index_projection_attribute_budget_counts_a_name_once_per_index.py
create_table_case!(
    given_six_indexes_projecting_same_twenty_names_when_create_table_runs_then_projection_budget_error_match_aws,
    "local/aws-behav/check_index_projection_attribute_budget_counts_a_name_once_per_index.json"
);

// AWS behavioural: check_create_table_sse_type_outside_enum_rejected.py
create_table_case!(
    given_lowercase_sse_type_when_created_then_enum_error_and_ordinary_control_match,
    "local/aws-behav/check_create_table_sse_type_outside_enum_rejected.json"
);

// AWS behavioural:
// check_create_table_gsi_key_schema_hash_after_range_rejected.py
create_table_case!(
    given_hash_after_range_in_gsi_when_created_then_exact_error_and_ordered_schema_control_match,
    "local/aws-behav/check_create_table_gsi_key_schema_hash_after_range_rejected.json"
);

// AWS behavioural:
// check_create_table_gsi_include_over_twenty_non_key_attributes_rejected.py
create_table_case!(
    given_twenty_and_twenty_one_include_fields_when_created_then_projection_and_exact_error_match,
    "local/aws-behav/check_create_table_gsi_include_over_twenty_non_key_attributes_rejected.json"
);

// AWS behavioural:
// check_vvd_key_schema_attribute_without_definition_rejected.py
create_table_case!(given_equal_definition_count_with_missing_base_key_when_created_then_exact_names_error_and_control_match,
    "local/aws-behav/check_vvd_key_schema_attribute_without_definition_rejected.json");

// AWS behavioural: check_vvd_second_hash_key_element_rejected.py
create_table_case!(
    given_second_hash_base_key_when_created_then_exact_error_absence_and_range_control_match,
    "local/aws-behav/check_vvd_second_hash_key_element_rejected.json"
);

// Native characterization: reorder the same two definitions; no extra AWS
// capture.
create_table_case!(
    given_permuted_base_definitions_when_a_key_is_missing_then_diagnostic_names_the_mismatch_first,
    "local/base_missing_definition_permuted.json"
);
