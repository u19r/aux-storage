//! Independently runnable Query cases from dynamo-conformance and local rules.
//!
//! The fixture snapshot is from ../dynamo-conformance at
//! 2158288d7883de4be6c17da00226d8398faa723a. Each case retains its source
//! path and compares the complete Dynamo response through the replacement
//! store. Local cases use a `local/` source path.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::{Value, json};
use storage_observability_test_support::observation::observe;
use storage_types::{
    AttributeMap, GetItemRequest, KeyAttributes, PutItemRequest, QueryRequest, TableName,
};

use crate::test_support::{ConformanceFixtures, TestStore, unique_table_name};

static FIXTURES: ConformanceFixtures = ConformanceFixtures::new();

fn fixture(source: &str) -> Value {
    FIXTURES.case(include_str!("../fixtures/query_cases.jsonl"), source)
}

async fn run_case(store: &TestStore, case: &Value) {
    assert_eq!(case["operation"], "Query", "fixture operation");
    // A local case with `"tables": []` runs against no table (missing-table and
    // empty-name rules).
    let table_kind = case["tables"]
        .as_array()
        .unwrap()
        .first()
        .map(|kind| kind.as_str().unwrap());
    let table = TableName::new(case["request"]["TableName"].as_str().unwrap());
    if let Some(kind) = table_kind {
        store.create_conformance_table(kind, table.clone()).await;
    }

    let preconditions = case["preconditions"].as_array().unwrap();
    for precondition in preconditions {
        assert_eq!(
            precondition["operation"], "PutItem",
            "precondition operation"
        );
        let request = PutItemRequest::try_from(precondition["request"].clone()).unwrap();
        store.operations.put_item(request).await.unwrap();
    }

    let parsed = observe(async { QueryRequest::try_from(case["request"].clone()) }).await;
    parsed.assert_no_warning_or_error();
    parsed.assert_database_calls_exact(&[]);
    let (status, body) = match parsed.result {
        Ok(request) => {
            let observed = observe(store.operations.query(request)).await;
            observed.assert_no_warning_or_error();
            let operation = observed.one_span_with("dynamo_operation", &[("operation", "Query")]);
            assert_eq!(
                operation.fields.len(),
                1,
                "Query span must contain only safe context"
            );
            match observed.result {
                Ok(response) => (200, serde_json::to_value(response).unwrap()),
                Err(error) => {
                    let (status, axum::Json(body)): (_, axum::Json<http_error::ErrorResponse>) =
                        http_error::HttpApiError::from(error).into();
                    (status.as_u16(), serde_json::to_value(body).unwrap())
                }
            }
        }
        Err(message) => {
            // The route's request-conversion boundary produces this error
            // shape.
            (
                400,
                json!({
                    "__type": "com.amazon.coral.validate#ValidationException",
                    "message": message
                }),
            )
        }
    };
    let expected_status = case["expected"]["status"].as_u64().unwrap() as u16;
    assert_eq!(
        status, expected_status,
        "{} returned {body}",
        case["source"]
    );
    assert_eq!(
        serde_json::to_string(&body).unwrap(),
        serde_json::to_string(&case["expected"]["body"]).unwrap(),
        "{}",
        case["source"],
    );

    // A Query is read-only, including validation failures and partial pages.
    for precondition in preconditions {
        let item = &precondition["request"]["Item"];
        let mut key = serde_json::Map::new();
        let partition = if table_kind == Some("count_hash_key") {
            "COUNT"
        } else {
            "pk"
        };
        key.insert(partition.to_owned(), item[partition].clone());
        if !matches!(table_kind, Some("count_hash_key" | "basic_pk")) {
            key.insert("sk".to_owned(), item["sk"].clone());
        }
        let read = store
            .operations
            .get_item(GetItemRequest::new(
                table.clone(),
                serde_json::from_value::<KeyAttributes>(Value::Object(key)).unwrap(),
            ))
            .await
            .unwrap();
        let read = serde_json::to_value(read).unwrap();
        let mut expected_item: AttributeMap = serde_json::from_value(item.clone()).unwrap();
        expected_item.normalize_for_write();
        assert_eq!(
            read["Item"],
            serde_json::to_value(expected_item).unwrap(),
            "{} read-only Query changed stored item",
            case["source"],
        );
    }
}

macro_rules! query_case {
    ($name:ident, $source:literal) => {
        #[tokio::test]
        async fn $name() {
            let case = fixture($source);
            let store = TestStore::new().await;
            let outcome = AssertUnwindSafe(run_case(&store, &case))
                .catch_unwind()
                .await;
            store.finish().await;
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
        }
    };
}

// Boundary rule from legacy SQL: a 38 digit numeric key survives both cursor
// directions.
query_case!(
    given_precise_numeric_cursor_when_query_resumes_forward_then_next_item_and_key_are_exact,
    "local/precise_numeric_forward_cursor.json"
);
query_case!(
    given_precise_numeric_cursor_when_query_resumes_reverse_then_next_item_and_key_are_exact,
    "local/precise_numeric_reverse_cursor.json"
);

// Business and format rule from legacy SQL and canary: GSI reads expose
// complete public items.
query_case!(
    given_gsi_rows_when_query_projects_attributes_then_ordered_public_items_are_exact,
    "local/gsi_query_projected_rows.json"
);

// Validation and negative rule: 400/gsi_consistent_read_validation.json.
query_case!(
    given_400_gsi_consistent_read_validation_when_query_runs_then_conformance_response_matches,
    "400/gsi_consistent_read_validation.json"
);

// Boundary rule: field-exclusive_start_key/200.
query_case!(given_field_exclusive_start_key_200_nonexistent_start_key_returns_empty_page_when_query_runs_then_conformance_response_matches, "field-exclusive_start_key/200/nonexistent_start_key_returns_empty_page.json");

// Validation and negative rule: field-exclusive_start_key/400.
query_case!(given_field_exclusive_start_key_400_gsi_missing_base_table_keys_when_query_runs_then_conformance_response_matches, "field-exclusive_start_key/400/gsi_missing_base_table_keys.json");
query_case!(given_field_exclusive_start_key_400_missing_sort_key_when_query_runs_then_conformance_response_matches, "field-exclusive_start_key/400/missing_sort_key.json");
query_case!(given_field_exclusive_start_key_400_wrong_hash_key_type_when_query_runs_then_conformance_response_matches, "field-exclusive_start_key/400/wrong_hash_key_type.json");

// Business and format rule: field-filter_expression/200.
query_case!(given_field_filter_expression_200_parity_filter_and_precedence_inside_or_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_and_precedence_inside_or.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_exists_and_contains_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_exists_and_contains.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_exists_nested_child_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_exists_nested_child.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_exists_pk_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_exists_pk.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_not_exists_absent_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_not_exists_absent.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_not_exists_nested_absent_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_not_exists_nested_absent.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_binary_set_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_binary_set.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_bool_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_bool.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_list_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_list.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_map_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_map.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_null_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_null.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_number_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_number.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_number_set_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_number_set.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_string_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_string.json");
query_case!(given_field_filter_expression_200_parity_filter_attribute_type_string_set_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_attribute_type_string_set.json");
query_case!(given_field_filter_expression_200_parity_filter_begins_with_binary_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_begins_with_binary.json");
query_case!(given_field_filter_expression_200_parity_filter_begins_with_string_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_begins_with_string.json");
query_case!(given_field_filter_expression_200_parity_filter_between_then_and_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_between_then_and.json");
query_case!(given_field_filter_expression_200_parity_filter_bool_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_bool_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_contains_binary_set_exact_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_contains_binary_set_exact.json");
query_case!(given_field_filter_expression_200_parity_filter_contains_list_number_exact_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_contains_list_number_exact.json");
query_case!(given_field_filter_expression_200_parity_filter_contains_list_string_exact_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_contains_list_string_exact.json");
query_case!(given_field_filter_expression_200_parity_filter_contains_number_set_exact_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_contains_number_set_exact.json");
query_case!(given_field_filter_expression_200_parity_filter_contains_string_set_exact_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_contains_string_set_exact.json");
query_case!(given_field_filter_expression_200_parity_filter_contains_string_substring_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_contains_string_substring.json");
query_case!(given_field_filter_expression_200_parity_filter_deep_nested_leaf_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_deep_nested_leaf_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_list_index_map_child_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_list_index_map_child_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_list_index_number_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_list_index_number_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_list_index_string_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_list_index_string_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_nested_map_child_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_nested_map_child_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_not_begins_with_or_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_not_begins_with_or.json");
query_case!(given_field_filter_expression_200_parity_filter_not_false_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_not_false_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_null_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_null_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_number_between_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_number_between.json");
query_case!(given_field_filter_expression_200_parity_filter_number_greater_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_number_greater_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_number_greater_than_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_number_greater_than.json");
query_case!(given_field_filter_expression_200_parity_filter_number_in_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_number_in.json");
query_case!(given_field_filter_expression_200_parity_filter_number_less_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_number_less_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_number_less_than_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_number_less_than.json");
query_case!(given_field_filter_expression_200_parity_filter_parenthesized_or_then_and_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_parenthesized_or_then_and.json");
query_case!(given_field_filter_expression_200_parity_filter_size_binary_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_binary_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_binary_set_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_binary_set_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_list_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_list_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_map_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_map_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_nested_map_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_nested_map_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_number_set_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_number_set_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_string_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_string_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_size_string_set_equal_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_size_string_set_equal.json");
query_case!(given_field_filter_expression_200_parity_filter_string_equality_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_string_equality.json");
query_case!(given_field_filter_expression_200_parity_filter_string_in_when_query_runs_then_conformance_response_matches, "field-filter_expression/200/parity_filter_string_in.json");

// Validation and negative rule: field-filter_expression/400.
query_case!(given_field_filter_expression_400_parity_alpha_list_index_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_alpha_list_index.json");
query_case!(given_field_filter_expression_400_parity_begins_with_no_operands_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_begins_with_no_operands.json");
query_case!(given_field_filter_expression_400_parity_contains_no_operands_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_contains_no_operands.json");
query_case!(given_field_filter_expression_400_parity_contains_one_operand_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_contains_one_operand.json");
query_case!(given_field_filter_expression_400_parity_empty_list_index_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_empty_list_index.json");
query_case!(given_field_filter_expression_400_parity_invalid_expression_attribute_name_key_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_invalid_expression_attribute_name_key.json");
query_case!(given_field_filter_expression_400_parity_invalid_expression_attribute_value_key_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_invalid_expression_attribute_value_key.json");
query_case!(given_field_filter_expression_400_parity_list_raw_reserved_word_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_list_raw_reserved_word.json");
query_case!(given_field_filter_expression_400_parity_missing_expression_attribute_name_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_missing_expression_attribute_name.json");
query_case!(given_field_filter_expression_400_parity_missing_expression_attribute_value_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_missing_expression_attribute_value.json");
query_case!(given_field_filter_expression_400_parity_negative_list_index_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_negative_list_index.json");
query_case!(given_field_filter_expression_400_parity_nested_reserved_word_comment_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_nested_reserved_word_comment.json");
query_case!(given_field_filter_expression_400_parity_reserved_word_comment_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_reserved_word_comment.json");
query_case!(given_field_filter_expression_400_parity_size_without_comparison_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_size_without_comparison.json");
query_case!(given_field_filter_expression_400_parity_unused_expression_attribute_name_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_unused_expression_attribute_name.json");
query_case!(given_field_filter_expression_400_parity_unused_expression_attribute_value_when_query_runs_then_conformance_response_matches, "field-filter_expression/400/parity_unused_expression_attribute_value.json");

// Business and format rule: field-key_condition_expression/200.
query_case!(given_field_key_condition_expression_200_aliased_reserved_word_count_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/aliased_reserved_word_count.json");
query_case!(given_field_key_condition_expression_200_docs_limit_binary_partition_key_1_byte_valid_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/docs_limit_binary_partition_key_1_byte_valid.json");
query_case!(given_field_key_condition_expression_200_docs_limit_binary_partition_key_2048_bytes_valid_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/docs_limit_binary_partition_key_2048_bytes_valid.json");
query_case!(given_field_key_condition_expression_200_docs_limit_binary_sort_key_1024_bytes_valid_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/docs_limit_binary_sort_key_1024_bytes_valid.json");
query_case!(given_field_key_condition_expression_200_docs_limit_number_partition_key_38_digits_valid_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/docs_limit_number_partition_key_38_digits_valid.json");
query_case!(given_field_key_condition_expression_200_docs_limit_number_partition_key_positive_min_exponent_valid_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/docs_limit_number_partition_key_positive_min_exponent_valid.json");
query_case!(given_field_key_condition_expression_200_docs_limit_number_sort_key_38_digits_valid_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/docs_limit_number_sort_key_38_digits_valid.json");
query_case!(given_field_key_condition_expression_200_parity_key_alias_both_begins_with_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_alias_both_begins_with.json");
query_case!(given_field_key_condition_expression_200_parity_key_alias_both_between_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_alias_both_between.json");
query_case!(given_field_key_condition_expression_200_parity_key_alias_pk_eq_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_alias_pk_eq.json");
query_case!(given_field_key_condition_expression_200_parity_key_alias_sk_eq_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_alias_sk_eq.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_absent_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_absent.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_full_first_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_full_first.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_full_last_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_full_last.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_sk_0_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_sk_0.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_sk_00_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_sk_00.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_sk_01_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_sk_01.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_sk_02_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_sk_02.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_sk_dash_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_sk_dash.json");
query_case!(given_field_key_condition_expression_200_parity_key_begins_zz_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_begins_zz.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_after_all_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_after_all.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_all_sk_prefix_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_all_sk_prefix.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_before_all_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_before_all.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_exact_last_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_exact_last.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_first_two_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_first_two.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_last_two_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_last_two.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_middle_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_middle.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_none_gap_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_none_gap.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_single_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_single.json");
query_case!(given_field_key_condition_expression_200_parity_key_between_upper_tail_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_between_upper_tail.json");
query_case!(given_field_key_condition_expression_200_parity_key_eq_1_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_eq_1.json");
query_case!(given_field_key_condition_expression_200_parity_key_eq_2_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_eq_2.json");
query_case!(given_field_key_condition_expression_200_parity_key_eq_3_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_eq_3.json");
query_case!(given_field_key_condition_expression_200_parity_key_eq_4_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_eq_4.json");
query_case!(given_field_key_condition_expression_200_parity_key_eq_5_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_eq_5.json");
query_case!(given_field_key_condition_expression_200_parity_key_extra_spaces_eq_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_extra_spaces_eq.json");
query_case!(given_field_key_condition_expression_200_parity_key_ge_1_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_ge_1.json");
query_case!(given_field_key_condition_expression_200_parity_key_ge_2_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_ge_2.json");
query_case!(given_field_key_condition_expression_200_parity_key_ge_3_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_ge_3.json");
query_case!(given_field_key_condition_expression_200_parity_key_ge_4_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_ge_4.json");
query_case!(given_field_key_condition_expression_200_parity_key_ge_5_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_ge_5.json");
query_case!(given_field_key_condition_expression_200_parity_key_gt_1_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_gt_1.json");
query_case!(given_field_key_condition_expression_200_parity_key_gt_2_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_gt_2.json");
query_case!(given_field_key_condition_expression_200_parity_key_gt_3_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_gt_3.json");
query_case!(given_field_key_condition_expression_200_parity_key_gt_4_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_gt_4.json");
query_case!(given_field_key_condition_expression_200_parity_key_gt_5_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_gt_5.json");
query_case!(given_field_key_condition_expression_200_parity_key_hash_only_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_hash_only.json");
query_case!(given_field_key_condition_expression_200_parity_key_hash_only_alias_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_hash_only_alias.json");
query_case!(given_field_key_condition_expression_200_parity_key_hash_only_extra_spaces_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_hash_only_extra_spaces.json");
query_case!(given_field_key_condition_expression_200_parity_key_hash_only_newline_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_hash_only_newline.json");
query_case!(given_field_key_condition_expression_200_parity_key_hash_only_tabs_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_hash_only_tabs.json");
query_case!(given_field_key_condition_expression_200_parity_key_le_1_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_le_1.json");
query_case!(given_field_key_condition_expression_200_parity_key_le_2_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_le_2.json");
query_case!(given_field_key_condition_expression_200_parity_key_le_3_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_le_3.json");
query_case!(given_field_key_condition_expression_200_parity_key_le_4_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_le_4.json");
query_case!(given_field_key_condition_expression_200_parity_key_le_5_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_le_5.json");
query_case!(given_field_key_condition_expression_200_parity_key_lt_1_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_lt_1.json");
query_case!(given_field_key_condition_expression_200_parity_key_lt_2_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_lt_2.json");
query_case!(given_field_key_condition_expression_200_parity_key_lt_3_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_lt_3.json");
query_case!(given_field_key_condition_expression_200_parity_key_lt_4_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_lt_4.json");
query_case!(given_field_key_condition_expression_200_parity_key_lt_5_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_lt_5.json");
query_case!(given_field_key_condition_expression_200_parity_key_mixed_case_begins_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_mixed_case_begins.json");
query_case!(given_field_key_condition_expression_200_parity_key_newline_between_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_newline_between.json");
query_case!(given_field_key_condition_expression_200_parity_key_tab_begins_with_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_tab_begins_with.json");
query_case!(given_field_key_condition_expression_200_parity_key_uppercase_and_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/200/parity_key_uppercase_and.json");

// Validation and negative rule: field-key_condition_expression/400.
query_case!(given_field_key_condition_expression_400_docs_limit_binary_partition_key_2049_bytes_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_binary_partition_key_2049_bytes_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_binary_partition_key_empty_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_binary_partition_key_empty_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_binary_sort_key_1025_bytes_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_binary_sort_key_1025_bytes_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_binary_sort_key_empty_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_binary_sort_key_empty_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_number_partition_key_39_digits_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_number_partition_key_39_digits_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_number_partition_key_empty_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_number_partition_key_empty_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_number_partition_key_under_min_exponent_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_number_partition_key_under_min_exponent_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_number_sort_key_39_digits_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_number_sort_key_39_digits_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_number_sort_key_empty_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_number_sort_key_empty_rejected.json");
query_case!(given_field_key_condition_expression_400_docs_limit_number_sort_key_under_min_exponent_rejected_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/docs_limit_number_sort_key_under_min_exponent_rejected.json");
query_case!(given_field_key_condition_expression_400_invalid_expression_attribute_value_key_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/invalid_expression_attribute_value_key.json");
query_case!(given_field_key_condition_expression_400_missing_expression_attribute_value_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/missing_expression_attribute_value.json");
query_case!(given_field_key_condition_expression_400_parity_key_begins_empty_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/parity_key_begins_empty.json");
query_case!(given_field_key_condition_expression_400_reserved_word_count_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/reserved_word_count.json");
query_case!(given_field_key_condition_expression_400_trailing_equals_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/trailing_equals.json");
query_case!(given_field_key_condition_expression_400_unused_expression_attribute_value_when_query_runs_then_conformance_response_matches, "field-key_condition_expression/400/unused_expression_attribute_value.json");

// Boundary rule: field-limit/200.
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_001_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-001.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_001_limit_1_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-001_limit_1.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_002_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-002.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_002_limit_1_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-002_limit_1.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_002_limit_2_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-002_limit_2.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_010_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-010.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_010_limit_1_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-010_limit_1.json");
query_case!(given_field_limit_200_parity_limit_exclusive_start_after_sk_020_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_exclusive_start_after_sk-020.json");
query_case!(given_field_limit_200_parity_limit_forward_limit_1_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_forward_limit_1.json");
query_case!(given_field_limit_200_parity_limit_forward_limit_2_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_forward_limit_2.json");
query_case!(given_field_limit_200_parity_limit_forward_limit_3_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_forward_limit_3.json");
query_case!(given_field_limit_200_parity_limit_forward_limit_4_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_forward_limit_4.json");
query_case!(given_field_limit_200_parity_limit_forward_limit_5_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_forward_limit_5.json");
query_case!(given_field_limit_200_parity_limit_forward_limit_6_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_forward_limit_6.json");
query_case!(given_field_limit_200_parity_limit_limit_3_filter_tail_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_limit_3_filter_tail.json");
query_case!(given_field_limit_200_parity_limit_limit_4_filter_g2_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_limit_4_filter_g2.json");
query_case!(given_field_limit_200_parity_limit_reverse_exclusive_start_after_sk_001_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_exclusive_start_after_sk-001.json");
query_case!(given_field_limit_200_parity_limit_reverse_exclusive_start_after_sk_002_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_exclusive_start_after_sk-002.json");
query_case!(given_field_limit_200_parity_limit_reverse_exclusive_start_after_sk_010_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_exclusive_start_after_sk-010.json");
query_case!(given_field_limit_200_parity_limit_reverse_exclusive_start_after_sk_020_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_exclusive_start_after_sk-020.json");
query_case!(given_field_limit_200_parity_limit_reverse_limit_1_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_limit_1.json");
query_case!(given_field_limit_200_parity_limit_reverse_limit_2_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_limit_2.json");
query_case!(given_field_limit_200_parity_limit_reverse_limit_3_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_limit_3.json");
query_case!(given_field_limit_200_parity_limit_reverse_limit_4_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_limit_4.json");
query_case!(given_field_limit_200_parity_limit_reverse_limit_5_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_limit_5.json");
query_case!(given_field_limit_200_parity_limit_reverse_limit_6_when_query_runs_then_conformance_response_matches, "field-limit/200/parity_limit_reverse_limit_6.json");

// Validation and negative rule: field-projection_expression/400.
query_case!(given_field_projection_expression_400_invalid_expression_attribute_name_key_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/invalid_expression_attribute_name_key.json");
query_case!(given_field_projection_expression_400_missing_expression_attribute_name_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/missing_expression_attribute_name.json");
query_case!(given_field_projection_expression_400_parity_alpha_list_index_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_alpha_list_index.json");
query_case!(given_field_projection_expression_400_parity_empty_list_index_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_empty_list_index.json");
query_case!(given_field_projection_expression_400_parity_invalid_expression_attribute_name_key_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_invalid_expression_attribute_name_key.json");
query_case!(given_field_projection_expression_400_parity_list_raw_reserved_word_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_list_raw_reserved_word.json");
query_case!(given_field_projection_expression_400_parity_missing_expression_attribute_name_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_missing_expression_attribute_name.json");
query_case!(given_field_projection_expression_400_parity_negative_list_index_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_negative_list_index.json");
query_case!(given_field_projection_expression_400_parity_nested_reserved_word_comment_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_nested_reserved_word_comment.json");
query_case!(given_field_projection_expression_400_parity_overlapping_parent_and_child_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_overlapping_parent_and_child.json");
query_case!(given_field_projection_expression_400_parity_reserved_word_comment_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_reserved_word_comment.json");
query_case!(given_field_projection_expression_400_parity_unused_expression_attribute_name_when_query_runs_then_conformance_response_matches, "field-projection_expression/400/parity_unused_expression_attribute_name.json");

// Business and format rule: field-select/200.
query_case!(given_field_select_200_parity_select_count_eq_1_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_eq_1.json");
query_case!(given_field_select_200_parity_select_count_eq_2_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_eq_2.json");
query_case!(given_field_select_200_parity_select_count_eq_3_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_eq_3.json");
query_case!(given_field_select_200_parity_select_count_eq_4_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_eq_4.json");
query_case!(given_field_select_200_parity_select_count_eq_5_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_eq_5.json");
query_case!(given_field_select_200_parity_select_count_exclusive_start_sk_001_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_exclusive_start_sk-001.json");
query_case!(given_field_select_200_parity_select_count_exclusive_start_sk_002_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_exclusive_start_sk-002.json");
query_case!(given_field_select_200_parity_select_count_exclusive_start_sk_010_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_exclusive_start_sk-010.json");
query_case!(given_field_select_200_parity_select_count_exclusive_start_sk_020_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_exclusive_start_sk-020.json");
query_case!(given_field_select_200_parity_select_count_exclusive_start_zz_001_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_exclusive_start_zz-001.json");
query_case!(given_field_select_200_parity_select_count_ge_1_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_ge_1.json");
query_case!(given_field_select_200_parity_select_count_ge_2_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_ge_2.json");
query_case!(given_field_select_200_parity_select_count_gt_1_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_gt_1.json");
query_case!(given_field_select_200_parity_select_count_gt_2_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_gt_2.json");
query_case!(given_field_select_200_parity_select_count_hash_only_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_hash_only.json");
query_case!(given_field_select_200_parity_select_count_hash_only_alias_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_hash_only_alias.json");
query_case!(given_field_select_200_parity_select_count_hash_only_extra_spaces_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_hash_only_extra_spaces.json");
query_case!(given_field_select_200_parity_select_count_hash_only_newline_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_hash_only_newline.json");
query_case!(given_field_select_200_parity_select_count_hash_only_tabs_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_hash_only_tabs.json");
query_case!(given_field_select_200_parity_select_count_le_1_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_le_1.json");
query_case!(given_field_select_200_parity_select_count_le_2_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_le_2.json");
query_case!(given_field_select_200_parity_select_count_le_3_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_le_3.json");
query_case!(given_field_select_200_parity_select_count_limit_1_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_limit_1.json");
query_case!(given_field_select_200_parity_select_count_limit_2_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_limit_2.json");
query_case!(given_field_select_200_parity_select_count_limit_3_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_limit_3.json");
query_case!(given_field_select_200_parity_select_count_limit_4_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_limit_4.json");
query_case!(given_field_select_200_parity_select_count_limit_6_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_limit_6.json");
query_case!(given_field_select_200_parity_select_count_lt_1_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_lt_1.json");
query_case!(given_field_select_200_parity_select_count_lt_2_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_lt_2.json");
query_case!(given_field_select_200_parity_select_count_lt_3_when_query_runs_then_conformance_response_matches, "field-select/200/parity_select_count_lt_3.json");

/// Business rule from legacy SQL GSI reads: Query returns the full matching
/// projected items in index-key order through the shared Dynamo operation.
#[tokio::test]
async fn given_gsi_items_when_querying_one_partition_then_full_items_follow_index_order() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = unique_table_name();
        store
            .create_conformance_table("basic_with_gsi", table.clone())
            .await;
        for (pk, sk, gsi_pk, gsi_sk, value) in [
            ("a", "1", "group", "20", "second"),
            ("b", "2", "group", "10", "first"),
            ("c", "3", "other", "10", "outside"),
        ] {
            let request = PutItemRequest::try_from(json!({
                "TableName": table.to_string(),
                "Item": {
                    "pk": {"S": pk},
                    "sk": {"S": sk},
                    "gsi_pk": {"S": gsi_pk},
                    "gsi_sk": {"S": gsi_sk},
                    "value": {"S": value}
                }
            }))
            .unwrap();
            store.operations.put_item(request).await.unwrap();
        }

        let request = QueryRequest::try_from(json!({
            "TableName": table.to_string(),
            "IndexName": "gsi1",
            "KeyConditionExpression": "gsi_pk = :group",
            "ExpressionAttributeValues": {":group": {"S": "group"}}
        }))
        .unwrap();
        let observed = observe(store.operations.query(request)).await;
        observed.assert_no_warning_or_error();
        let response = observed.result.unwrap();
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({
                "Count": 2,
                "ScannedCount": 2,
                "Items": [
                    {"pk": {"S": "b"}, "sk": {"S": "2"}, "gsi_pk": {"S": "group"},
                     "gsi_sk": {"S": "10"}, "value": {"S": "first"}},
                    {"pk": {"S": "a"}, "sk": {"S": "1"}, "gsi_pk": {"S": "group"},
                     "gsi_sk": {"S": "20"}, "value": {"S": "second"}}
                ]
            })
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

/// Validation rule retained from the legacy SQL limit test. The shared Limit
/// error text is pinned by dynamo-conformance's Scan Limit 0 case.
#[tokio::test]
async fn given_zero_limit_when_query_runs_then_aws_limit_error_is_exact() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = unique_table_name();
        store.create_hash_range_table(table.clone(), storage_types::KeyAttributeType::S).await;
        let request = QueryRequest::try_from(json!({
            "TableName": table.to_string(),
            "KeyConditionExpression": "pk = :pk",
            "ExpressionAttributeValues": {":pk": {"S": "one"}},
            "Limit": 0
        }))
        .unwrap();
        let observed = observe(store.operations.query(request)).await;
        observed.assert_no_warning_or_error();
        let error = observed.result.unwrap_err();
        let (status, axum::Json(body)): (_, axum::Json<http_error::ErrorResponse>) =
            http_error::HttpApiError::from(error).into();
        assert_eq!(status.as_u16(), 400);
        assert_eq!(
            serde_json::to_value(body).unwrap(),
            json!({
                "__type": "com.amazon.coral.validate#ValidationException",
                "message": "1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1"
            })
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Negative rule from Cucumber "Query non-existent table": a missing table is
// ResourceNotFound.
query_case!(
    given_missing_table_when_query_runs_then_resource_not_found_is_exact,
    "local/missing_table.json"
);

// Validation rule from Cucumber "Query with empty TableName".
query_case!(
    given_empty_table_name_when_query_runs_then_validation_is_exact,
    "local/empty_table_name.json"
);

// Validation rule from Cucumber "Query without KeyConditionExpression".
query_case!(
    given_missing_key_condition_expression_when_query_runs_then_validation_is_exact,
    "local/missing_key_condition_expression.json"
);

// Validation rule from Cucumber "Query with invalid KeyConditionExpression".
query_case!(
    given_invalid_key_condition_expression_when_query_runs_then_validation_is_exact,
    "local/invalid_key_condition_expression.json"
);

// DDB-PAR-4 (AWS probe P15): a filter on `#a` -> `a.b` reads the top-level
// `a.b`, never the nested member `a` -> `b`.
query_case!(
    given_dotted_alias_filter_when_query_runs_then_top_level_attribute_matches,
    "local/ddb-par-4/dotted_alias_filter_top_query.json"
);
query_case!(
    given_dotted_alias_filter_on_nested_value_when_query_runs_then_item_is_filtered_out,
    "local/ddb-par-4/dotted_alias_filter_nested_query.json"
);
// AWS probe P1.
query_case!(
    given_trailing_and_key_condition_when_query_runs_then_eof_syntax_error,
    "local/ddb-par-1/given_trailing_and_key_condition_when_query_runs_then_eof_syntax_error.json"
);
// AWS probe P4.
query_case!(
    given_empty_key_condition_when_query_runs_then_empty_expression_error,
    "local/ddb-par-1/given_empty_key_condition_when_query_runs_then_empty_expression_error.json"
);
// AWS probe P5.
query_case!(
    given_trailing_whitespace_key_condition_when_query_runs_then_eof_near_keeps_whitespace,
    "local/ddb-par-1/\
     given_trailing_whitespace_key_condition_when_query_runs_then_eof_near_keeps_whitespace.json"
);
// AWS probe P11.
query_case!(
    given_query_filter_when_query_runs_then_mixed_parameters_are_rejected,
    "local/ddb-par-2/given_query_filter_when_query_runs_then_mixed_parameters_are_rejected.json"
);
// AWS probe P11.
query_case!(
    given_key_conditions_and_expression_when_query_runs_then_mixed_parameters_are_rejected,
    "local/ddb-par-2/\
     given_key_conditions_and_expression_when_query_runs_then_mixed_parameters_are_rejected.json"
);
// local text: AWS applies KeyConditions; aux does not implement it.
query_case!(
    given_key_conditions_when_query_runs_then_legacy_parameter_is_rejected,
    "local/ddb-par-2/given_key_conditions_when_query_runs_then_legacy_parameter_is_rejected.json"
);
// AWS probe P11.
query_case!(
    given_conditional_operator_when_query_runs_then_mixed_parameters_are_rejected,
    "local/ddb-par-2/\
     given_conditional_operator_when_query_runs_then_mixed_parameters_are_rejected.json"
);
// AWS probe P17.
query_case!(
    given_nested_hash_equality_when_query_runs_then_nested_attribute_error,
    "local/ddb-par-7/nested_hash_equality.json"
);
// AWS probe P17.
query_case!(
    given_nested_hash_range_condition_when_query_runs_then_nested_attribute_error,
    "local/ddb-par-7/nested_hash_range_greater.json"
);
// AWS probe P17.
query_case!(
    given_nested_non_key_between_when_query_runs_then_nested_attribute_error,
    "local/ddb-par-7/nested_non_key_between.json"
);
// AWS probe P17.
query_case!(
    given_second_non_key_condition_on_hash_only_table_when_query_runs_then_condition_count_error,
    "local/ddb-par-7/second_non_key_condition.json"
);
// AWS probe P17.
query_case!(
    given_nested_gsi_range_condition_when_query_runs_then_nested_attribute_error,
    "local/ddb-par-7/nested_gsi_range.json"
);

// AWS behavioural suite
// AWS behavioural:
// check_ddb_numeric_sort_key_query_orders_at_magnitude_extremes.py
query_case!(
    given_ddb_numeric_sort_key_query_orders_at_magnitude_extremes_forward_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_ddb_numeric_sort_key_query_orders_at_magnitude_extremes.forward.json"
);

// AWS behavioural:
// check_ddb_numeric_sort_key_query_orders_at_magnitude_extremes.py
query_case!(
    given_ddb_numeric_sort_key_query_orders_at_magnitude_extremes_reverse_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_ddb_numeric_sort_key_query_orders_at_magnitude_extremes.reverse.json"
);

// AWS behavioural: check_ddb_query_size_function_rejected_in_key_condition.py
query_case!(
    given_ddb_query_size_function_rejected_in_key_condition_size_in_key_condition_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_ddb_query_size_function_rejected_in_key_condition.size_in_key_condition.json"
);

// AWS behavioural: check_ddb_query_size_function_rejected_in_key_condition.py
query_case!(
    given_ddb_query_size_function_rejected_in_key_condition_size_in_filter_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_ddb_query_size_function_rejected_in_key_condition.size_in_filter_control.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_not_equal_on_n_sort_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.not_equal_on_n_sort_key.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_or_on_n_sort_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.or_on_n_sort_key.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_begins_with_n_operand_on_n_sort_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.begins_with_n_operand_on_n_sort_key.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_greater_than_control_on_n_sort_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.greater_than_control_on_n_sort_key.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_begins_with_n_operand_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_begins_with_n_operand.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_begins_with_bool_operand_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_begins_with_bool_operand.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_less_than_n_operand_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_less_than_n_operand.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_less_than_bool_operand_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_less_than_bool_operand.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_between_n_lower_bound_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_between_n_lower_bound.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_between_bool_lower_bound_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_between_bool_lower_bound.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_begins_with_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_begins_with_control.json"
);

// AWS behavioural: check_key_condition_illegal_sort_key_operator_rejected.py
query_case!(
    given_key_condition_illegal_sort_key_operator_rejected_s_key_between_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_key_condition_illegal_sort_key_operator_rejected.s_key_between_control.json"
);

// AWS behavioural:
// check_projection_update_and_query_filter_expressions_accepted_at_4096_bytes.
// py
query_case!(
    given_projection_update_and_query_filter_expressions_accepted_at_4096_bytes_filter_4096_bytes_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_projection_update_and_query_filter_expressions_accepted_at_4096_bytes.filter_4096_bytes.json"
);

// AWS behavioural:
// check_query_base_table_primary_key_in_filter_expression_rejected.py
query_case!(
    given_query_base_table_primary_key_in_filter_expression_rejected_non_key_filter_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_base_table_primary_key_in_filter_expression_rejected.non_key_filter_control.json"
);

// AWS behavioural:
// check_query_base_table_primary_key_in_filter_expression_rejected.py
query_case!(
    given_query_base_table_primary_key_in_filter_expression_rejected_hash_key_in_filter_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_base_table_primary_key_in_filter_expression_rejected.hash_key_in_filter.json"
);

// AWS behavioural:
// check_query_base_table_primary_key_in_filter_expression_rejected.py
query_case!(
    given_query_base_table_primary_key_in_filter_expression_rejected_range_key_in_filter_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_base_table_primary_key_in_filter_expression_rejected.range_key_in_filter.json"
);

// AWS behavioural:
// check_query_filter_expression_between_reversed_bounds_rejected.py
query_case!(
    given_query_filter_expression_between_reversed_bounds_rejected_ascending_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_between_reversed_bounds_rejected.ascending_control.json"
);

// AWS behavioural:
// check_query_filter_expression_between_reversed_bounds_rejected.py
query_case!(
    given_query_filter_expression_between_reversed_bounds_rejected_reversed_bounds_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_between_reversed_bounds_rejected.reversed_bounds.json"
);

// AWS behavioural:
// check_query_filter_expression_in_operator_with_101_operands_rejected.py
query_case!(
    given_query_filter_expression_in_operator_with_101_operands_rejected_in_101_operands_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_in_operator_with_101_operands_rejected.in_101_operands.json"
);

// AWS behavioural:
// check_query_filter_expression_in_operator_with_101_operands_rejected.py
query_case!(
    given_query_filter_expression_in_operator_with_101_operands_rejected_in_100_operands_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_in_operator_with_101_operands_rejected.in_100_operands.json"
);

// AWS behavioural:
// check_query_filter_expression_redundant_parentheses_rejected.py
query_case!(
    given_query_filter_expression_redundant_parentheses_rejected_double_comparison_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_redundant_parentheses_rejected.double_comparison.json"
);

// AWS behavioural:
// check_query_filter_expression_redundant_parentheses_rejected.py
query_case!(
    given_query_filter_expression_redundant_parentheses_rejected_double_function_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_redundant_parentheses_rejected.double_function.json"
);

// AWS behavioural:
// check_query_filter_expression_redundant_parentheses_rejected.py
query_case!(
    given_query_filter_expression_redundant_parentheses_rejected_single_pair_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_filter_expression_redundant_parentheses_rejected.single_pair_control.json"
);

// AWS behavioural:
// check_query_key_condition_document_path_forms_and_reserved_head_rejected.py
query_case!(
    given_query_key_condition_document_path_forms_and_reserved_head_rejected_sort_key_list_index_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_document_path_forms_and_reserved_head_rejected.sort_key_list_index.json"
);

// AWS behavioural:
// check_query_key_condition_document_path_forms_and_reserved_head_rejected.py
query_case!(
    given_query_key_condition_document_path_forms_and_reserved_head_rejected_sort_key_begins_with_path_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_document_path_forms_and_reserved_head_rejected.sort_key_begins_with_path.json"
);

// AWS behavioural:
// check_query_key_condition_document_path_forms_and_reserved_head_rejected.py
query_case!(
    given_query_key_condition_document_path_forms_and_reserved_head_rejected_value_first_path_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_document_path_forms_and_reserved_head_rejected.value_first_path.json"
);

// AWS behavioural:
// check_query_key_condition_document_path_forms_and_reserved_head_rejected.py
query_case!(
    given_query_key_condition_document_path_forms_and_reserved_head_rejected_reserved_data_head_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_document_path_forms_and_reserved_head_rejected.reserved_data_head.json"
);

// AWS behavioural:
// check_query_key_condition_document_path_forms_and_reserved_head_rejected.py
query_case!(
    given_query_key_condition_document_path_forms_and_reserved_head_rejected_pk_sk_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_document_path_forms_and_reserved_head_rejected.pk_sk_control.json"
);

// AWS behavioural:
// check_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected.
// py
query_case!(
    given_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected_range_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected.range_control.json"
);

// AWS behavioural:
// check_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected.
// py
query_case!(
    given_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected_two_clauses_on_sort_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected.two_clauses_on_sort_key.json"
);

// AWS behavioural:
// check_query_key_condition_ge_negative_n_sort_key_numeric_order.py
query_case!(
    given_query_key_condition_ge_negative_n_sort_key_numeric_order_ge_threshold_forward_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_ge_negative_n_sort_key_numeric_order.ge_threshold_forward.json"
);

// AWS behavioural:
// check_query_key_condition_ge_negative_n_sort_key_numeric_order.py
query_case!(
    given_query_key_condition_ge_negative_n_sort_key_numeric_order_ge_threshold_reverse_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_ge_negative_n_sort_key_numeric_order.ge_threshold_reverse.json"
);

// AWS behavioural:
// check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.
// py
query_case!(
    given_query_key_condition_non_key_missing_partition_begins_with_partition_rejected_non_key_attribute_for_sort_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.non_key_attribute_for_sort_key.json"
);

// AWS behavioural:
// check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.
// py
query_case!(
    given_query_key_condition_non_key_missing_partition_begins_with_partition_rejected_missing_partition_key_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.missing_partition_key.json"
);

// AWS behavioural:
// check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.
// py
query_case!(
    given_query_key_condition_non_key_missing_partition_begins_with_partition_rejected_partition_key_begins_with_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.partition_key_begins_with.json"
);

// AWS behavioural:
// check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.
// py
query_case!(
    given_query_key_condition_non_key_missing_partition_begins_with_partition_rejected_partition_only_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.partition_only_control.json"
);

// AWS behavioural:
// check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.
// py
query_case!(
    given_query_key_condition_non_key_missing_partition_begins_with_partition_rejected_sort_key_begins_with_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_non_key_missing_partition_begins_with_partition_rejected.sort_key_begins_with_control.json"
);

// AWS behavioural:
// check_query_key_condition_syntax_error_and_attribute_type_function_rejected.
// py
query_case!(
    given_query_key_condition_syntax_error_and_attribute_type_function_rejected_stray_equals_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_syntax_error_and_attribute_type_function_rejected.stray_equals.json"
);

// AWS behavioural:
// check_query_key_condition_syntax_error_and_attribute_type_function_rejected.
// py
query_case!(
    given_query_key_condition_syntax_error_and_attribute_type_function_rejected_attribute_type_function_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_syntax_error_and_attribute_type_function_rejected.attribute_type_function.json"
);

// AWS behavioural:
// check_query_key_condition_syntax_error_and_attribute_type_function_rejected.
// py
query_case!(
    given_query_key_condition_syntax_error_and_attribute_type_function_rejected_legal_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_key_condition_syntax_error_and_attribute_type_function_rejected.legal_control.json"
);

// AWS behavioural: check_query_limit_zero_rejected.py
query_case!(
    given_query_limit_zero_rejected_limit_zero_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_limit_zero_rejected.limit_zero.json"
);

// AWS behavioural:
// check_query_nested_non_redundant_parenthesized_key_condition.py
query_case!(
    given_query_nested_non_redundant_parenthesized_key_condition_nested_sort_key_clause_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_nested_non_redundant_parenthesized_key_condition.nested_sort_key_clause.json"
);

// AWS behavioural:
// check_query_nested_non_redundant_parenthesized_key_condition.py
query_case!(
    given_query_nested_non_redundant_parenthesized_key_condition_nested_partition_clause_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_nested_non_redundant_parenthesized_key_condition.nested_partition_clause.json"
);

// AWS behavioural:
// check_query_never_returns_an_empty_page_with_a_last_evaluated_key.py
query_case!(
    given_query_never_returns_an_empty_page_with_a_last_evaluated_key_no_match_empty_page_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_never_returns_an_empty_page_with_a_last_evaluated_key.no_match_empty_page.json"
);

// AWS behavioural: check_query_unbalanced_nested_key_condition_rejected.py
query_case!(
    given_query_unbalanced_nested_key_condition_rejected_balanced_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_unbalanced_nested_key_condition_rejected.balanced_control.json"
);

// AWS behavioural: check_query_unbalanced_nested_key_condition_rejected.py
query_case!(
    given_query_unbalanced_nested_key_condition_rejected_unclosed_inner_paren_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_query_unbalanced_nested_key_condition_rejected.unclosed_inner_paren.json"
);

// AWS behavioural:
// check_scan_and_query_filter_ordering_comparison_on_a_set_attribute_rejected.
// py
query_case!(
    given_scan_and_query_filter_ordering_comparison_on_a_set_attribute_rejected_query_ss_less_than_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_scan_and_query_filter_ordering_comparison_on_a_set_attribute_rejected.query_ss_less_than.json"
);

// AWS behavioural:
// check_select_non_specific_values_reject_projection_expression.py
query_case!(
    given_select_non_specific_values_reject_projection_expression_query_all_attributes_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_select_non_specific_values_reject_projection_expression.query_all_attributes.json"
);

// AWS behavioural:
// check_select_non_specific_values_reject_projection_expression.py
query_case!(
    given_select_non_specific_values_reject_projection_expression_query_count_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_select_non_specific_values_reject_projection_expression.query_count.json"
);

// AWS behavioural:
// check_select_non_specific_values_reject_projection_expression.py
query_case!(
    given_select_non_specific_values_reject_projection_expression_query_all_projected_attributes_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_select_non_specific_values_reject_projection_expression.query_all_projected_attributes.json"
);

// AWS behavioural:
// check_select_non_specific_values_reject_projection_expression.py
query_case!(
    given_select_non_specific_values_reject_projection_expression_query_specific_control_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_select_non_specific_values_reject_projection_expression.query_specific_control.json"
);

// AWS behavioural:
// check_set_arithmetic_grouping_size_utf16_and_add_empty_string_to_set.py
query_case!(
    given_set_arithmetic_grouping_size_utf16_and_add_empty_string_to_set_size_counts_utf16_units_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_set_arithmetic_grouping_size_utf16_and_add_empty_string_to_set.size_counts_utf16_units.json"
);

// AWS behavioural: check_string_sort_key_orders_by_utf8_bytes.py
query_case!(
    given_string_sort_key_orders_by_utf8_bytes_forward_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_string_sort_key_orders_by_utf8_bytes.forward.json"
);

// AWS behavioural: check_string_sort_key_orders_by_utf8_bytes.py
query_case!(
    given_string_sort_key_orders_by_utf8_bytes_reverse_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_string_sort_key_orders_by_utf8_bytes.reverse.json"
);

// AWS behavioural: check_string_sort_key_orders_by_utf8_bytes.py
query_case!(
    given_string_sort_key_orders_by_utf8_bytes_bounded_to_replacement_when_query_runs_then_aws_response_is_exact,
    "local/aws-behav/check_string_sort_key_orders_by_utf8_bytes.bounded_to_replacement.json"
);

macro_rules! query_filter_family {
    ($name:ident, $source:literal, $count:literal) => {
        #[tokio::test]
        async fn $name() {
            let store = TestStore::new().await;
            let result = AssertUnwindSafe(async {
                for n in 1..=$count {
                    let source = format!("aws-query-filters/{}.{n}.json", $source);
                    run_case(&store, &fixture(&source)).await;
                }
            })
            .catch_unwind()
            .await;
            store.finish().await;
            if let Err(panic) = result {
                resume_unwind(panic);
            }
        }
    };
}
query_filter_family!(
    query_filter_source_query_filter_and_binds_tighter_than_or,
    "check_query_filter_and_binds_tighter_than_or",
    3
);
query_filter_family!(
    query_filter_source_query_filter_between_chains_with_and,
    "check_query_filter_between_chains_with_and",
    3
);
query_filter_family!(
    query_filter_source_query_filter_not_begins_with_or_precedence,
    "check_query_filter_not_begins_with_or_precedence",
    3
);
query_filter_family!(
    query_filter_source_query_filter_not_over_missing_attribute_equality,
    "check_query_filter_not_over_missing_attribute_equality",
    2
);
query_filter_family!(
    query_filter_source_query_filter_attribute_exists_and_contains_compound,
    "check_query_filter_attribute_exists_and_contains_compound",
    2
);
query_filter_family!(
    query_filter_source_query_filter_begins_with_binary_attribute,
    "check_query_filter_begins_with_binary_attribute",
    4
);
query_filter_family!(
    query_filter_source_query_filter_begins_with_non_string_binary_operand_rejected,
    "check_query_filter_begins_with_non_string_binary_operand_rejected",
    4
);
query_filter_family!(
    query_filter_source_query_filter_contains_on_list_by_element_type,
    "check_query_filter_contains_on_list_by_element_type",
    2
);
query_filter_family!(
    query_filter_source_query_filter_contains_ns_member_type_strict,
    "check_query_filter_contains_ns_member_type_strict",
    3
);
query_filter_family!(
    query_filter_source_query_filter_contains_empty_string_set_member_matches_the_holder,
    "check_query_filter_contains_empty_string_set_member_matches_the_holder",
    1
);
query_filter_family!(
    query_filter_source_query_filter_expression_null_type_equality,
    "check_query_filter_expression_null_type_equality",
    3
);
query_filter_family!(
    query_filter_source_query_filter_expression_number_comparators_and_in,
    "check_query_filter_expression_number_comparators_and_in",
    4
);
query_filter_family!(
    query_filter_source_query_filter_expression_ordering_comparison_non_orderable_operand_rejected,
    "check_query_filter_expression_ordering_comparison_non_orderable_operand_rejected",
    6
);
query_filter_family!(
    query_filter_source_query_filter_dangling_logical_operator_rejected,
    "check_query_filter_dangling_logical_operator_rejected",
    3
);
query_filter_family!(
    query_filter_source_query_filter_expression_in_operator_empty_list_rejected,
    "check_query_filter_expression_in_operator_empty_list_rejected",
    2
);
query_filter_family!(
    query_filter_source_ddb_query_filter_size_counts_bytes_elements_or_keys_by_attribute_type,
    "check_ddb_query_filter_size_counts_bytes_elements_or_keys_by_attribute_type",
    8
);
query_filter_family!(query_filter_source_ddb_query_filter_size_counts_binary_set_number_set_elements_and_nested_map_keys, "check_ddb_query_filter_size_counts_binary_set_number_set_elements_and_nested_map_keys", 7);

#[tokio::test]
async fn given_gsi_queries_when_filtering_primary_and_index_keys_then_only_the_index_key_filters_are_refused()
 {
    use super::aws_behavioral_item_a_tests::{assert_ok, assert_validation, call, put};
    let store = TestStore::new().await;
    let table = unique_table_name();
    store
        .create_conformance_table("basic_with_gsi", table.clone())
        .await;
    let table = table.as_ref();
    let row = |pk: &str, sk: &str, note: &str, gsk: &str| json!({"pk":{"S":pk},"sk":{"S":sk},"note":{"S":note},"gsi_pk":{"S":"g"},"gsi_sk":{"S":gsk}});
    let rows = [
        row("p1", "skip", "alpha", "01"),
        row("p2", "keep", "beta", "02"),
        row("p3", "pass", "gamma", "03"),
    ];
    for item in &rows[..2] {
        assert_ok(put(&store, table, item.clone()).await);
    }
    let base = json!({"TableName":table,"IndexName":"gsi1","KeyConditionExpression":"gsi_pk = :g","ExpressionAttributeValues":{":g":{"S":"g"}}});
    let visible = assert_ok(call(&store, "Query", base.clone()).await);
    assert_eq!(visible["Items"], json!(&rows[..2]));
    for (expression, value, expected) in [
        ("sk = :v", "keep", &rows[1]),
        ("#f = :v", "alpha", &rows[0]),
    ] {
        let mut request = base.clone();
        request["FilterExpression"] = json!(expression);
        request["ExpressionAttributeValues"][":v"] = json!({"S":value});
        if expression.starts_with('#') {
            request["ExpressionAttributeNames"] = json!({"#f":"note"});
        }
        let result = assert_ok(call(&store, "Query", request).await);
        assert_eq!(result["Items"], json!([expected]));
        assert_eq!(result["Count"], 1);
        assert_eq!(result["ScannedCount"], 2);
    }
    for field in ["gsi_pk", "gsi_sk"] {
        for aliased in [false, true] {
            let mut req = base.clone();
            req["FilterExpression"] = json!(format!("{} = :v", if aliased { "#f" } else { field }));
            if aliased {
                req["ExpressionAttributeNames"] = json!({"#f":field});
            }
            req["ExpressionAttributeValues"][":v"] = rows[0][field].clone();
            assert_validation(
                &call(&store, "Query", req).await,
                &format!(
                    "Filter Expression can only contain non-primary key attributes: Primary key \
                     attribute: {field}"
                ),
            );
        }
    }
    let all = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    let actual = all["Items"].as_array().unwrap();
    assert_eq!(actual.len(), 2);
    assert!(rows[..2].iter().all(|row| actual.contains(row)));
    assert_ok(put(&store, table, rows[2].clone()).await);
    let visible = assert_ok(call(&store, "Query", base.clone()).await);
    assert_eq!(visible["Items"], json!(rows));
    assert_eq!(visible["Count"], 3);
    for (expression, key, index) in [("sk = :v", "keep", 1), ("pk = :v", "p3", 2)] {
        let mut request = base.clone();
        request["FilterExpression"] = json!(expression);
        request["ExpressionAttributeValues"][":v"] = json!({"S":key});
        let result = assert_ok(call(&store, "Query", request).await);
        assert_eq!(result["Items"], json!([rows[index]]));
        assert_eq!(result["Count"], 1);
        assert_eq!(result["ScannedCount"], 3);
    }
    store.finish().await;
}

// Additional AWS range request cases.
query_case!(
    source_query_begins_with,
    "aws-range/check_query_begins_with.json"
);
query_case!(
    source_query_key_condition,
    "aws-range/check_query_key_condition.json"
);
query_case!(
    source_query_scan_index_forward_false,
    "aws-range/check_query_scan_index_forward_false.json"
);
query_case!(
    source_query_negative_limit_rejected_invalid,
    "aws-range/check_query_negative_limit_rejected.invalid.json"
);
query_case!(
    source_query_negative_limit_rejected_control,
    "aws-range/check_query_negative_limit_rejected.control.json"
);
query_case!(
    source_query_key_condition_empty_string_key_value_rejected_pk,
    "aws-range/check_query_key_condition_empty_string_key_value_rejected.pk.json"
);
query_case!(
    source_query_key_condition_empty_string_key_value_rejected_sk,
    "aws-range/check_query_key_condition_empty_string_key_value_rejected.sk.json"
);
query_case!(
    source_query_key_condition_empty_string_key_value_rejected_control,
    "aws-range/check_query_key_condition_empty_string_key_value_rejected.control.json"
);
query_case!(
    source_query_attribute_type_filter_selects_collection_and_null_types_ns,
    "aws-range/check_query_attribute_type_filter_selects_collection_and_null_types.ns.json"
);
query_case!(
    source_query_attribute_type_filter_selects_collection_and_null_types_bs,
    "aws-range/check_query_attribute_type_filter_selects_collection_and_null_types.bs.json"
);
query_case!(
    source_query_attribute_type_filter_selects_collection_and_null_types_l,
    "aws-range/check_query_attribute_type_filter_selects_collection_and_null_types.l.json"
);
query_case!(
    source_query_attribute_type_filter_selects_collection_and_null_types_m,
    "aws-range/check_query_attribute_type_filter_selects_collection_and_null_types.m.json"
);
query_case!(
    source_query_attribute_type_filter_selects_collection_and_null_types_null,
    "aws-range/check_query_attribute_type_filter_selects_collection_and_null_types.null.json"
);
query_case!(
    source_query_attribute_type_filter_selects_collection_and_null_types_ss,
    "aws-range/check_query_attribute_type_filter_selects_collection_and_null_types.ss.json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_eq,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.eq.json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_le,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.le.json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_lt,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.lt.json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_ge,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.ge.json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_gt,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.gt.json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_begins_with,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.begins_with.\
     json"
);
query_case!(
    source_legacy_keyconditions_sort_key_operators_select_and_order_items_between,
    "aws-range/check_legacy_keyconditions_sort_key_operators_select_and_order_items.between.json"
);
query_case!(
    source_legacy_queryfilter_scanfilter_keyconditions_argument_rules_expression_control,
    "aws-range/check_legacy_queryfilter_scanfilter_keyconditions_argument_rules.\
     expression_control.json"
);
query_case!(
    source_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected_mix_1,
    "aws-range/check_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected.mix_1.\
     json"
);
query_case!(
    source_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected_mix_3,
    "aws-range/check_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected.mix_3.\
     json"
);
query_case!(
    source_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected_mix_6,
    "aws-range/check_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected.mix_6.\
     json"
);
query_case!(
    source_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected_mix_7,
    "aws-range/check_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected.mix_7.\
     json"
);
query_case!(
    source_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected_mix_8,
    "aws-range/check_scan_query_legacy_and_expression_mixing_names_every_parameter_rejected.mix_8.\
     json"
);
query_case!(
    source_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected_sort_path,
    "aws-range/check_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected.\
     sort_path.json"
);
query_case!(
    source_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected_partition_path,
    "aws-range/check_query_key_condition_duplicate_sort_key_clause_and_nested_path_rejected.\
     partition_path.json"
);
query_case!(
    source_query_key_condition_syntax_error_and_attribute_type_function_rejected_dangling,
    "aws-range/check_query_key_condition_syntax_error_and_attribute_type_function_rejected.\
     dangling.json"
);
