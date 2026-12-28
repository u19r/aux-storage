use std::collections::HashMap;

use storage_types::{
    AttributeValue, IndexName, KeyAttributes, ReturnValuesOldNewUpdated, TableName,
    TransactUpdateRequest,
};

use super::{QueryIndexInput, UpdateItemInput};

#[test]
fn query_index_input_conversion_preserves_projection_expression() {
    let request = storage_types::QueryTableRequest::from(
        QueryIndexInput::builder()
            .table_name(TableName::new("tenant_data"))
            .index_name(IndexName::new("gsi1"))
            .key_condition_expression("#pk = :pk".to_string())
            .expression_attribute_names(HashMap::from([("#pk".to_string(), "g1p".to_string())]))
            .expression_attribute_values(HashMap::from([(
                ":pk".to_string(),
                AttributeValue::S("tenant#1".to_string()),
            )]))
            .projection_expression("pk, sk, emails".to_string())
            .build(),
    );

    assert_eq!(
        request.projection_expression.as_deref(),
        Some("pk, sk, emails")
    );
}

#[test]
fn given_an_update_that_returns_attributes_when_converted_to_a_transaction_then_it_is_rejected() {
    for return_values in [
        ReturnValuesOldNewUpdated::AllOld,
        ReturnValuesOldNewUpdated::AllNew,
        ReturnValuesOldNewUpdated::UpdatedOld,
        ReturnValuesOldNewUpdated::UpdatedNew,
    ] {
        let input = UpdateItemInput::builder()
            .table_name(TableName::new("items"))
            .key(KeyAttributes::from_iter([
                ("pk".to_string(), AttributeValue::S("pk".to_string())),
                ("sk".to_string(), AttributeValue::S("sk".to_string())),
            ]))
            .update_expression("SET #value = :value")
            .return_values(return_values)
            .build();
        assert!(TransactUpdateRequest::try_from(input).is_err());
    }
}
