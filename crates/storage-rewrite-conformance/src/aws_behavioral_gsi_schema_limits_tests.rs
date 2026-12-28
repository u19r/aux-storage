//! Structural GSI request limits from the pinned AWS behavioral scripts.
//! Capacity accounting and successful throughput metadata are outside this
//! port.
use serde_json::{Value, json};

use crate::{
    aws_behavioral_index_estate_tests::index_page,
    aws_behavioral_item_a_tests::{assert_ok, assert_validation, call, get, put},
    aws_behavioral_table_tests::with_store,
    test_support::{TestStore, unique_table_name},
};

fn index(name: &str) -> Value {
    json!({"IndexName":name,"KeySchema":[{"AttributeName":"region","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"},"ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}})
}
fn table_request(name: &str) -> Value {
    json!({"TableName":name,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}})
}
async fn describe(store: &TestStore, table: &str) -> Value {
    assert_ok(call(store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone()
}
async fn create_table(store: &TestStore, name: Option<&str>) -> String {
    let table = unique_table_name().as_ref().to_owned();
    let mut request = table_request(&table);
    if let Some(name) = name {
        request["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"AttributeName":"region","AttributeType":"S"}));
        request["GlobalSecondaryIndexes"] = json!([index(name)]);
    }
    assert_ok(call(store, "CreateTable", request).await);
    table
}
fn update_create(table: &str, name: &str) -> Value {
    json!({"TableName":table,"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"region","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":index(name)}]})
}
fn minimum_message(path: &str) -> String {
    format!(
        "1 validation error detected: Value '0' at '{path}' failed to satisfy constraint: Member \
         must have value greater than or equal to 1"
    )
}
fn name_message(name: &str, action: &str) -> String {
    let bound = if name.len() < 3 {
        "greater than or equal to 3"
    } else {
        "less than or equal to 255"
    };
    format!(
        "1 validation error detected: Value '{name}' at \
         'globalSecondaryIndexUpdates.1.member.{action}.indexName' failed to satisfy constraint: \
         Member must have length {bound}"
    )
}

/// check_create_table_gsi_read_capacity_zero_rejected.py; throughput echo
/// excluded.
#[tokio::test]
async fn given_gsi_create_when_read_capacity_is_zero_then_no_table_is_created() {
    with_store(|store| {
        Box::pin(async move {
            let accepted = create_table(store, Some("by-region")).await;
            let description = describe(store, &accepted).await;
            assert_eq!(description["TableStatus"], "ACTIVE");
            assert_eq!(
                description["GlobalSecondaryIndexes"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
            assert_eq!(
                description["GlobalSecondaryIndexes"][0]["IndexName"],
                "by-region"
            );
            assert_eq!(
                description["GlobalSecondaryIndexes"][0]["IndexStatus"],
                "ACTIVE"
            );
            let refused = unique_table_name().as_ref().to_owned();
            let mut request = table_request(&refused);
            request["AttributeDefinitions"]
                .as_array_mut()
                .unwrap()
                .push(json!({"AttributeName":"region","AttributeType":"S"}));
            request["GlobalSecondaryIndexes"] = json!([index("by-region")]);
            request["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]["ReadCapacityUnits"] =
                json!(0);
            assert_validation(
                &call(store, "CreateTable", request).await,
                &minimum_message(
                    "globalSecondaryIndexes.1.member.provisionedThroughput.readCapacityUnits",
                ),
            );
            let absent = call(store, "DescribeTable", json!({"TableName":refused})).await;
            assert_eq!(absent.0, 400);
            assert_eq!(
                absent.1["__type"],
                "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
            );
            assert_eq!(
                absent.1["message"],
                format!("Requested resource not found: Table: {refused} not found")
            );
        })
    })
    .await;
}

/// check_update_table_gsi_create_zero_write_capacity_rejected.py; throughput
/// echo excluded.
#[tokio::test]
async fn given_online_gsi_create_when_write_capacity_is_zero_then_schema_is_unchanged_and_valid_create_and_delete_succeed()
 {
    with_store(|store|Box::pin(async move {
        let table=create_table(store,None).await;
        let before=describe(store,&table).await;
        let mut request=update_create(&table,"by-region");
        request["GlobalSecondaryIndexUpdates"][0]["Create"]["ProvisionedThroughput"]["WriteCapacityUnits"]=json!(0);
        assert_validation(&call(store,"UpdateTable",request).await,&minimum_message("globalSecondaryIndexUpdates.1.member.create.provisionedThroughput.writeCapacityUnits"));
        let after=describe(store,&table).await;
        assert_eq!(after["TableStatus"],"ACTIVE");
        assert!(after.get("GlobalSecondaryIndexes").is_none());
        assert_eq!(after["AttributeDefinitions"],before["AttributeDefinitions"]);
        assert_ok(call(store,"UpdateTable",update_create(&table,"by-region")).await);
        crate::gsi_lifecycle_tests::finish_backfill(store,8).await.unwrap();
        let created=describe(store,&table).await;
        assert_eq!(created["GlobalSecondaryIndexes"].as_array().unwrap().len(),1);
        assert_eq!(created["GlobalSecondaryIndexes"][0]["IndexName"],"by-region");
        assert_eq!(created["GlobalSecondaryIndexes"][0]["KeySchema"],index("by-region")["KeySchema"]);
        assert_ok(call(store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"by-region"}}]})).await);
        assert!(describe(store,&table).await.get("GlobalSecondaryIndexes").is_none());
    })).await;
}

/// check_update_table_gsi_read_capacity_below_one_rejected.py;
/// check_gsi_write_capacity_update_below_one_rejected.py; throughput values
/// excluded.
#[tokio::test]
async fn given_existing_gsi_when_capacity_update_is_zero_then_error_preserves_schema_and_positive_update_succeeds()
 {
    with_store(|store|Box::pin(async move {
        let table=create_table(store,Some("by-region")).await;
        let before=describe(store,&table).await;
        assert_eq!(before["GlobalSecondaryIndexes"].as_array().unwrap().len(),1);
        assert_eq!(before["GlobalSecondaryIndexes"][0]["IndexName"],"by-region");
        for (member,label) in [("ReadCapacityUnits","readCapacityUnits"),("WriteCapacityUnits","writeCapacityUnits")] {
            let mut request=json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"by-region","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}}]});
            request["GlobalSecondaryIndexUpdates"][0]["Update"]["ProvisionedThroughput"][member]=json!(0);
            assert_validation(&call(store,"UpdateTable",request).await,&minimum_message(&format!("globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.{label}")));
            let after=describe(store,&table).await;
            assert_eq!(after["GlobalSecondaryIndexes"],before["GlobalSecondaryIndexes"]);
            assert_eq!(after["AttributeDefinitions"],before["AttributeDefinitions"]);
            assert_eq!(after["TableStatus"],"ACTIVE");
            assert_ok(call(store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"by-region","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}}]})).await);
        }
    })).await;
}

/// check_update_table_new_gsi_name_length_bounds_rejected.py.
#[tokio::test]
async fn given_populated_table_when_new_gsi_name_is_outside_bounds_then_no_index_is_added_and_255_character_index_backfills()
 {
    with_store(|store|Box::pin(async move {
        let table=create_table(store,None).await;
        let item=json!({"pk":{"S":"box-1"},"region":{"S":"top"}});
        assert_ok(put(store,&table,item.clone()).await);
        let before=describe(store,&table).await;
        for name in ["ix".to_owned(),"g".repeat(256)] {
            assert_validation(&call(store,"UpdateTable",update_create(&table,&name)).await,&name_message(&name,"create"));
            let after=describe(store,&table).await;
            assert!(after.get("GlobalSecondaryIndexes").is_none());
            assert_eq!(after["AttributeDefinitions"],before["AttributeDefinitions"]);
            assert_eq!(after["TableStatus"],"ACTIVE");
            assert_eq!(get(store,&table,json!({"pk":{"S":"box-1"}})).await,Some(item.clone()));
        }
        let name="g".repeat(255);
        assert_ok(call(store,"UpdateTable",update_create(&table,&name)).await);
        crate::gsi_lifecycle_tests::finish_backfill(store,8).await.unwrap();
        let final_table=describe(store,&table).await;
        assert_eq!(final_table["GlobalSecondaryIndexes"].as_array().unwrap().len(),1);
        assert_eq!(final_table["GlobalSecondaryIndexes"][0]["IndexName"],name);
        assert_eq!(final_table["GlobalSecondaryIndexes"][0]["IndexStatus"],"ACTIVE");
        assert_eq!(index_page(store,"Query",json!({"TableName":table,"IndexName":name,"KeyConditionExpression":"#r = :r","ExpressionAttributeNames":{"#r":"region"},"ExpressionAttributeValues":{":r":{"S":"top"}}}),1).await["Items"],json!([item]));
    })).await;
}

/// check_update_table_gsi_delete_index_name_length_rejected.py.
#[tokio::test]
async fn given_existing_gsi_when_delete_name_is_outside_bounds_then_index_survives_and_valid_delete_removes_it()
 {
    with_store(|store|Box::pin(async move {
        let table=create_table(store,Some("by-region")).await;
        let before=describe(store,&table).await;
        for name in ["by".to_owned(),"r".repeat(256)] {
            assert_validation(&call(store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":name}}]})).await,&name_message(&name,"delete"));
            let after=describe(store,&table).await;
            assert_eq!(after["GlobalSecondaryIndexes"],before["GlobalSecondaryIndexes"]);
            assert_eq!(after["TableStatus"],"ACTIVE");
        }
        assert_ok(call(store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"by-region"}}]})).await);
        assert!(describe(store,&table).await.get("GlobalSecondaryIndexes").is_none());
        assert_validation(&call(store,"Query",json!({"TableName":table,"IndexName":"by-region","KeyConditionExpression":"#r = :r","ExpressionAttributeNames":{"#r":"region"},"ExpressionAttributeValues":{":r":{"S":"west"}}})).await,"The table does not have the specified index: by-region");
    })).await;
}

/// check_update_table_gsi_update_index_name_over_255_characters_rejected.py;
/// throughput echo excluded.
#[tokio::test]
async fn given_255_character_gsi_when_update_name_is_256_characters_then_schema_survives_and_valid_name_is_accepted()
 {
    with_store(|store|Box::pin(async move {
        let name=format!("ix{}","q".repeat(253));
        assert_eq!(name.len(),255);
        let table=create_table(store,Some(&name)).await;
        let before=describe(store,&table).await;
        let too_long=format!("{name}q");
        for candidate in [&too_long,&name] {
            let reply=call(store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":candidate,"ProvisionedThroughput":{"ReadCapacityUnits":2,"WriteCapacityUnits":2}}}]})).await;
            if candidate==&too_long {
                assert_validation(&reply,&name_message(candidate,"update"));
                let after=describe(store,&table).await;
                assert_eq!(after["GlobalSecondaryIndexes"],before["GlobalSecondaryIndexes"]);
                assert_eq!(after["TableStatus"],"ACTIVE");
            } else { assert_ok(reply); }
        }
    })).await;
}

/// check_update_table_gsi_add_duplicate_attribute_name_in_attribute_definitions_rejected.py.
#[tokio::test]
async fn given_online_gsi_create_when_attribute_name_has_two_types_then_no_index_or_definition_is_written()
 {
    with_store(|store|Box::pin(async move {
        let table=create_table(store,None).await;
        let before=describe(store,&table).await;
        let mut request=update_create(&table,"gsi-main");
        request["AttributeDefinitions"]=json!([{"AttributeName":"region","AttributeType":"S"},{"AttributeName":"region","AttributeType":"N"}]);
        assert_validation(&call(store,"UpdateTable",request).await,"Attribute Name is duplicated: region");
        let after=describe(store,&table).await;
        assert!(after.get("GlobalSecondaryIndexes").is_none());
        assert_eq!(after["AttributeDefinitions"],before["AttributeDefinitions"]);
        assert_eq!(after["TableStatus"],"ACTIVE");
    })).await;
}
