//! Public GSI build admission, table deletion and sparse backfill controls.

use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{assert_ok, call},
    aws_behavioral_table_tests::with_store,
    gsi_lifecycle_tests::finish_backfill,
    test_support::{TestStore, unique_table_name},
};

async fn create(store: &TestStore, table: &str) {
    assert_ok(
        call(
            store,
            "CreateTable",
            json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}),
        )
        .await,
    );
}
async fn add_index(store: &TestStore, table: &str, key: &str, projection: &str) -> Value {
    assert_ok(call(store,"UpdateTable",json!({"TableName":table,
        "AttributeDefinitions":[{"AttributeName":key,"AttributeType":"S"}],
        "GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"late-gsi",
            "KeySchema":[{"AttributeName":key,"KeyType":"HASH"}],"Projection":{"ProjectionType":projection}}}]})).await)
}
async fn describe(store: &TestStore, table: &str) -> Value {
    assert_ok(call(store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone()
}
fn error(actual: (u16, Value), kind: &str, message: &str) {
    assert_eq!(actual, (400, json!({"__type":kind,"message":message})));
}

/// check_gsi_still_creating_refuses_query_and_scan.py
#[tokio::test]
async fn given_fifty_seeded_rows_when_index_is_creating_then_reads_refuse_until_all_rows_are_backfilled()
 {
    with_store(|store| Box::pin(async move {
        let table=unique_table_name().to_string();create(store,&table).await;
        for offset in [0,25] {
            let rows:Vec<_>=(offset..offset+25).map(|i|json!({"PutRequest":{"Item":{"pk":{"S":format!("k{i:03}")},"g":{"S":"G"}}}})).collect();
            assert_eq!(assert_ok(call(store,"BatchWriteItem",json!({"RequestItems":{&table:rows}})).await)["UnprocessedItems"],json!({}));
        }
        add_index(store,&table,"g","KEYS_ONLY").await;
        assert_eq!(describe(store,&table).await["GlobalSecondaryIndexes"][0]["IndexStatus"],"CREATING");
        let query=json!({"TableName":table,"IndexName":"late-gsi","KeyConditionExpression":"g = :g",
            "ExpressionAttributeValues":{":g":{"S":"G"}},"Select":"COUNT"});
        for (op,request) in [("Query",query.clone()),("Scan",json!({"TableName":table,"IndexName":"late-gsi","Select":"COUNT"}))] {
            error(call(store,op,request).await,"com.amazon.coral.validate#ValidationException","The table does not have the specified index: late-gsi");
        }
        finish_backfill(store,100).await.unwrap();
        assert_eq!(describe(store,&table).await["GlobalSecondaryIndexes"][0]["IndexStatus"],"ACTIVE");
        assert_eq!(assert_ok(call(store,"Query",query).await)["Count"],50);
    })).await;
}

/// check_gsi_creating_blocks_delete_table.py
#[tokio::test]
async fn given_creating_index_when_table_delete_is_refused_then_table_survives_and_delete_succeeds_after_backfill()
 {
    with_store(|store| {
        Box::pin(async move {
            let table = unique_table_name().to_string();
            create(store, &table).await;
            let item = json!({"pk":{"S":"a"},"gsi_pk":{"S":"grp"}});
            assert_ok(call(store, "PutItem", json!({"TableName":table,"Item":item})).await);
            add_index(store, &table, "gsi_pk", "ALL").await;
            assert_eq!(
                describe(store, &table).await["GlobalSecondaryIndexes"][0]["IndexStatus"],
                "CREATING"
            );
            error(
                call(store, "DeleteTable", json!({"TableName":table})).await,
                "com.amazonaws.dynamodb.v20120810#ResourceInUseException",
                "Attempt to change a resource which is still in use: Cannot delete table while \
                 indexes are being created, updated, or deleted.",
            );
            assert_eq!(describe(store, &table).await["TableName"], table);
            assert_eq!(
                assert_ok(
                    call(
                        store,
                        "GetItem",
                        json!({"TableName":table,"Key":{"pk":{"S":"a"}},"ConsistentRead":true})
                    )
                    .await
                )["Item"],
                item
            );
            finish_backfill(store, 100).await.unwrap();
            assert_ok(call(store, "DeleteTable", json!({"TableName":table})).await);
            error(
                call(store, "DescribeTable", json!({"TableName":table})).await,
                "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException",
                &format!("Requested resource not found: Table: {table} not found"),
            );
        })
    })
    .await;
}

/// check_gsi_add_and_remove_online.py; retained attribute definitions after
/// deletion are qualified separately against the captured immediate-delete
/// response.
#[tokio::test]
async fn given_dense_and_sparse_rows_when_index_is_added_and_removed_then_metadata_reads_and_missing_index_errors_match()
 {
    with_store(|store| Box::pin(async move {
        let table=unique_table_name().to_string();create(store,&table).await;
        for item in [json!({"pk":{"S":"a"},"gsi_pk":{"S":"grp"}}),json!({"pk":{"S":"b"}})] {
            assert_ok(call(store,"PutItem",json!({"TableName":table,"Item":item})).await);
        }
        add_index(store,&table,"gsi_pk","ALL").await;
        let building=describe(store,&table).await;
        assert_eq!(building["GlobalSecondaryIndexes"][0]["IndexName"],"late-gsi");
        assert!(["CREATING","ACTIVE"].contains(&building["GlobalSecondaryIndexes"][0]["IndexStatus"].as_str().unwrap()));
        finish_backfill(store,100).await.unwrap();
        let active=describe(store,&table).await;
        assert_eq!(active["GlobalSecondaryIndexes"][0]["IndexStatus"],"ACTIVE");
        let mut attrs:Vec<_>=active["AttributeDefinitions"].as_array().unwrap().iter().map(|a|a["AttributeName"].as_str().unwrap()).collect();attrs.sort();assert_eq!(attrs,["gsi_pk","pk"]);
        let query=json!({"TableName":table,"IndexName":"late-gsi","KeyConditionExpression":"gsi_pk = :g","ExpressionAttributeValues":{":g":{"S":"grp"}}});
        let found=assert_ok(call(store,"Query",query.clone()).await);assert_eq!(found["Count"],1);assert_eq!(found["Items"][0]["pk"],json!({"S":"a"}));
        assert_ok(call(store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"late-gsi"}}]})).await);
        assert!(describe(store,&table).await.get("GlobalSecondaryIndexes").is_none_or(|v|v.as_array().unwrap().is_empty()));
        error(call(store,"Query",query).await,"com.amazon.coral.validate#ValidationException","The table does not have the specified index: late-gsi");
    })).await;
}

/// check_gsi_query.py
#[tokio::test]
async fn given_two_email_index_entries_when_one_email_is_queried_then_only_its_full_payload_returns()
 {
    with_store(|store| Box::pin(async move {
        let table=unique_table_name().to_string();create(store,&table).await;
        add_index(store,&table,"email","ALL").await;finish_backfill(store,100).await.unwrap();
        for item in [json!({"pk":{"S":"u1"},"email":{"S":"alice@example.com"},"name":{"S":"Alice"}}),
            json!({"pk":{"S":"u2"},"email":{"S":"bob@example.com"},"name":{"S":"Bob"}})] {
            assert_ok(call(store,"PutItem",json!({"TableName":table,"Item":item})).await);
        }
        let result=assert_ok(call(store,"Query",json!({"TableName":table,"IndexName":"late-gsi","KeyConditionExpression":"email = :e","ExpressionAttributeValues":{":e":{"S":"alice@example.com"}}})).await);
        assert_eq!(result["Count"],1);assert_eq!(result["Items"],json!([{"pk":{"S":"u1"},"email":{"S":"alice@example.com"},"name":{"S":"Alice"}}]));
    })).await;
}

/// check_gsi_scan_unused_filter_expression_value_rejected.py
#[tokio::test]
async fn given_index_filter_using_all_values_when_an_unused_value_is_added_then_exact_refusal_preserves_matching_rows()
 {
    with_store(|store| Box::pin(async move {
        let table=unique_table_name().to_string();
        assert_ok(call(store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
            "KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
            "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"tag","AttributeType":"S"}],
            "GlobalSecondaryIndexes":[{"IndexName":"by-tag","KeySchema":[{"AttributeName":"tag","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]})).await);
        let items=[json!({"id":{"S":"item1"},"tag":{"S":"none"},"resolvedAt":{"N":"1640995200"}}),
            json!({"id":{"S":"item2"},"tag":{"S":"none"},"resolvedAt":{"N":"1672531200"}}),
            json!({"id":{"S":"item3"},"tag":{"S":"active"},"resolvedAt":{"N":"0"}})];
        let writes:Vec<_>=items.iter().map(|item|json!({"PutRequest":{"Item":item}})).collect();
        assert_eq!(assert_ok(call(store,"BatchWriteItem",json!({"RequestItems":{&table:writes}})).await)["UnprocessedItems"],json!({}));
        let good=json!({"TableName":table,"IndexName":"by-tag","FilterExpression":"tag = :none_tag AND resolvedAt > :zero",
            "ExpressionAttributeValues":{":none_tag":{"S":"none"},":zero":{"N":"0"}}});
        for rejected in [false,true] {
            if rejected {
                let mut bad=good.clone();bad["ExpressionAttributeValues"][":unused"]=json!({"S":"x"});
                error(call(store,"Scan",bad).await,"com.amazon.coral.validate#ValidationException","Value provided in ExpressionAttributeValues unused in expressions: keys: {:unused}");
            }
            let result=assert_ok(call(store,"Scan",good.clone()).await);
            let mut ids:Vec<_>=result["Items"].as_array().unwrap().iter().map(|i|i["id"]["S"].as_str().unwrap()).collect();ids.sort();assert_eq!(ids,["item1","item2"]);
        }
    })).await;
}

/// check_gsi_multi_attribute_hash_key_query_without_every_attribute_rejected.py
#[tokio::test]
async fn given_two_hash_index_keys_when_one_is_missing_then_sparse_writes_are_omitted_and_queries_name_missing_equality()
 {
    with_store(|store| Box::pin(async move {
        let table=unique_table_name().to_string();let refused=unique_table_name().to_string();
        let attrs:Vec<_>=["pk","a","b","c","d","e"].iter().map(|name|json!({"AttributeName":name,"AttributeType":"S"})).collect();
        let keys:Vec<_>=["a","b","c","d","e"].iter().map(|name|json!({"AttributeName":name,"KeyType":"HASH"})).collect();
        error(call(store,"CreateTable",json!({"TableName":refused,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":attrs,
            "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"GlobalSecondaryIndexes":[{"IndexName":"by-tenant-region","KeySchema":keys,"Projection":{"ProjectionType":"ALL"}}]})).await,
            "com.amazon.coral.validate#ValidationException","One or more parameter values were invalid: The KeySchema exceeds the maximum allowed number of HASH key attributes");
        error(call(store,"DescribeTable",json!({"TableName":refused})).await,"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException",&format!("Requested resource not found: Table: {refused} not found"));
        let schema=json!([{"AttributeName":"tenant","KeyType":"HASH"},{"AttributeName":"region","KeyType":"HASH"},{"AttributeName":"ts","KeyType":"RANGE"}]);
        let attrs:Vec<_>=["pk","tenant","region","ts"].iter().map(|name|json!({"AttributeName":name,"AttributeType":"S"})).collect();
        assert_ok(call(store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":attrs,
            "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"GlobalSecondaryIndexes":[{"IndexName":"by-tenant-region","KeySchema":schema,"Projection":{"ProjectionType":"ALL"}}]})).await);
        assert_eq!(describe(store,&table).await["GlobalSecondaryIndexes"][0]["KeySchema"],schema);
        for (pk,tenant,region,ts) in [("1","acme","eu","01"),("2","acme","us","02"),("3","acme","eu","03"),("4","zeta","eu","04")] {
            assert_ok(call(store,"PutItem",json!({"TableName":table,"Item":{"pk":{"S":pk},"tenant":{"S":tenant},"region":{"S":region},"ts":{"S":ts}}})).await);
        }
        assert_ok(call(store,"PutItem",json!({"TableName":table,"Item":{"pk":{"S":"5"},"tenant":{"S":"acme"},"ts":{"S":"05"}}})).await);
        let mut query=json!({"TableName":table,"IndexName":"by-tenant-region","KeyConditionExpression":"tenant = :t AND #r = :r","ExpressionAttributeNames":{"#r":"region"},"ExpressionAttributeValues":{":t":{"S":"acme"},":r":{"S":"eu"}}});
        let full=assert_ok(call(store,"Query",query.clone()).await);let pks:Vec<_>=full["Items"].as_array().unwrap().iter().map(|i|i["pk"]["S"].as_str().unwrap()).collect();assert_eq!(pks,["1","3"]);
        query["KeyConditionExpression"]=json!("tenant = :t AND #r = :r AND ts > :x");query["ExpressionAttributeValues"][":x"]=json!({"S":"01"});
        let ranged=assert_ok(call(store,"Query",query).await);assert_eq!(ranged["Items"].as_array().unwrap().len(),1);assert_eq!(ranged["Items"][0]["pk"],json!({"S":"3"}));
        let scanned=assert_ok(call(store,"Scan",json!({"TableName":table,"IndexName":"by-tenant-region"})).await);let mut pks:Vec<_>=scanned["Items"].as_array().unwrap().iter().map(|i|i["pk"]["S"].as_str().unwrap()).collect();pks.sort();assert_eq!(pks,["1","2","3","4"]);
        for (condition,names,values,missing) in [("tenant = :t",json!({}),json!({":t":{"S":"acme"}}),"region"),("#r = :r",json!({"#r":"region"}),json!({":r":{"S":"eu"}}),"tenant")] {
            let mut query=json!({"TableName":table,"IndexName":"by-tenant-region","KeyConditionExpression":condition,"ExpressionAttributeValues":values});
            if !names.as_object().unwrap().is_empty() { query["ExpressionAttributeNames"]=names; }
            error(call(store,"Query",query).await,"com.amazon.coral.validate#ValidationException",&format!("HASH key attributes {missing} must have equality conditions specified in the query"));
        }
    })).await;
}
