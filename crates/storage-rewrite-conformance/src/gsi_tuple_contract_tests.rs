//! Multi-attribute secondary index requests through the public operation
//! handlers.

use std::collections::BTreeSet;

use serde_json::{Value, json};
use storage_types::{
    AttributeValue, CreateTableRequest, ExclusiveStartKey, PutItemRequest, QueryRequest,
    ScanRequest,
};

use super::{gsi_lifecycle_tests::finish_backfill, test_support::TestStore};

const TABLE: &str = "multi_attribute_gsi";
const INDEX: &str = "by_tenant_and_bucket";

fn index() -> Value {
    json!({"IndexName": INDEX, "KeySchema": [
        {"AttributeName":"gsi_tenant","KeyType":"HASH"}, {"AttributeName":"gsi_bucket","KeyType":"HASH"},
        {"AttributeName":"gsi_rank","KeyType":"RANGE"}, {"AttributeName":"gsi_tag","KeyType":"RANGE"}
    ], "Projection":{"ProjectionType":"ALL"}})
}

fn definitions() -> Value {
    json!([{"AttributeName":"gsi_tenant","AttributeType":"S"},{"AttributeName":"gsi_bucket","AttributeType":"N"},
           {"AttributeName":"gsi_rank","AttributeType":"N"},{"AttributeName":"gsi_tag","AttributeType":"B"}])
}

fn create(with_index: bool) -> anyhow::Result<CreateTableRequest> {
    let mut request = json!({"TableName":TABLE, "BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],
        "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}
    });
    if with_index {
        request["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .extend(definitions().as_array().unwrap().iter().cloned());
        request["GlobalSecondaryIndexes"] = json!([index()]);
    }
    Ok(serde_json::from_value(request)?)
}

fn item(id: &str, gsi_bucket: &str, gsi_rank: &str, gsi_tag: &str) -> Value {
    json!({"id":{"S":id},"gsi_tenant":{"S":"aux"},"gsi_bucket":{"N":gsi_bucket},"gsi_rank":{"N":gsi_rank},"gsi_tag":{"B":gsi_tag}})
}

async fn put(store: &TestStore, item: Value) -> anyhow::Result<()> {
    store
        .operations
        .put_item(
            PutItemRequest::try_from(json!({"TableName":TABLE,"Item":item}))
                .map_err(anyhow::Error::msg)?,
        )
        .await?;
    Ok(())
}

fn query(condition: &str, values: Value) -> anyhow::Result<QueryRequest> {
    QueryRequest::try_from(json!({"TableName":TABLE,"IndexName":INDEX,"Limit":1,
        "KeyConditionExpression":condition,"ExpressionAttributeValues":values}))
    .map_err(anyhow::Error::msg)
}

fn partition() -> Value {
    json!({":t":{"S":"aux"},":b":{"N":"1"}})
}

async fn ids(
    store: &TestStore,
    condition: &str,
    values: Value,
    forward: bool,
) -> anyhow::Result<Vec<String>> {
    let mut request = query(condition, values)?;
    request.scan_index_forward = Some(forward);
    let mut ids = Vec::new();
    for _ in 0..12 {
        let page = store.operations.query(request.clone()).await?;
        for item in page.items.unwrap_or_default() {
            let Some(AttributeValue::S(id)) = item.attribute_value("id")? else {
                anyhow::bail!("missing item id")
            };
            anyhow::ensure!(!ids.contains(&id), "duplicate item in pagination");
            ids.push(id);
        }
        match page.last_evaluated_key {
            None => return Ok(ids),
            Some(key) => {
                anyhow::ensure!(
                    key.len() == 5
                        && ["id", "gsi_tenant", "gsi_bucket", "gsi_rank", "gsi_tag"]
                            .iter()
                            .all(|name| key.contains_key(name)),
                    "incomplete tuple cursor"
                );
                request.exclusive_start_key = Some(ExclusiveStartKey::Key(key));
            }
        }
    }
    anyhow::bail!("pagination did not terminate")
}

const PARTITION: &str = "gsi_tenant = :t AND gsi_bucket = :b";

#[tokio::test]
async fn given_tuple_gsi_when_querying_and_scanning_then_cursors_cover_every_component()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let result = async {
        store.operations.create_table(create(true)?).await?;
        for row in [
            item("d", "1", "10", "AA=="),
            item("b", "1", "2", "AP8="),
            item("a", "1", "2", "AA=="),
            item("c", "1", "2", "AP8="),
            item("e", "11", "2", "AA=="),
            json!({"id":{"S":"sparse"}}),
        ] {
            put(&store, row).await?;
        }
        anyhow::ensure!(ids(&store, PARTITION, partition(), true).await? == ["a", "b", "c", "d"]);
        anyhow::ensure!(ids(&store, PARTITION, partition(), false).await? == ["d", "c", "b", "a"]);
        let mut values = partition();
        values[":r"] = json!({"N":"2"});
        values[":gsi_tag"] = json!({"B":"AP8="});
        anyhow::ensure!(
            ids(
                &store,
                "gsi_tenant = :t AND gsi_bucket = :b AND gsi_rank = :r AND gsi_tag >= :gsi_tag",
                values.clone(),
                true
            )
            .await?
                == ["b", "c"]
        );
        for (condition, rejected_values) in [
            ("gsi_tenant = :t", json!({":t":{"S":"aux"}})),
            (
                "gsi_tenant = :t AND gsi_bucket = :b AND gsi_tag = :gsi_tag",
                json!({":t":{"S":"aux"},":b":{"N":"1"},":gsi_tag":{"B":"AA=="}}),
            ),
            (
                "gsi_tenant = :t AND gsi_bucket = :b AND gsi_rank > :r AND gsi_tag = :gsi_tag",
                values,
            ),
            (PARTITION, json!({":t":{"S":"aux"},":b":{"S":"1"}})),
        ] {
            let err = store
                .operations
                .query(query(condition, rejected_values)?)
                .await
                .expect_err("invalid tuple predicate");
            anyhow::ensure!(
                matches!(
                    err.as_ref(),
                    storage_types::StorageEnum::Validation { .. }
                        | storage_types::StorageEnum::RawValidation { .. }
                ),
                "unexpected tuple query error: {err}"
            );
        }
        let mut scan: ScanRequest =
            serde_json::from_value(json!({"TableName":TABLE,"IndexName":INDEX,"Limit":1}))?;
        let mut scanned = BTreeSet::new();
        for _ in 0..10 {
            let page = store.operations.scan(scan.clone()).await?;
            for item in page.items.unwrap_or_default() {
                let Some(AttributeValue::S(id)) = item.attribute_value("id")? else {
                    anyhow::bail!("missing id")
                };
                anyhow::ensure!(scanned.insert(id), "repeated scan item");
            }
            let Some(key) = page.last_evaluated_key else {
                break;
            };
            anyhow::ensure!(key.len() == 5);
            scan.exclusive_start_key = Some(ExclusiveStartKey::Key(key));
        }
        anyhow::ensure!(scanned.into_iter().collect::<Vec<_>>() == ["a", "b", "c", "d", "e"]);
        Ok(())
    }
    .await;
    store.finish().await;
    result
}

#[tokio::test]
async fn given_tuple_gsi_when_backfilled_and_recreated_then_only_current_members_remain()
-> anyhow::Result<()> {
    let store = TestStore::new_durable().await;
    let create_index = || {
        serde_json::from_value(
            json!({"TableName":TABLE,"AttributeDefinitions":definitions(),"GlobalSecondaryIndexUpdates":[{"Create":index()}]}),
        )
    };
    let initial = async {
        store.operations.create_table(create(false)?).await?;
        put(&store, item("before", "1", "1", "AA==")).await?;
        put(&store, json!({"id":{"S":"sparse"}})).await?;
        let mut wrong = item("old-invalid", "1", "1", "AA==");
        wrong["gsi_bucket"] = json!({"S":"wrong type"});
        put(&store, wrong).await?;
        store.operations.update_table(create_index()?).await?;
        store
            .maintenance
            .advance_gsi_build(super::gsi_workflow_tests::build_request(1))
            .await?;
        put(&store, item("during", "1", "2", "AA==")).await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(err) = initial {
        store.finish().await;
        return Err(err);
    }
    let store = store.reopen().await;
    let result = async {
        finish_backfill(&store,1).await?;
        anyhow::ensure!(ids(&store,PARTITION,partition(),true).await? == ["before","during"]);
        let mut bad = item("bad","1","2","AA==");
        bad["gsi_tag"] = json!({"S":"wrong type"});
        anyhow::ensure!(put(&store,bad).await.is_err());
        store.operations.update_table(serde_json::from_value(json!({"TableName":TABLE,"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":INDEX}}]}))?).await?;
        put(&store,json!({"id":{"S":"before"}})).await?;
        for _ in 0..8 { store.maintenance.reclaim_table_page().await?; }
        store.advance_time(std::time::Duration::from_secs(30));
        store.operations.update_table(create_index()?).await?;
        finish_backfill(&store,1).await?;
        anyhow::ensure!(ids(&store,PARTITION,partition(),true).await? == ["during"]);
        Ok(())
    }.await;
    store.finish().await;
    result
}

#[tokio::test]
async fn given_maximum_tuple_gsi_when_paged_then_large_components_round_trip() -> anyhow::Result<()>
{
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let store = TestStore::new().await;
    let result = async {
        let mut definitions = vec![json!({"AttributeName":"id","AttributeType":"B"}),json!({"AttributeName":"base_sort","AttributeType":"B"})];
        let mut schema = Vec::new();
        let mut attributes = serde_json::Map::new();
        let mut values = serde_json::Map::new();
        let mut predicates = Vec::new();
        let mut random = 0x7e6400a09f7b82c1_u64;
        let mut bytes = |length| {
            (0..length).map(|_| {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                random as u8
            }).collect::<Vec<_>>()
        };
        for i in 0..8 {
            let name = format!("component{i}");
            let partition = i < 4;
            let value = json!({"B":STANDARD.encode(bytes(if partition {2048} else {1024}))});
            definitions.push(json!({"AttributeName":name,"AttributeType":"B"}));
            schema.push(json!({"AttributeName":name,"KeyType":if partition {"HASH"} else {"RANGE"}}));
            attributes.insert(name.clone(),value.clone());
            if partition {
                let var = format!(":v{i}");
                predicates.push(format!("{name} = {var}"));
                values.insert(var,value);
            }
        }
        store.operations.create_table(serde_json::from_value(json!({"TableName":TABLE,"BillingMode":"PAY_PER_REQUEST",
            "AttributeDefinitions":definitions,"KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"base_sort","KeyType":"RANGE"}],
            "GlobalSecondaryIndexes":[{"IndexName":INDEX,"KeySchema":schema,"Projection":{"ProjectionType":"ALL"}}]}))?).await?;
        let mut base = bytes(2048);
        attributes.insert("base_sort".into(),json!({"B":STANDARD.encode(bytes(1024))}));
        for end in [1,2] {
            *base.last_mut().unwrap() = end;
            attributes.insert("id".into(),json!({"B":STANDARD.encode(&base)}));
            put(&store,Value::Object(attributes.clone())).await?;
        }
        for forward in [true,false] {
            let mut request = query(&predicates.join(" AND "),Value::Object(values.clone()))?;
            request.scan_index_forward = Some(forward);
            let mut observed = Vec::new();
            for _ in 0..3 {
                let page = store.operations.query(request.clone()).await?;
                for item in page.items.unwrap_or_default() {
                    let Some(AttributeValue::B(id)) = item.attribute_value("id")? else { anyhow::bail!("missing binary base key") };
                    let id = STANDARD.decode(id)?;
                    anyhow::ensure!(id[..2047] == base[..2047]);
                    observed.push(id[2047]);
                }
                let Some(key) = page.last_evaluated_key else { break };
                anyhow::ensure!(key.len() == 10 && key.contains_key("id") && key.contains_key("base_sort"));
                request.exclusive_start_key = Some(ExclusiveStartKey::Key(key));
            }
            anyhow::ensure!(observed == if forward {[1,2]} else {[2,1]}, "forward={forward}, observed base key suffixes {observed:?}");
        }
        Ok(())
    }.await;
    store.finish().await;
    result
}

async fn create_string_tuple(store: &TestStore, schema: &[(&str, &str)]) -> anyhow::Result<()> {
    let keys: Vec<_> = schema
        .iter()
        .map(|(name, role)| json!({"AttributeName":name,"KeyType":role}))
        .collect();
    let mut definitions = vec![json!({"AttributeName":"pk","AttributeType":"S"})];
    definitions.extend(
        schema
            .iter()
            .map(|(name, _)| json!({"AttributeName":name,"AttributeType":"S"})),
    );
    store.operations.create_table(CreateTableRequest::try_from(json!({
        "TableName":TABLE,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":definitions,
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "GlobalSecondaryIndexes":[{"IndexName":INDEX,"KeySchema":keys,"Projection":{"ProjectionType":"ALL"}}]
    })).map_err(anyhow::Error::msg)?).await?;
    let description = store
        .operations
        .describe_table(
            storage_types::DescribeTableRequest::try_from(json!({"TableName":TABLE}))
                .map_err(anyhow::Error::msg)?,
        )
        .await?;
    assert_eq!(
        serde_json::to_value(description)?["Table"]["GlobalSecondaryIndexes"][0]["KeySchema"],
        json!(keys)
    );
    Ok(())
}

async fn string_tuple_rows(store: &TestStore, parameters: Value) -> anyhow::Result<Vec<Value>> {
    let mut request = json!({"TableName":TABLE,"IndexName":INDEX,"Limit":1});
    request
        .as_object_mut()
        .unwrap()
        .extend(parameters.as_object().unwrap().clone());
    let mut request = QueryRequest::try_from(request).map_err(anyhow::Error::msg)?;
    let mut items = Vec::new();
    for _ in 0..16 {
        let page = store.operations.query(request.clone()).await?;
        let body = serde_json::to_value(&page)?;
        items.extend(body["Items"].as_array().unwrap().iter().cloned());
        let Some(key) = page.last_evaluated_key else {
            return Ok(items);
        };
        request.exclusive_start_key = Some(ExclusiveStartKey::Key(key));
    }
    anyhow::bail!("tuple query did not finish within sixteen pages")
}

async fn string_tuple_pks(
    store: &TestStore,
    condition: &str,
    values: Value,
    forward: bool,
) -> anyhow::Result<Vec<String>> {
    Ok(string_tuple_rows(
        store,
        json!({"KeyConditionExpression":condition,
        "ExpressionAttributeValues":values,"ScanIndexForward":forward}),
    )
    .await?
    .iter()
    .map(|row| row["pk"]["S"].as_str().unwrap().to_owned())
    .collect())
}

async fn four_hash_rows(
    store: &TestStore,
    values: &[&str; 4],
    reverse: bool,
) -> anyhow::Result<Vec<(String, String)>> {
    let attributes = ["ka", "kb", "kc", "kd"];
    let names = attributes
        .iter()
        .map(|name| (format!("#{name}"), json!(name)))
        .collect::<serde_json::Map<_, _>>();
    let values = attributes
        .iter()
        .zip(values)
        .map(|(name, value)| (format!(":{name}"), json!({"S":value})))
        .collect::<serde_json::Map<_, _>>();
    let mut order = attributes.to_vec();
    if reverse {
        order.reverse();
    }
    let condition = order
        .iter()
        .map(|name| format!("#{name} = :{name}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let rows = string_tuple_rows(store, json!({"KeyConditionExpression":condition,"ExpressionAttributeNames":names,"ExpressionAttributeValues":values})).await?;
    let mut rows: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row["pk"]["S"].as_str().unwrap().to_owned(),
                row["data"]["S"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    rows.sort();
    Ok(rows)
}

/// AWS behavioural:
/// check_gsi_four_hash_attribute_key_query_order_free_and_tracks_moves_and_deletes.
/// py
#[tokio::test]
async fn given_four_hash_keys_when_clauses_reorder_and_items_move_then_each_complete_key_keeps_only_its_items()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let result = async {
        create_string_tuple(&store, &[("ka","HASH"),("kb","HASH"),("kc","HASH"),("kd","HASH")]).await?;
        let old = ["t1","eu","web","blue"];
        let new = ["t2","us","api","red"];
        let sibling = ["t1","eu","web","green"];
        let item = |pk: &str, key: &[&str;4], data: &str| json!({"pk":{"S":pk},"ka":{"S":key[0]},"kb":{"S":key[1]},"kc":{"S":key[2]},"kd":{"S":key[3]},"data":{"S":data}});
        put(&store, item("p1", &old, "first")).await?;
        put(&store, item("p2", &sibling, "sibling")).await?;
        for reverse in [false,true] { assert_eq!(four_hash_rows(&store,&old,reverse).await?, [("p1".to_owned(),"first".to_owned())]); }
        assert_eq!(four_hash_rows(&store,&sibling,false).await?, [("p2".to_owned(),"sibling".to_owned())]);
        put(&store, item("p1", &new, "moved")).await?;
        assert_eq!(four_hash_rows(&store,&new,false).await?, [("p1".to_owned(),"moved".to_owned())]);
        assert!(four_hash_rows(&store,&old,false).await?.is_empty());
        store.operations.delete_item(storage_types::DeleteItemRequest::try_from(json!({"TableName":TABLE,"Key":{"pk":{"S":"p1"}}})).map_err(anyhow::Error::msg)?).await?;
        assert!(four_hash_rows(&store,&new,false).await?.is_empty());
        assert_eq!(four_hash_rows(&store,&sibling,false).await?, [("p2".to_owned(),"sibling".to_owned())]);
        let gone = store.operations.get_item(storage_types::GetItemRequest::try_from(json!({"TableName":TABLE,"Key":{"pk":{"S":"p1"}},"ConsistentRead":true})).map_err(anyhow::Error::msg)?).await?;
        assert!(gone.item.is_none());
        Ok(())
    }.await;
    store.finish().await;
    result
}

/// AWS behavioural:
/// check_query_gsi_four_range_key_schema_orders_narrows_and_reverses.py
/// AWS behavioural:
/// check_query_gsi_four_range_key_schema_skipping_two_attributes_rejected.py
#[tokio::test]
async fn given_four_range_keys_when_prefixes_and_comparisons_narrow_then_schema_order_and_reversal_hold()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let result = async {
        create_string_tuple(&store, &[("gpk","HASH"),("gsk1","RANGE"),("gsk2","RANGE"),("gsk3","RANGE"),("gsk4","RANGE")]).await?;
        for (pk,a,b,c,d) in [("p1","eng","api","ic","2023"),("p2","eng","api","ic","2024"),("p3","eng","api","mgr","2023"),("p4","eng","web","ic","2023"),("p5","eng","web","mgr","2024"),("p6","ops","api","ic","2023"),("p7","ops","api","mgr","2023"),("p8","ops","web","mgr","2024")] {
            put(&store,json!({"pk":{"S":pk},"gpk":{"S":"g1"},"gsk1":{"S":a},"gsk2":{"S":b},"gsk3":{"S":c},"gsk4":{"S":d}})).await?;
        }
        let full = "gpk = :g AND gsk1 = :a AND gsk2 = :b AND gsk3 = :c AND gsk4 = :d";
        let full_values = json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"api"},":c":{"S":"ic"},":d":{"S":"2023"}});
        assert_eq!(string_tuple_pks(&store,full,full_values.clone(),true).await?,["p1"]);
        for (condition, values, missing) in [
            ("gpk = :g AND gsk1 = :a AND gsk4 = :d",json!({":g":{"S":"g1"},":a":{"S":"eng"},":d":{"S":"2023"}}),"gsk2, gsk3"),
            ("gpk = :g AND gsk4 = :d",json!({":g":{"S":"g1"},":d":{"S":"2023"}}),"gsk1, gsk2, gsk3"),
        ] {
            let error = store.operations.query(query(condition,values)?).await.expect_err("missing several equality keys");
            super::test_support::assert_dynamo_error_response_exact(error, axum::http::StatusCode::BAD_REQUEST, &json!({
                "__type":"com.amazon.coral.validate#ValidationException",
                "message":format!("RANGE key attributes {missing} must have equality conditions specified in the query because a condition is present on key attribute gsk4")
            }).to_string());
        }
        assert_eq!(string_tuple_pks(&store,full,full_values,true).await?,["p1"]);
        for (forward,want) in [(true,vec!["p1","p2","p3","p4","p5","p6","p7","p8"]),(false,vec!["p8","p7","p6","p5","p4","p3","p2","p1"])] {
            assert_eq!(string_tuple_pks(&store,"gpk = :g",json!({":g":{"S":"g1"}}),forward).await?,want);
        }
        for (condition,values,want) in [
            ("gpk = :g AND gsk1 = :a",json!({":g":{"S":"g1"},":a":{"S":"eng"}}),vec!["p1","p2","p3","p4","p5"]),
            ("gpk = :g AND gsk1 = :a AND gsk2 = :b",json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"api"}}),vec!["p1","p2","p3"]),
            ("gpk = :g AND gsk1 = :a AND gsk2 = :b AND gsk3 = :c",json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"api"},":c":{"S":"ic"}}),vec!["p1","p2"]),
            ("gpk = :g AND gsk1 = :a AND gsk2 < :b",json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"web"}}),vec!["p1","p2","p3"]),
            ("gpk = :g AND gsk1 = :a AND gsk2 = :b AND gsk3 = :c AND begins_with(gsk4, :d)",json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"api"},":c":{"S":"ic"},":d":{"S":"2023"}}),vec!["p1"]),
            ("gpk = :g AND gsk1 = :a AND gsk2 = :b AND gsk3 = :c AND gsk4 BETWEEN :lo AND :hi",json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"api"},":c":{"S":"ic"},":lo":{"S":"2020"},":hi":{"S":"2023"}}),vec!["p1"]),
            ("gsk4 BETWEEN :lo AND :hi AND gsk3 = :c AND gpk = :g AND gsk2 = :b AND gsk1 = :a",json!({":g":{"S":"g1"},":a":{"S":"eng"},":b":{"S":"api"},":c":{"S":"ic"},":lo":{"S":"2020"},":hi":{"S":"2023"}}),vec!["p1"]),
        ] { assert_eq!(string_tuple_pks(&store,condition,values,true).await?,want,"{condition}"); }
        Ok(())
    }.await;
    store.finish().await;
    result
}

/// AWS behavioural:
/// check_query_gsi_multi_range_key_schema_requires_equality_prefix.py
#[tokio::test]
async fn given_range_key_prefix_gaps_when_queries_are_refused_then_exact_errors_and_valid_controls_remain()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let result = async {
        create_string_tuple(&store, &[("gpk","HASH"),("gsk1","RANGE"),("gsk2","RANGE"),("gsk3","RANGE")]).await?;
        put(&store,json!({"pk":{"S":"p1"},"gpk":{"S":"g1"},"gsk1":{"S":"a"},"gsk2":{"S":"b"},"gsk3":{"S":"c"}})).await?;
        let full = "gpk = :g AND gsk1 = :a AND gsk2 = :b AND gsk3 = :c";
        assert_eq!(string_tuple_pks(&store,full,json!({":g":{"S":"g1"},":a":{"S":"a"},":b":{"S":"b"},":c":{"S":"c"}}),true).await?,["p1"]);
        for (condition, values, missing, later) in [
            ("gpk = :g AND gsk2 = :b",json!({":g":{"S":"g1"},":b":{"S":"b"}}),"gsk1","gsk2"),
            ("gpk = :g AND gsk1 = :a AND gsk3 = :c",json!({":g":{"S":"g1"},":a":{"S":"a"},":c":{"S":"c"}}),"gsk2","gsk3"),
            ("gpk = :g AND gsk1 > :a AND gsk2 = :b",json!({":g":{"S":"g1"},":a":{"S":"a"},":b":{"S":"b"}}),"gsk1","gsk2"),
        ] {
            let error = store.operations.query(query(condition,values)?).await.expect_err("missing equality prefix");
            super::test_support::assert_dynamo_error_response_exact(error, axum::http::StatusCode::BAD_REQUEST, &json!({
                "__type":"com.amazon.coral.validate#ValidationException",
                "message":format!("RANGE key attributes {missing} must have equality conditions specified in the query because a condition is present on key attribute {later}")
            }).to_string());
        }
        assert_eq!(string_tuple_pks(&store,"gpk = :g AND gsk1 = :a AND gsk2 = :b AND gsk3 > :c",json!({":g":{"S":"g1"},":a":{"S":"a"},":b":{"S":"b"},":c":{"S":"a"}}),true).await?,["p1"]);
        assert_eq!(string_tuple_pks(&store,"gpk = :g AND gsk1 = :a AND gsk2 = :b",json!({":g":{"S":"g1"},":a":{"S":"a"},":b":{"S":"b"}}),true).await?,["p1"]);
        Ok(())
    }.await;
    store.finish().await;
    result
}
