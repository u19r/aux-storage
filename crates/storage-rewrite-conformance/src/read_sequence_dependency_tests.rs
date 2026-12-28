//! ReadSequence root ordering and dependent pagination through replacement
//! providers.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::json;
use storage_observability_test_support::observation::observe;
use storage_types::{AttributeMap, AttributeValue, PutItemRequest, ReadSequenceRequest};

use crate::test_support::{TestStore, unique_table_name};

// Business rule from legacy SQLite and Postgres ReadSequence tests: independent
// roots retain response order and a missing Get does not remove its invocation.
#[tokio::test]
async fn given_independent_get_and_batch_roots_when_read_sequence_runs_then_order_and_missing_results_are_preserved()
 {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        for key in ["a", "b"] {
            let put = PutItemRequest::try_from(json!({
                "TableName": table.as_ref(),
                "Item": {"pk": {"S": key}}
            }))
            .unwrap();
            store.operations.put_item(put).await.unwrap();
        }

        let request = serde_json::from_value::<ReadSequenceRequest>(json!({
            "ReadConsistency": "EVENTUAL",
            "Nodes": [
                {"Name": "first", "Operation": {"Get": {
                    "TableName": table.as_ref(),
                    "Key": {"pk": {"S": "a"}}
                }}},
                {"Name": "missing", "Operation": {"Get": {
                    "TableName": table.as_ref(),
                    "Key": {"pk": {"S": "absent"}}
                }}},
                {"Name": "batch", "Operation": {"BatchGet": {
                    "RequestItems": {(table.as_ref()): {"Keys": [
                        {"pk": {"S": "b"}},
                        {"pk": {"S": "absent"}}
                    ]}}
                }}}
            ],
            "Outputs": ["first", "missing", "batch"]
        }))
        .unwrap();
        let observed = observe(store.operations.read_sequence(request)).await;
        observed.assert_no_warning_or_error();
        let span = observed.one_span_with("dynamo_operation", &[("operation", "ReadSequence")]);
        assert_eq!(span.fields.len(), 1);
        let response = observed.result.unwrap();
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({
                "ReadConsistency": "EVENTUAL",
                "Partial": false,
                "Nodes": [
                    {"Name": "first", "Invocations": [{
                        "Ordinal": 0,
                        "InputRefs": {},
                        "Result": {"Get": {"Item": {"pk": {"S": "a"}}}}
                    }]},
                    {"Name": "missing", "Invocations": [{
                        "Ordinal": 0,
                        "InputRefs": {},
                        "Result": {"Get": {}}
                    }]},
                    {"Name": "batch", "Invocations": [{
                        "Ordinal": 0,
                        "InputRefs": {},
                        "Result": {"BatchGet": {"Responses": {(table.as_ref()): [
                            {"pk": {"S": "b"}}
                        ]}}}
                    }]}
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

#[tokio::test]
async fn given_paged_parent_when_read_sequence_resumes_then_each_page_runs_its_children() {
    let store = TestStore::new().await;
    let parents = unique_table_name();
    let children = unique_table_name();
    store
        .create_hash_range_table(parents.clone(), storage_types::KeyAttributeType::S)
        .await;
    store.create_hash_table(children.clone()).await;

    for (sort, child) in [("a", "child-a"), ("b", "child-b")] {
        store
            .operations
            .put_item(PutItemRequest::new(
                parents.clone(),
                storage_types::WireItem::try_from(&AttributeMap::from_iter([
                    ("pk".to_owned(), AttributeValue::S("group".to_owned())),
                    ("sk".to_owned(), AttributeValue::S(sort.to_owned())),
                    ("related_id".to_owned(), AttributeValue::S(child.to_owned())),
                ]))
                .unwrap(),
            ))
            .await
            .unwrap();
        store
            .operations
            .put_item(PutItemRequest::new(
                children.clone(),
                storage_types::WireItem::try_from(&AttributeMap::from_iter([(
                    "pk".to_owned(),
                    AttributeValue::S(child.to_owned()),
                )]))
                .unwrap(),
            ))
            .await
            .unwrap();
    }

    let request = json!({
        "Nodes": [
            {
                "Name": "parents",
                "Operation": {"Query": {
                    "TableName": parents.to_string(),
                    "KeyConditionExpression": "pk = :pk",
                    "ExpressionAttributeValues": {":pk": {"S": "group"}},
                    "Limit": 1
                }}
            },
            {
                "Name": "children",
                "Operation": {"Get": {
                    "TableName": children.to_string(),
                    "Key": {"pk": {"FromInput": "related"}}
                }},
                "Inputs": {"related": {
                    "From": {"Node": "parents", "Select": "$.Query.Items[*].related_id"},
                    "Cardinality": "MANY",
                    "OnMissing": "SKIP"
                }},
                "Iterate": "related"
            },
            {
                "Name": "independent",
                "Operation": {"Query": {
                    "TableName": parents.to_string(),
                    "KeyConditionExpression": "pk = :pk",
                    "ExpressionAttributeValues": {":pk": {"S": "group"}},
                    "Limit": 1
                }}
            }
        ],
        "Outputs": ["parents", "children", "independent"]
    });
    let mut token: Option<String> = None;
    let mut child_invocations = 0;
    let mut independent_items = 0;
    for page_index in 0..10 {
        let mut page = request.clone();
        if let Some(previous) = token.take() {
            page["NextSequenceToken"] = json!(previous);
        }
        let parsed = serde_json::from_value::<ReadSequenceRequest>(page).unwrap();
        let response = store
            .operations
            .read_sequence(parsed)
            .await
            .unwrap_or_else(|error| panic!("read sequence page {page_index}: {error}"));
        let body = serde_json::to_value(&response).unwrap();
        child_invocations += body["Nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["Name"] == "children")
            .map(|node| node["Invocations"].as_array().unwrap().len())
            .sum::<usize>();
        independent_items += body["Nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["Name"] == "independent")
            .flat_map(|node| node["Invocations"].as_array().unwrap())
            .map(|invocation| invocation["Result"]["Query"]["Count"].as_u64().unwrap() as usize)
            .sum::<usize>();
        token = response.next_sequence_token;
        if token.is_none() {
            break;
        }
    }
    assert!(token.is_none(), "read sequence did not finish");
    assert_eq!(child_invocations, 2, "each parent row must bind one child");
    assert_eq!(
        independent_items, 2,
        "independent query must resume after the parent"
    );
    store.finish().await;
}

#[tokio::test]
async fn given_nested_queries_when_child_paginates_then_parent_page_replays() {
    let store = TestStore::new().await;
    let parents = unique_table_name();
    let children = unique_table_name();
    let grandchildren = unique_table_name();
    store
        .create_hash_range_table(parents.clone(), storage_types::KeyAttributeType::S)
        .await;
    store
        .create_hash_range_table(children.clone(), storage_types::KeyAttributeType::S)
        .await;
    store.create_hash_table(grandchildren.clone()).await;

    for (sort, child) in [("a", "child-a"), ("b", "child-b")] {
        store
            .operations
            .put_item(PutItemRequest::new(
                parents.clone(),
                storage_types::WireItem::try_from(&AttributeMap::from_iter([
                    ("pk".to_owned(), AttributeValue::S("group".to_owned())),
                    ("sk".to_owned(), AttributeValue::S(sort.to_owned())),
                    ("related_id".to_owned(), AttributeValue::S(child.to_owned())),
                ]))
                .unwrap(),
            ))
            .await
            .unwrap();
        for child_sort in ["1", "2"] {
            let grandchild = format!("{child}-{child_sort}");
            store
                .operations
                .put_item(PutItemRequest::new(
                    children.clone(),
                    storage_types::WireItem::try_from(&AttributeMap::from_iter([
                        ("pk".to_owned(), AttributeValue::S(child.to_owned())),
                        ("sk".to_owned(), AttributeValue::S(child_sort.to_owned())),
                        ("grand_id".to_owned(), AttributeValue::S(grandchild.clone())),
                    ]))
                    .unwrap(),
                ))
                .await
                .unwrap();
            store
                .operations
                .put_item(PutItemRequest::new(
                    grandchildren.clone(),
                    storage_types::WireItem::try_from(&AttributeMap::from_iter([(
                        "pk".to_owned(),
                        AttributeValue::S(grandchild),
                    )]))
                    .unwrap(),
                ))
                .await
                .unwrap();
        }
    }

    let request = json!({
        "Nodes": [
            {
                "Name": "parents",
                "Operation": {"Query": {
                    "TableName": parents.to_string(),
                    "KeyConditionExpression": "pk = :pk",
                    "ExpressionAttributeValues": {":pk": {"S": "group"}},
                    "Limit": 1
                }}
            },
            {
                "Name": "children",
                "Operation": {"Query": {
                    "TableName": children.to_string(),
                    "KeyConditionExpression": "pk = :child",
                    "ExpressionAttributeValues": {":child": {"FromInput": "related"}},
                    "Limit": 1
                }},
                "Inputs": {"related": {
                    "From": {"Node": "parents", "Select": "$.Query.Items[*].related_id"},
                    "Cardinality": "MANY",
                    "OnMissing": "SKIP"
                }},
                "Iterate": "related"
            },
            {
                "Name": "grandchildren",
                "Operation": {"Get": {
                    "TableName": grandchildren.to_string(),
                    "Key": {"pk": {"FromInput": "grand"}}
                }},
                "Inputs": {"grand": {
                    "From": {"Node": "children", "Select": "$.Query.Items[*].grand_id"},
                    "Cardinality": "MANY",
                    "OnMissing": "SKIP"
                }},
                "Iterate": "grand"
            }
        ],
        "Outputs": ["parents", "children", "grandchildren"]
    });
    let mut token: Option<String> = None;
    let mut parent_items = 0;
    let mut child_items = 0;
    let mut grandchild_items = 0;
    for page_index in 0..10 {
        let mut page = request.clone();
        if let Some(previous) = token.take() {
            page["NextSequenceToken"] = json!(previous);
        }
        let parsed = serde_json::from_value::<ReadSequenceRequest>(page).unwrap();
        let response = store
            .operations
            .read_sequence(parsed)
            .await
            .unwrap_or_else(|error| panic!("read sequence page {page_index}: {error}"));
        let body = serde_json::to_value(&response).unwrap();
        for node in body["Nodes"].as_array().unwrap() {
            match node["Name"].as_str().unwrap() {
                "parents" | "children" => {
                    let count = node["Invocations"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|invocation| {
                            invocation["Result"]["Query"]["Count"].as_u64().unwrap() as usize
                        })
                        .sum::<usize>();
                    if node["Name"] == "parents" {
                        parent_items += count;
                    } else {
                        child_items += count;
                    }
                }
                "grandchildren" => {
                    grandchild_items += node["Invocations"].as_array().unwrap().len()
                }
                name => panic!("unexpected node {name}"),
            }
        }
        token = response.next_sequence_token;
        if token.is_none() {
            break;
        }
    }
    assert!(token.is_none(), "read sequence did not finish");
    assert_eq!(parent_items, 2);
    assert_eq!(child_items, 4);
    assert_eq!(grandchild_items, 4);
    store.finish().await;
}

#[tokio::test]
async fn given_wide_query_invocations_when_response_is_bounded_then_each_prefix_resumes_exactly() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = unique_table_name();
        store
            .create_hash_range_table(table.clone(), storage_types::KeyAttributeType::S)
            .await;
        let payload = format!("{}\"雪\n", "x".repeat(1_100));
        for child in ["child-a", "child-b"] {
            let root = PutItemRequest::try_from(json!({
                "TableName": table.as_ref(),
                "Item": {"pk": {"S": "root"}, "sk": {"S": child}}
            }))
            .unwrap();
            store.operations.put_item(root).await.unwrap();
            for sort in ["a", "b"] {
                let leaf = PutItemRequest::try_from(json!({
                    "TableName": table.as_ref(),
                    "Item": {"pk": {"S": child}, "sk": {"S": sort}, "payload": {"S": payload}}
                }))
                .unwrap();
                store.operations.put_item(leaf).await.unwrap();
            }
        }

        let request = json!({
            "Nodes": [
                {"Name": "root", "Operation": {"Query": {
                    "TableName": table.as_ref(), "Limit": 4,
                    "KeyConditionExpression": "pk = :root",
                    "ExpressionAttributeValues": {":root": {"S": "root"}}
                }}},
                {"Name": "children", "Operation": {"Query": {
                    "TableName": table.as_ref(), "Limit": 4,
                    "KeyConditionExpression": "pk = :child",
                    "ExpressionAttributeValues": {":child": {"FromInput": "child"}}
                }}, "Inputs": {"child": {
                    "From": {"Node": "root", "Select": "$.Query.Items[*].sk"},
                    "Cardinality": "MANY", "OnMissing": "ERROR"
                }}, "Iterate": "child"}
            ],
            "Outputs": ["children"]
        });
        for (maximum, is_item_prefix) in [(3_400, false), (2_300, true)] {
            let mut page = request.clone();
            page["MaxResponseBytes"] = json!(maximum);
            let mut keys = Vec::new();
            let mut finished = false;
            for index in 0..5 {
                let response = store
                    .operations
                    .read_sequence(
                        serde_json::from_value::<ReadSequenceRequest>(page.clone()).unwrap(),
                    )
                    .await
                    .unwrap();
                assert!(serde_json::to_vec(&response).unwrap().len() <= maximum);
                let body = serde_json::to_value(&response).unwrap();
                let invocations = body["Nodes"][0]["Invocations"].as_array().unwrap();
                for invocation in invocations {
                    for row in invocation["Result"]["Query"]["Items"].as_array().unwrap() {
                        keys.push(format!(
                            "{}/{}",
                            row["pk"]["S"].as_str().unwrap(),
                            row["sk"]["S"].as_str().unwrap()
                        ));
                    }
                }
                if index == 0 {
                    let token = storage_types::decode_read_sequence_token(
                        response.next_sequence_token.as_deref().unwrap(),
                    )
                    .unwrap();
                    let query = &invocations[0]["Result"]["Query"];
                    assert_eq!(invocations.len(), 1);
                    assert_eq!(query["Count"], if is_item_prefix { 1 } else { 2 });
                    assert_eq!(query["ScannedCount"], 2);
                    assert_eq!(token.invocation_ordinal, Some(u32::from(!is_item_prefix)));
                    if is_item_prefix {
                        assert_eq!(
                            query["LastEvaluatedKey"],
                            json!({"pk": {"S": "child-a"}, "sk": {"S": "a"}})
                        );
                        assert_eq!(
                            serde_json::to_value(token.query_cursor).unwrap(),
                            query["LastEvaluatedKey"]
                        );
                    } else {
                        assert!(token.query_cursor.is_none());
                    }
                }
                let Some(token) = response.next_sequence_token else {
                    finished = true;
                    break;
                };
                page["NextSequenceToken"] = json!(token);
            }
            assert!(finished);
            assert_eq!(keys, ["child-a/a", "child-a/b", "child-b/a", "child-b/b"]);
        }

        let mut deferred = request.clone();
        deferred["Outputs"] = json!(["root", "children"]);
        deferred["MaxResponseBytes"] = json!(1_000);
        let response = store
            .operations
            .read_sequence(serde_json::from_value::<ReadSequenceRequest>(deferred).unwrap())
            .await
            .unwrap();
        assert!(serde_json::to_vec(&response).unwrap().len() <= 1_000);
        assert_eq!(response.nodes.len(), 1);
        assert_eq!(response.nodes[0].name, "root");
        let token = storage_types::decode_read_sequence_token(
            response.next_sequence_token.as_deref().unwrap(),
        )
        .unwrap();
        assert!(token.invocation_ordinal.is_none());
        assert!(token.query_cursor.is_none());

        let mut impossible = request;
        impossible["MaxResponseBytes"] = json!(200);
        let error = store
            .operations
            .read_sequence(serde_json::from_value::<ReadSequenceRequest>(impossible).unwrap())
            .await
            .expect_err("the first item cannot fit");
        assert!(
            error
                .to_string()
                .contains("ReadSequence response exceeds MaxResponseBytes")
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

async fn put_json(store: &TestStore, table: &str, item: serde_json::Value) {
    let request = PutItemRequest::try_from(json!({"TableName": table, "Item": item})).unwrap();
    store.operations.put_item(request).await.unwrap();
}

/// A bound Get key may spell a number differently from the stored item.
#[tokio::test]
async fn given_another_numeric_spelling_when_get_fans_out_then_each_invocation_has_its_item() {
    let store = TestStore::new().await;
    let parents = unique_table_name();
    let children = unique_table_name();
    for (table, key_type) in [
        (&parents, storage_types::KeyAttributeType::S),
        (&children, storage_types::KeyAttributeType::N),
    ] {
        store
            .operations
            .create_table(
                storage_types::CreateTableRequest::try_from(json!({
                    "TableName": table.as_ref(),
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": key_type},
                        {"AttributeName": "sk", "AttributeType": "S"}
                    ],
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "sk", "KeyType": "RANGE"}
                    ],
                    "BillingMode": "PAY_PER_REQUEST"
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    for sort in ["a", "b"] {
        put_json(
            &store,
            parents.as_ref(),
            json!({"pk": {"S": "group"}, "sk": {"S": sort}, "child": {"S": sort}}),
        )
        .await;
        put_json(
            &store,
            children.as_ref(),
            json!({"pk": {"N": "1"}, "sk": {"S": sort}}),
        )
        .await;
    }
    let request = serde_json::from_value::<ReadSequenceRequest>(json!({
        "Nodes": [
            {"Name": "parents", "Operation": {"Query": {
                "TableName": parents.as_ref(),
                "KeyConditionExpression": "pk = :pk",
                "ExpressionAttributeValues": {":pk": {"S": "group"}}
            }}},
            {"Name": "children", "Operation": {"Get": {
                "TableName": children.as_ref(),
                "Key": {"pk": {"N": "1.0"}, "sk": {"FromInput": "child"}}
            }},
            "Inputs": {"child": {
                "From": {"Node": "parents", "Select": "$.Query.Items[*].child"},
                "Cardinality": "MANY",
                "OnMissing": "SKIP"
            }},
            "Iterate": "child"}
        ],
        "Outputs": ["children"]
    }))
    .unwrap();
    let response = store.operations.read_sequence(request).await.unwrap();
    let body = serde_json::to_value(response).unwrap();
    let invocations = body["Nodes"][0]["Invocations"].as_array().unwrap();
    assert_eq!(invocations.len(), 2);
    assert!(
        invocations
            .iter()
            .all(|invocation| invocation["Result"]["Get"]["Item"]["pk"] == json!({"N": "1"})),
        "{body}"
    );
    store.finish().await;
}

/// A replayed parent page keeps the limit left over by the earlier roots.
#[tokio::test]
async fn given_a_budget_used_by_earlier_roots_when_a_parent_replays_then_the_token_stays_valid() {
    let store = TestStore::new().await;
    let earlier = unique_table_name();
    let parents = unique_table_name();
    let children = unique_table_name();
    store.create_hash_table(earlier.clone()).await;
    for table in [&parents, &children] {
        store
            .create_hash_range_table(table.clone(), storage_types::KeyAttributeType::S)
            .await;
    }
    for key in ["e1", "e2"] {
        put_json(&store, earlier.as_ref(), json!({"pk": {"S": key}})).await;
    }
    for (sort, keep, child) in [("a", "yes", "c1"), ("b", "no", "c2"), ("c", "yes", "c3")] {
        put_json(
            &store,
            parents.as_ref(),
            json!({"pk": {"S": "group"}, "sk": {"S": sort},
                "keep": {"S": keep}, "child": {"S": child}}),
        )
        .await;
    }
    for sort in ["x", "y"] {
        put_json(
            &store,
            children.as_ref(),
            json!({"pk": {"S": "c1"}, "sk": {"S": sort}}),
        )
        .await;
    }
    let get = |name: &str, key: &str| {
        json!({"Name": name, "Operation": {"Get": {
            "TableName": earlier.as_ref(), "Key": {"pk": {"S": key}}
        }}})
    };
    let request = json!({
        "MaxTotalReadItems": 4,
        "Nodes": [
            get("earlier1", "e1"),
            get("earlier2", "e2"),
            {"Name": "parents", "Operation": {"Query": {
                "TableName": parents.as_ref(),
                "KeyConditionExpression": "pk = :pk",
                "FilterExpression": "keep = :yes",
                "ExpressionAttributeValues": {":pk": {"S": "group"}, ":yes": {"S": "yes"}},
                "Limit": 4
            }}},
            {"Name": "children", "Operation": {"Query": {
                "TableName": children.as_ref(),
                "KeyConditionExpression": "pk = :child",
                "ExpressionAttributeValues": {":child": {"FromInput": "child"}},
                "Limit": 1
            }},
            "Inputs": {"child": {
                "From": {"Node": "parents", "Select": "$.Query.Items[*].child"},
                "Cardinality": "MANY",
                "OnMissing": "SKIP"
            }},
            "Iterate": "child"}
        ],
        "Outputs": ["earlier1", "earlier2", "parents", "children"]
    });
    let mut token = None;
    let mut child_items = 0;
    for page_index in 0..10 {
        let mut page = request.clone();
        if let Some(previous) = token.take() {
            page["NextSequenceToken"] = json!(previous);
        }
        let response = store
            .operations
            .read_sequence(serde_json::from_value::<ReadSequenceRequest>(page).unwrap())
            .await
            .unwrap_or_else(|error| panic!("read sequence page {page_index}: {error}"));
        let body = serde_json::to_value(&response).unwrap();
        for node in body["Nodes"].as_array().unwrap() {
            if node["Name"] == "children" {
                child_items += node["Invocations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|invocation| invocation["Result"]["Query"]["Count"].as_u64().unwrap())
                    .sum::<u64>();
            }
        }
        token = response.next_sequence_token;
        if token.is_none() {
            break;
        }
    }
    assert!(token.is_none(), "read sequence did not finish");
    assert_eq!(child_items, 2);
    store.finish().await;
}
