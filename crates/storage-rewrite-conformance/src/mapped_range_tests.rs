//! Compare the native mapper with the identical graph without a physical hint.
use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::json;
use storage_types::{CreateTableRequest, PutItemRequest, ReadSequenceRequest};

use super::{
    native_census_test_support::NativeCensus,
    test_support::{TestStore, unique_table_name},
};

#[tokio::test]
async fn given_two_pages_when_mapping_a_fixed_sort_then_only_bound_rows_are_consumed() {
    let census = NativeCensus::new();
    let store = TestStore::new_with_census(census.clone()).await;
    let outcome = AssertUnwindSafe(async {
        let name = unique_table_name();
        let table = name.as_ref();
        let definition = CreateTableRequest::try_from(json!({
            "TableName": table, "BillingMode":"PAY_PER_REQUEST","MaxIndexers":2,
            "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],
            "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]
        })).unwrap();
        store.operations.create_table(definition).await.unwrap();
        for id in ["A","B","C"] {
            let put = PutItemRequest::try_from(json!({
                "TableName":table,"Indexers":["absent","child"],
                "Item":{"pk":{"S":"root"},"sk":{"S":id},"child":{"S":id}}
            })).unwrap();
            store.operations.put_item(put).await.unwrap();
            for sort in ["META","META\0sibling"] {
                let put = PutItemRequest::try_from(json!({
                    "TableName":table,"Item":{"pk":{"S":id},"sk":{"S":sort}}
                })).unwrap();
                store.operations.put_item(put).await.unwrap();
            }
        }
        let mut request = serde_json::from_value::<ReadSequenceRequest>(json!({
            "Nodes":[
                {"Name":"parents","Operation":{"Query":{
                    "TableName":table,"Limit":2,"KeyConditionExpression":"pk = :pk",
                    "ExpressionAttributeValues":{":pk":{"S":"root"}}
                }}},
                {"Name":"children","Operation":{"Get":{
                    "TableName":table,"Key":{"pk":{"FromInput":"id"},"sk":{"S":"META"}}
                }},"Inputs":{"id":{
                    "From":{"Node":"parents","Select":"$.Query.Items[*].child"},
                    "MappedKeySource":{"AttributeName":"child","Indexer":1},
                    "Cardinality":"MANY","OnMissing":"SKIP"
                }},"Iterate":"id"}
            ],"Outputs":["parents","children"]
        })).unwrap();
        let mut ordinary = request.clone();
        ordinary.nodes[1].inputs.as_mut().unwrap().get_mut("id").unwrap().mapped_key_source = None;
        store.operations.read_sequence(ordinary.clone()).await.unwrap();
        for expected in [2, 1] {
            census.reset();
            let control = store.operations.read_sequence(ordinary.clone()).await.unwrap();
            let before = census.snapshot();
            census.reset();
            let actual = store.operations.read_sequence(request.clone()).await.unwrap();
            let after = census.snapshot();
            assert_eq!(json!(control.nodes), json!(actual.nodes));
            assert_eq!(actual.nodes[1].invocations.len(), expected);
            if cfg!(feature = "foundationdb") {
                println!("native counts parents={expected} keys={} -> {} waves={} -> {} mapped={} children={}", before.keys, after.keys, before.waves, after.waves, after.mapped_ranges, after.mapped_children);
                assert_eq!(after.begins, 1);
                assert_eq!(after.mapped_ranges, 1);
                // The KV page reads one lookahead root to distinguish a full
                // final page from a page with a continuation.
                assert_eq!(after.mapped_children, if expected == 2 { 3 } else { 1 });
                assert_eq!(before.primary_point_reads, expected as u64);
                assert_eq!(after.primary_point_reads, 0);
            }
            ordinary.next_sequence_token = control.next_sequence_token;
            request.next_sequence_token = actual.next_sequence_token;
            assert_eq!(request.next_sequence_token.is_some(), expected == 2);
        }
    }).catch_unwind().await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}
