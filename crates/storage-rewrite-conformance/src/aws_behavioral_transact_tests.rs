//! AWS emulator behavioural suite ports.
//!
//! Transactions, idempotency tokens, cancellation reasons and concurrent item
//! writes. Assertions retain the supported requests, errors and state checks
//! from the pinned AWS behavioral scripts.

use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering},
};

use serde_json::{Value, json};
use storage_provider::DynamoOperations;
use storage_rewrite_conformance::transaction_test_support::probed_store;
use storage_types::{
    CreateTableRequest, DeleteItemRequest, GetItemRequest, PutItemRequest, StorageError,
    TransactGetItemsRequest, UpdateItemRequest, UpdateTableRequest,
};
use tokio::sync::Barrier;

use crate::test_support::{TestStore, unique_table_name};

type Ops = Arc<dyn DynamoOperations>;
/// HTTP status and JSON body of a rejected call.
type Wire = (u16, Value);

const COERAL_VALIDATION: &str = "com.amazon.coral.validate#ValidationException";
const CCF_MESSAGE: &str = "The conditional request failed";
const IDEMPOTENT_MISMATCH: &str = "Specified idempotent token was used with different request \
                                   parameters within the idempotency window";
const NESTING_MESSAGE: &str = "Nesting Levels have exceeded supported limits: Attributes in the \
                               item have nested levels beyond supported limit";
const ITEM_LIMIT_BYTES: usize = 409_600;
const RACERS: usize = 8;

fn wire(error: StorageError) -> Wire {
    let (status, axum::Json(body)): (_, axum::Json<http_error::ErrorResponse>) =
        http_error::HttpApiError::from(error).into();
    (status.as_u16(), serde_json::to_value(body).unwrap())
}

macro_rules! call {
    ($ops:expr, $method:ident, $request:ty, $json:expr) => {
        call!(@decoded $ops, $method, <$request>::try_from($json))
    };
    (@decoded $ops:expr, $method:ident, $decoded:expr) => {{
        let request = match $decoded {
            Ok(request) => request,
            Err(message) => {
                return Err((
                    400,
                    json!({"__type": COERAL_VALIDATION, "message": message}),
                ));
            }
        };
        $ops.$method(request)
            .await
            .map(|response| serde_json::to_value(response).unwrap())
            .map_err(wire)
    }};
}

async fn tx_write(ops: &Ops, request: Value) -> Result<Value, Wire> {
    call!(
        @decoded ops,
        transact_write_items,
        storage_types::decode_transact_write_items(&serde_json::to_vec(&request).unwrap())
    )
}

async fn tx_get(ops: &Ops, request: Value) -> Result<Value, Wire> {
    call!(ops, transact_get_items, TransactGetItemsRequest, request)
}

async fn put_item(ops: &Ops, request: Value) -> Result<Value, Wire> {
    call!(ops, put_item, PutItemRequest, request)
}

async fn update_item(ops: &Ops, request: Value) -> Result<Value, Wire> {
    call!(ops, update_item, UpdateItemRequest, request)
}

async fn delete_item(ops: &Ops, request: Value) -> Result<Value, Wire> {
    call!(ops, delete_item, DeleteItemRequest, request)
}

async fn update_table(ops: &Ops, request: Value) -> Result<Value, Wire> {
    call!(ops, update_table, UpdateTableRequest, request)
}

async fn seed(ops: &Ops, table: &str, item: Value) {
    put_item(ops, json!({"TableName": table, "Item": item}))
        .await
        .unwrap_or_else(|error| panic!("seed put failed: {error:?}"));
}

/// The stored item, or `Value::Null` when absent.
async fn item(ops: &Ops, table: &str, key: Value) -> Value {
    let request = GetItemRequest::try_from(json!({
        "TableName": table, "Key": key, "ConsistentRead": true
    }))
    .unwrap();
    let response = ops.get_item(request).await.unwrap();
    serde_json::to_value(response).unwrap()["Item"].clone()
}

async fn pk_item(ops: &Ops, table: &str, pk: &str) -> Value {
    item(ops, table, json!({"pk": {"S": pk}})).await
}

async fn assert_small_table_keys(ops: &Ops, table: &str, expected: BTreeSet<String>) {
    let request = storage_types::ScanRequest::try_from(
        json!({"TableName": table, "ConsistentRead": true, "ProjectionExpression": "pk"}),
    )
    .unwrap();
    let response = serde_json::to_value(ops.scan(request).await.unwrap()).unwrap();
    assert!(
        response.get("LastEvaluatedKey").is_none(),
        "small fixture must fit one page"
    );
    let items = response["Items"].as_array().unwrap();
    assert_eq!(items.len(), expected.len());
    let actual = items
        .iter()
        .map(|item| item["pk"]["S"].as_str().unwrap().to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
}

fn name_of(table: &impl AsRef<str>) -> String {
    table.as_ref().to_owned()
}

/// Table with a string `pk` hash key.
async fn new_table(store: &TestStore) -> String {
    make_table(store, "pk", None, false).await
}

async fn make_table(store: &TestStore, hash: &str, range: Option<&str>, gsi: bool) -> String {
    let name = name_of(&unique_table_name());
    let mut attributes = vec![json!({"AttributeName": hash, "AttributeType": "S"})];
    let mut schema = vec![json!({"AttributeName": hash, "KeyType": "HASH"})];
    if let Some(range) = range {
        attributes.push(json!({"AttributeName": range, "AttributeType": "S"}));
        schema.push(json!({"AttributeName": range, "KeyType": "RANGE"}));
    }
    let mut request = json!({
        "TableName": name, "AttributeDefinitions": attributes, "KeySchema": schema,
        "BillingMode": "PAY_PER_REQUEST"
    });
    if gsi {
        request["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"AttributeName": "gpk", "AttributeType": "S"}));
        request["GlobalSecondaryIndexes"] = json!([{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]);
    }
    store
        .operations
        .create_table(CreateTableRequest::try_from(request).unwrap())
        .await
        .unwrap();
    name
}

fn s(value: &str) -> Value {
    json!({"S": value})
}

fn n(value: impl ToString) -> Value {
    json!({"N": value.to_string()})
}

fn message(error: &Wire) -> &str {
    error.1["message"]
        .as_str()
        .or_else(|| error.1["Message"].as_str())
        .unwrap_or_else(|| panic!("error body has no message: {}", error.1))
}

fn assert_error(error: &Wire, name: &str, expected: &str) {
    assert_eq!(error.0, 400, "{:?}", error.1);
    assert_eq!(
        error.1["__type"],
        format!("com.amazonaws.dynamodb.v20120810#{name}")
    );
    assert_eq!(message(error), expected);
}

fn assert_validation(error: &Wire, expected: &str) {
    assert_eq!(error.0, 400, "{:?}", error.1);
    assert_eq!(error.1["__type"], COERAL_VALIDATION);
    assert_eq!(message(error), expected);
    assert!(
        error.1.get("CancellationReasons").is_none(),
        "a top-level validation error carries no CancellationReasons"
    );
}

fn assert_ccf(error: &Wire) {
    assert_error(error, "ConditionalCheckFailedException", CCF_MESSAGE);
}

fn cancelled_message(codes: &[&str]) -> String {
    format!(
        "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
        codes.join(", ")
    )
}

/// Cancellation with exactly these reason codes; reason messages are checked
/// only where `Some`.
fn assert_cancelled(error: &Wire, reasons: &[(&str, Option<&str>)]) {
    let codes = reasons.iter().map(|(code, _)| *code).collect::<Vec<_>>();
    assert_error(
        error,
        "TransactionCanceledException",
        &cancelled_message(&codes),
    );
    let actual = error.1["CancellationReasons"].as_array().unwrap();
    assert_eq!(actual.len(), reasons.len(), "{:?}", error.1);
    for (actual, (code, text)) in actual.iter().zip(reasons) {
        assert_eq!(actual["Code"], *code, "{:?}", error.1);
        if let Some(text) = text {
            assert_eq!(actual["Message"], *text, "{:?}", error.1);
        }
    }
}

fn reason_codes(error: &Wire) -> Vec<String> {
    error.1["CancellationReasons"]
        .as_array()
        .unwrap_or_else(|| panic!("no CancellationReasons: {:?}", error.1))
        .iter()
        .map(|reason| reason["Code"].as_str().unwrap().to_owned())
        .collect()
}

/// Run `work(index)` for every index with all calls started together.
async fn race<F, Fut>(count: usize, work: F) -> Vec<Result<Value, Wire>>
where
    F: Fn(usize) -> Fut,
    Fut: std::future::Future<Output = Result<Value, Wire>> + Send + 'static,
{
    let barrier = Arc::new(Barrier::new(count));
    let tasks = (0..count)
        .map(|index| {
            let barrier = Arc::clone(&barrier);
            let call = work(index);
            tokio::spawn(async move {
                barrier.wait().await;
                call.await
            })
        })
        .collect::<Vec<_>>();
    let mut outcomes = Vec::with_capacity(count);
    for task in tasks {
        outcomes.push(task.await.unwrap());
    }
    outcomes
}

fn winners(outcomes: &[Result<Value, Wire>]) -> Vec<usize> {
    outcomes
        .iter()
        .enumerate()
        .filter(|(_, outcome)| outcome.is_ok())
        .map(|(index, _)| index)
        .collect()
}

fn losers(outcomes: &[Result<Value, Wire>]) -> Vec<(usize, &Wire)> {
    outcomes
        .iter()
        .enumerate()
        .filter_map(|(index, outcome)| outcome.as_ref().err().map(|error| (index, error)))
        .collect()
}

/// Pseudo-random text (splitmix64), incompressible enough to exceed native
/// value limits after LZ4.
fn filler(seed: u64, length: usize) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut state = seed;
    let mut out = String::with_capacity(length);
    while out.len() < length {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        for shift in (0..60).step_by(6) {
            if out.len() < length {
                out.push(char::from(ALPHABET[((z >> shift) & 63) as usize]));
            }
        }
    }
    out
}

/// DynamoDB item size of a `pk` + `data` item: attribute names plus values.
fn data_item_size(pk: &str, data_len: usize) -> usize {
    "pk".len() + pk.len() + "data".len() + data_len
}

fn data_item(pk: &str, data_len: usize, seed: u64) -> Value {
    json!({"pk": s(pk), "data": s(&filler(seed, data_len))})
}

fn nested(levels: usize) -> Value {
    let mut value = s("leaf");
    for _ in 0..levels {
        value = json!({"M": {"n": value}});
    }
    value
}

fn put_member(table: &str, item: Value) -> Value {
    json!({"Put": {"TableName": table, "Item": item}})
}

// ---------------------------------------------------------------------------
// Idempotency tokens
// ---------------------------------------------------------------------------

/// AWS behavioural: check_conc_ddb_optimistic_cancelled_token_is_not_burned.py
#[tokio::test]
async fn given_cancelled_first_use_when_token_retries_then_commits_once_and_refreshed_version_mismatches()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(
        ops,
        &table,
        json!({"pk": s("acct"), "version": n(1), "n": n(0)}),
    )
    .await;
    let request = |expected: u32| {
        json!({"ClientRequestToken": "cancelled-token", "TransactItems": [
            {"Update": {
                "TableName": table, "Key": {"pk": s("acct")},
                "UpdateExpression": "SET version = :next ADD n :one",
                "ConditionExpression": "version = :expected",
                "ExpressionAttributeValues": {
                    ":expected": n(expected), ":next": n(expected + 1), ":one": n(1)}
            }},
            put_member(&table, json!({"pk": s("receipt")}))
        ]})
    };
    let state = || async {
        let acct = pk_item(ops, &table, "acct").await;
        let receipt = !pk_item(ops, &table, "receipt").await.is_null();
        (acct["version"].clone(), acct["n"].clone(), receipt)
    };

    let error = tx_write(ops, request(2)).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert_eq!(state().await, (n(1), n(0), false));

    update_item(
        ops,
        json!({
            "TableName": table, "Key": {"pk": s("acct")}, "UpdateExpression": "SET version = :v",
            "ExpressionAttributeValues": {":v": n(2)}
        }),
    )
    .await
    .unwrap();
    tx_write(ops, request(2))
        .await
        .expect("a cancelled use does not burn the token");
    assert_eq!(state().await, (n(3), n(1), true));

    tx_write(ops, request(2))
        .await
        .expect("replay of a committed token");
    assert_eq!(state().await, (n(3), n(1), true), "replay applies nothing");

    let error = tx_write(ops, request(3)).await.unwrap_err();
    assert_error(
        &error,
        "IdempotentParameterMismatchException",
        IDEMPOTENT_MISMATCH,
    );
    assert_eq!(state().await, (n(3), n(1), true));
    store.finish().await;
}

/// AWS behavioural: check_transact_write_idempotency_mismatch.py
/// AWS behavioural:
/// check_transact_write_items_client_token_idempotent_mismatch_rejected.py
///
/// The existing
/// `given_committed_token_when_transaction_changes_then_mismatch_response_and_state_remain`
/// asserts aux's own message; AWS's text is asserted here.
#[tokio::test]
async fn given_committed_token_when_put_changes_then_aws_mismatch_message_and_original_item_remain()
{
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let request = |pk: &str, v: u32| {
        json!({"ClientRequestToken": "idem-token", "TransactItems": [
            put_member(&table, json!({"pk": s(pk), "v": n(v)}))
        ]})
    };
    tx_write(ops, request("idem-m1", 1)).await.unwrap();

    let error = tx_write(ops, request("idem-m2", 1)).await.unwrap_err();
    assert_error(
        &error,
        "IdempotentParameterMismatchException",
        IDEMPOTENT_MISMATCH,
    );
    assert!(pk_item(ops, &table, "idem-m2").await.is_null());
    assert_eq!(
        pk_item(ops, &table, "idem-m1").await,
        json!({"pk": s("idem-m1"), "v": n(1)})
    );

    // Same key, different content under the same token is refused too.
    let error = tx_write(ops, request("idem-m1", 2)).await.unwrap_err();
    assert_error(
        &error,
        "IdempotentParameterMismatchException",
        IDEMPOTENT_MISMATCH,
    );
    assert_eq!(
        pk_item(ops, &table, "idem-m1").await,
        json!({"pk": s("idem-m1"), "v": n(1)})
    );

    tx_write(ops, request("idem-m1", 1))
        .await
        .expect("identical replay is a no-op");
    assert_eq!(
        pk_item(ops, &table, "idem-m1").await,
        json!({"pk": s("idem-m1"), "v": n(1)})
    );
    store.finish().await;
}

/// AWS behavioural:
/// check_conc_ddb_optimistic_token_fingerprint_covers_return_options_rejected.
/// py
///
/// Capacity values are not asserted (capacity is unsupported). Changing
/// `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics` is kept as an
/// explicit gap check on the token fingerprint.
#[tokio::test]
async fn given_committed_token_when_return_options_change_then_mismatch_and_add_applies_once() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("ctr"), "n": n(0)})).await;
    let request = |extra: Value| {
        let mut request = json!({"ClientRequestToken": "fingerprint-token", "TransactItems": [
            {"Update": {
                "TableName": table, "Key": {"pk": s("ctr")}, "UpdateExpression": "ADD n :one",
                "ExpressionAttributeValues": {":one": n(1)}
            }}
        ]});
        for (name, value) in extra.as_object().unwrap() {
            request[name] = value.clone();
        }
        request
    };
    let count = || async { pk_item(ops, &table, "ctr").await["n"].clone() };

    tx_write(ops, request(json!({"ReturnConsumedCapacity": "TOTAL"})))
        .await
        .unwrap();
    assert_eq!(count().await, n(1));
    tx_write(ops, request(json!({"ReturnConsumedCapacity": "TOTAL"})))
        .await
        .expect("exact replay succeeds");
    assert_eq!(count().await, n(1), "exact replay does not re-apply");

    let error = tx_write(ops, request(json!({"ReturnConsumedCapacity": "NONE"})))
        .await
        .unwrap_err();
    assert_error(
        &error,
        "IdempotentParameterMismatchException",
        IDEMPOTENT_MISMATCH,
    );
    assert_eq!(count().await, n(1));

    let error = tx_write(
        ops,
        request(json!({"ReturnConsumedCapacity": "TOTAL", "ReturnItemCollectionMetrics": "SIZE"})),
    )
    .await
    .unwrap_err();
    assert_error(
        &error,
        "IdempotentParameterMismatchException",
        IDEMPOTENT_MISMATCH,
    );
    assert_eq!(count().await, n(1));

    let mut fresh = request(json!({}));
    fresh["ClientRequestToken"] = json!("fingerprint-token-fresh");
    tx_write(ops, fresh).await.unwrap();
    assert_eq!(count().await, n(2), "a fresh token applies the ADD again");
    store.finish().await;
}

// ---------------------------------------------------------------------------
// Concurrent item writes
// ---------------------------------------------------------------------------

/// AWS behavioural: check_conc_ddb_optimistic_delete_race_losers_see_no_item.py
#[tokio::test]
async fn given_eight_version_guarded_deletes_when_racing_then_one_deleter_and_losers_see_no_item() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let seeded = json!({"pk": s("lease"), "version": n(3), "holder": s("seed")});
    seed(ops, &table, seeded.clone()).await;
    let delete = |expected: u32| {
        json!({
            "TableName": table, "Key": {"pk": s("lease")},
            "ConditionExpression": "version = :expected",
            "ExpressionAttributeValues": {":expected": n(expected)},
            "ReturnValues": "ALL_OLD", "ReturnValuesOnConditionCheckFailure": "ALL_OLD"
        })
    };

    let control = delete_item(ops, delete(2)).await.unwrap_err();
    assert_ccf(&control);
    assert_eq!(
        control.1["Item"], seeded,
        "a live item rides on the refusal"
    );
    assert_eq!(pk_item(ops, &table, "lease").await, seeded);

    let outcomes = race(RACERS, |_| {
        let ops = Arc::clone(&store.operations);
        let request = delete(3);
        async move { delete_item(&ops, request).await }
    })
    .await;
    let won = winners(&outcomes);
    assert_eq!(won.len(), 1, "exactly one caller deletes the item");
    assert_eq!(outcomes[won[0]].as_ref().unwrap()["Attributes"], seeded);
    let lost = losers(&outcomes);
    assert_eq!(lost.len(), RACERS - 1);
    for (_, error) in lost {
        assert_ccf(error);
        assert!(
            error.1.get("Item").is_none(),
            "no ALL_OLD image of a deleted item"
        );
    }
    assert!(pk_item(ops, &table, "lease").await.is_null());
    store.finish().await;
}

/// AWS behavioural:
/// check_conc_ddb_optimistic_loser_all_old_is_winner_post_image_rejected.py
#[tokio::test]
async fn given_eight_version_guarded_updates_when_racing_then_loser_item_is_winner_post_image() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(
        ops,
        &table,
        json!({"pk": s("cart"), "version": n(0), "writer": s("seed")}),
    )
    .await;
    let update = |expected: u32, me: &str, all_old: bool, all_new: bool| {
        let mut request = json!({
            "TableName": table, "Key": {"pk": s("cart")},
            "UpdateExpression": "SET version = :next, writer = :me",
            "ConditionExpression": "version = :expected",
            "ExpressionAttributeValues": {
                ":expected": n(expected), ":next": n(expected + 1), ":me": s(me)}
        });
        if all_old {
            request["ReturnValuesOnConditionCheckFailure"] = json!("ALL_OLD");
        }
        if all_new {
            request["ReturnValues"] = json!("ALL_NEW");
        }
        request
    };
    let ids = (0..RACERS).map(|i| format!("w{i}")).collect::<Vec<_>>();
    let outcomes = race(RACERS, |index| {
        let ops = Arc::clone(&store.operations);
        let request = update(0, &ids[index], true, true);
        async move { update_item(&ops, request).await }
    })
    .await;
    let won = winners(&outcomes);
    assert_eq!(won.len(), 1);
    let post_image = outcomes[won[0]].as_ref().unwrap()["Attributes"].clone();
    assert_eq!(
        post_image,
        json!({"pk": s("cart"), "version": n(1), "writer": s(&ids[won[0]])})
    );
    let lost = losers(&outcomes);
    assert_eq!(lost.len(), RACERS - 1);
    for (_, error) in &lost {
        assert_ccf(error);
        assert_eq!(error.1["Item"], post_image);
    }

    let bare = update_item(ops, update(0, "stale-no-param", false, false))
        .await
        .unwrap_err();
    assert_ccf(&bare);
    assert!(bare.1.get("Item").is_none(), "no parameter, no Item");
    assert_eq!(
        pk_item(ops, &table, "cart").await,
        post_image,
        "refusals change nothing"
    );

    // Each loser retries from the image it holds, never reading.
    let mut last = String::new();
    for (index, error) in lost {
        let mut held = error.1["Item"].clone();
        let mut landed = false;
        for _ in 0..2 {
            let version: u32 = held["version"]["N"].as_str().unwrap().parse().unwrap();
            match update_item(ops, update(version, &ids[index], true, false)).await {
                Ok(_) => {
                    landed = true;
                    break;
                }
                Err(error) => {
                    assert_ccf(&error);
                    held = error.1["Item"].clone();
                    assert!(!held.is_null(), "retry refusal carries the current item");
                }
            }
        }
        assert!(
            landed,
            "{} could not land from its ALL_OLD image",
            ids[index]
        );
        last = ids[index].clone();
    }
    let final_item = pk_item(ops, &table, "cart").await;
    assert_eq!(final_item["version"], n(RACERS));
    assert_eq!(final_item["writer"], s(&last));
    store.finish().await;
}

/// AWS behavioural: check_conc_ddb_optimistic_put_race_winner_payload_intact.py
#[tokio::test]
async fn given_version_guarded_puts_when_racing_over_rounds_then_item_holds_only_winner_attributes()
{
    const ROUNDS: usize = 4;
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(
        ops,
        &table,
        json!({
            "pk": s("doc"), "version": n(0), "writer": s("seed"), "only_seed": s("seed")
        }),
    )
    .await;
    for round in 0..ROUNDS {
        let ids = (0..RACERS)
            .map(|i| format!("r{round}w{i}"))
            .collect::<Vec<_>>();
        let outcomes = race(RACERS, |index| {
            let ops = Arc::clone(&store.operations);
            let me = ids[index].clone();
            let request = json!({
                "TableName": table,
                "Item": {"pk": s("doc"), "version": n(round + 1), "writer": s(&me),
                         format!("only_{me}"): s(&me)},
                "ConditionExpression": "version = :expected",
                "ExpressionAttributeValues": {":expected": n(round)}
            });
            async move { put_item(&ops, request).await }
        })
        .await;
        let won = winners(&outcomes);
        assert_eq!(won.len(), 1, "round {round}: one winner");
        for (_, error) in losers(&outcomes) {
            assert_ccf(error);
        }
        let stored = pk_item(ops, &table, "doc").await;
        let attributes = stored
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        let expected = ["pk", "version", "writer"]
            .into_iter()
            .map(str::to_owned)
            .chain([format!("only_{}", ids[won[0]])])
            .collect::<BTreeSet<_>>();
        assert_eq!(attributes, expected, "round {round}");
        assert_eq!(stored["writer"], s(&ids[won[0]]));
        assert_eq!(stored["version"], n(round + 1));
    }
    assert_eq!(pk_item(ops, &table, "doc").await["version"], n(ROUNDS));
    store.finish().await;
}

/// AWS behavioural:
/// check_conc_ddb_optimistic_version_race_one_winner_per_round.py
#[tokio::test]
async fn given_version_guarded_updates_when_racing_over_rounds_then_history_equals_winners() {
    const ROUNDS: usize = 5;
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(
        ops,
        &table,
        json!({
            "pk": s("account"), "version": n(0), "writer": s("seed"), "history": {"L": []}
        }),
    )
    .await;
    let mut history = Vec::new();
    for round in 0..ROUNDS {
        let ids = (0..RACERS)
            .map(|i| format!("r{round}-w{i}"))
            .collect::<Vec<_>>();
        let outcomes = race(RACERS, |index| {
            let ops = Arc::clone(&store.operations);
            let request = json!({
                "TableName": table, "Key": {"pk": s("account")},
                "UpdateExpression":
                    "SET version = :next, writer = :me, history = list_append(history, :me_l)",
                "ConditionExpression": "version = :expected",
                "ExpressionAttributeValues": {
                    ":expected": n(round), ":next": n(round + 1), ":me": s(&ids[index]),
                    ":me_l": {"L": [s(&ids[index])]}}
            });
            async move { update_item(&ops, request).await }
        })
        .await;
        let won = winners(&outcomes);
        assert_eq!(won.len(), 1, "round {round}: one winner");
        for (_, error) in losers(&outcomes) {
            assert_ccf(error);
        }
        let stored = pk_item(ops, &table, "account").await;
        assert_eq!(stored["version"], n(round + 1));
        assert_eq!(stored["writer"], s(&ids[won[0]]));
        history.push(ids[won[0]].clone());
    }
    let stored = pk_item(ops, &table, "account").await;
    assert_eq!(stored["version"], n(ROUNDS));
    let recorded = stored["history"]["L"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["S"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(recorded, history);
    store.finish().await;
}

/// AWS behavioural:
/// check_conc_ddb_optimistic_transact_race_cancelled_leaves_no_partial_write.py
#[tokio::test]
async fn given_eight_transactions_on_version_guarded_item_when_racing_then_cancelled_ones_write_nothing()
 {
    const ROUNDS: usize = 3;
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("shared"), "version": n(0)})).await;
    let request = |expected: u64, private: &str| {
        json!({"TransactItems": [
            {"Update": {
                "TableName": table, "Key": {"pk": s("shared")},
                "UpdateExpression": "SET version = :next, last_tx = :me",
                "ConditionExpression": "version = :expected",
                "ExpressionAttributeValues": {
                    ":expected": n(expected), ":next": n(expected + 1), ":me": s(private)}
            }},
            {"Put": {"TableName": table, "Item": {"pk": s(private)},
                     "ConditionExpression": "attribute_not_exists(pk)"}},
            {"ConditionCheck": {"TableName": table,
                                "Key": {"pk": s(&format!("anchor-{private}"))},
                                "ConditionExpression": "attribute_exists(pk)"}}
        ]})
    };
    let version = || async {
        let stored = pk_item(ops, &table, "shared").await;
        stored["version"]["N"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };

    seed(ops, &table, json!({"pk": s("anchor-private-control")})).await;
    tx_write(ops, request(0, "private-control"))
        .await
        .expect("uncontended control commits");
    let mut commits = 1;
    for round in 0..ROUNDS {
        let expected = version().await;
        let privates = (0..RACERS)
            .map(|i| format!("private-r{round}-t{i}"))
            .collect::<Vec<_>>();
        for private in &privates {
            seed(ops, &table, json!({"pk": s(&format!("anchor-{private}"))})).await;
        }
        let outcomes = race(RACERS, |index| {
            let ops = Arc::clone(&store.operations);
            let request = request(expected, &privates[index]);
            async move { tx_write(&ops, request).await }
        })
        .await;
        let won = winners(&outcomes);
        assert!(won.len() <= 1, "round {round}: at most one commit");
        for (index, error) in losers(&outcomes) {
            let codes = reason_codes(error);
            assert_eq!(codes.len(), 3, "positional reasons");
            assert_ne!(codes[0], "None", "the contended slot names its failure");
            assert_eq!(&codes[1..], ["None", "None"]);
            assert_error(
                error,
                "TransactionCanceledException",
                &cancelled_message(&codes.iter().map(String::as_str).collect::<Vec<_>>()),
            );
            assert!(pk_item(ops, &table, &privates[index]).await.is_null());
        }
        commits += won.len() as u64;
        if let Some(&winner) = won.first() {
            assert_eq!(
                pk_item(ops, &table, "shared").await["last_tx"],
                s(&privates[winner])
            );
        }
        assert_eq!(version().await, commits);
    }
    store.finish().await;
}

/// AWS behavioural: check_plain_write_racing_a_transaction_rejected.py
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_plain_updates_and_transactions_on_one_key_when_racing_then_refusals_are_conflicts_and_counter_is_exact()
 {
    const ROUNDS: usize = 5;
    const TRANSACTORS: usize = 3;
    const PLAIN: usize = 3;
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("CONTENDED"), "hits": n(0)})).await;
    let bump = json!({
        "TableName": table, "Key": {"pk": s("CONTENDED")}, "UpdateExpression": "ADD hits :one",
        "ExpressionAttributeValues": {":one": n(1)}
    });
    let mut accepted = 0;
    for _ in 0..ROUNDS {
        let outcomes = race(TRANSACTORS + PLAIN, |index| {
            let ops = Arc::clone(&store.operations);
            let bump = bump.clone();
            async move {
                if index < TRANSACTORS {
                    tx_write(&ops, json!({"TransactItems": [{"Update": bump}]})).await
                } else {
                    update_item(&ops, bump).await
                }
            }
        })
        .await;
        accepted += winners(&outcomes).len();
        for (index, error) in losers(&outcomes) {
            if index < TRANSACTORS {
                assert_error(
                    error,
                    "TransactionCanceledException",
                    &cancelled_message(&["TransactionConflict"]),
                );
            } else {
                assert_eq!(
                    error.1["__type"],
                    "com.amazonaws.dynamodb.v20120810#TransactionConflictException",
                    "{:?}",
                    error.1
                );
            }
        }
    }
    assert_eq!(pk_item(ops, &table, "CONTENDED").await["hits"], n(accepted));
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_conflict_reason_is_transaction_conflict.py
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_overlapping_two_item_transactions_when_racing_then_cancellations_name_transaction_conflict_on_shared_slot()
 {
    const TRANSACTIONS: usize = 12;
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("shared"), "hits": n(0)})).await;
    let outcomes = race(TRANSACTIONS, |index| {
        let ops = Arc::clone(&store.operations);
        let request = json!({"TransactItems": [
            {"Update": {"TableName": table, "Key": {"pk": s("shared")},
                        "UpdateExpression": "ADD hits :one",
                        "ExpressionAttributeValues": {":one": n(1)}}},
            put_member(&table, json!({"pk": s(&format!("own-{index}"))}))
        ]});
        async move { tx_write(&ops, request).await }
    })
    .await;
    // Zero cancellations is allowed; the shared counter equals the commits.
    for (_, error) in losers(&outcomes) {
        assert_cancelled(
            error,
            &[
                (
                    "TransactionConflict",
                    Some("Transaction is ongoing for the item"),
                ),
                ("None", None),
            ],
        );
    }
    assert_eq!(
        pk_item(ops, &table, "shared").await["hits"],
        n(winners(&outcomes).len())
    );
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_skew_on_absent_keys_never_commits_both.py
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_two_transactions_checking_each_others_absent_key_when_racing_then_never_both_commit()
{
    const ROUNDS: usize = 6;
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let mut commits = 0;
    for round in 0..ROUNDS {
        let keys = [format!("x-{round:02}"), format!("y-{round:02}")];
        let outcomes = race(2, |index| {
            let ops = Arc::clone(&store.operations);
            let request = json!({"TransactItems": [
                {"ConditionCheck": {"TableName": table, "Key": {"pk": s(&keys[1 - index])},
                                    "ConditionExpression": "attribute_not_exists(pk)"}},
                put_member(&table, json!({"pk": s(&keys[index])}))
            ]});
            async move { tx_write(&ops, request).await }
        })
        .await;
        assert!(
            !losers(&outcomes).is_empty(),
            "round {round}: both transactions committed"
        );
        commits += winners(&outcomes).len();
        for (index, outcome) in outcomes.iter().enumerate() {
            let stored = pk_item(ops, &table, &keys[index]).await;
            match outcome {
                Ok(_) => assert_eq!(stored, json!({"pk": s(&keys[index])})),
                Err(error) => {
                    let codes = reason_codes(error);
                    assert_eq!(codes.len(), 2);
                    assert!(codes.iter().all(|code| {
                        ["None", "ConditionalCheckFailed", "TransactionConflict"]
                            .contains(&code.as_str())
                    }));
                    assert!(codes.iter().any(|code| code != "None"));
                    assert_error(
                        error,
                        "TransactionCanceledException",
                        &cancelled_message(&codes.iter().map(String::as_str).collect::<Vec<_>>()),
                    );
                    assert!(stored.is_null(), "a cancelled Put is not stored");
                }
            }
        }
    }
    assert!(commits >= ROUNDS, "every round has at least one commit");
    store.finish().await;
}

/// AWS behavioural: check_e2e_order_fulfillment_concurrent_stock_contention.py
#[tokio::test]
async fn given_one_unit_of_stock_when_two_settlements_race_then_one_fulfils_and_loser_is_cancelled()
{
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(
        ops,
        &table,
        json!({"pk": s("STOCK#sku-scarce"), "quantity": n(1)}),
    )
    .await;
    let orders = ["ORDER#A", "ORDER#B"];
    let reservations = ["RESERVATION#A", "RESERVATION#B"];
    for index in 0..2 {
        seed(
            ops,
            &table,
            json!({
                "pk": s(orders[index]), "status": s("RESERVED"), "sku": s("STOCK#sku-scarce")
            }),
        )
        .await;
        seed(ops, &table, json!({
            "pk": s(reservations[index]), "order": s(orders[index]), "qty": n(1), "status": s("HELD")
        }))
        .await;
    }
    let outcomes = race(2, |index| {
        let ops = Arc::clone(&store.operations);
        let request = json!({"TransactItems": [
            {"Update": {
                "TableName": table, "Key": {"pk": s("STOCK#sku-scarce")},
                "UpdateExpression": "SET quantity = quantity - :qty",
                "ConditionExpression": "quantity >= :qty",
                "ExpressionAttributeValues": {":qty": n(1)}}},
            {"Update": {
                "TableName": table, "Key": {"pk": s(orders[index])},
                "UpdateExpression": "SET #s = :new_status",
                "ConditionExpression": "#s = :expected_status",
                "ExpressionAttributeNames": {"#s": "status"},
                "ExpressionAttributeValues": {
                    ":new_status": s("FULFILLED"), ":expected_status": s("RESERVED")}}},
            {"Delete": {"TableName": table, "Key": {"pk": s(reservations[index])},
                        "ConditionExpression": "attribute_exists(pk)"}}
        ]});
        async move { tx_write(&ops, request).await }
    })
    .await;
    let won = winners(&outcomes);
    assert_eq!(won.len(), 1, "exactly one settlement commits");
    let (winner, loser) = (won[0], 1 - won[0]);
    let error = outcomes[loser].as_ref().unwrap_err();
    assert_eq!(
        error.1["__type"],
        "com.amazonaws.dynamodb.v20120810#TransactionCanceledException"
    );
    assert!(message(error).starts_with(
        "Transaction cancelled, please refer cancellation reasons for specific reasons ["
    ));
    assert_eq!(
        pk_item(ops, &table, orders[winner]).await["status"],
        s("FULFILLED")
    );
    assert!(pk_item(ops, &table, reservations[winner]).await.is_null());
    assert_eq!(
        pk_item(ops, &table, "STOCK#sku-scarce").await["quantity"],
        n(0)
    );
    assert_eq!(
        pk_item(ops, &table, orders[loser]).await["status"],
        s("RESERVED")
    );
    assert_eq!(
        pk_item(ops, &table, reservations[loser]).await["status"],
        s("HELD")
    );
    store.finish().await;
}

/// AWS behavioural: check_e2e_order_fulfillment_conditional_workflow.py
#[tokio::test]
async fn given_reservation_and_status_change_when_settlement_transaction_runs_then_stock_order_and_reservation_are_consistent()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(
        ops,
        &table,
        json!({"pk": s("STOCK#sku-1"), "quantity": n(5)}),
    )
    .await;
    seed(
        ops,
        &table,
        json!({"pk": s("ORDER#1"), "status": s("PENDING"), "sku": s("STOCK#sku-1")}),
    )
    .await;
    put_item(ops, json!({
        "TableName": table,
        "Item": {"pk": s("RESERVATION#1"), "order": s("ORDER#1"), "qty": n(2), "status": s("HELD")},
        "ConditionExpression": "attribute_not_exists(pk)"
    }))
    .await
    .unwrap();
    update_item(ops, json!({
        "TableName": table, "Key": {"pk": s("ORDER#1")},
        "UpdateExpression": "SET #s = :new_status", "ConditionExpression": "#s = :expected_status",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": {":new_status": s("RESERVED"), ":expected_status": s("PENDING")}
    }))
    .await
    .unwrap();
    tx_write(ops, json!({"TransactItems": [
        {"Update": {
            "TableName": table, "Key": {"pk": s("STOCK#sku-1")},
            "UpdateExpression": "SET quantity = quantity - :qty",
            "ConditionExpression": "quantity >= :qty", "ExpressionAttributeValues": {":qty": n(2)}}},
        {"Update": {
            "TableName": table, "Key": {"pk": s("ORDER#1")},
            "UpdateExpression": "SET #s = :new_status",
            "ConditionExpression": "#s = :expected_status",
            "ExpressionAttributeNames": {"#s": "status"},
            "ExpressionAttributeValues": {
                ":new_status": s("FULFILLED"), ":expected_status": s("RESERVED")}}},
        {"Delete": {"TableName": table, "Key": {"pk": s("RESERVATION#1")},
                    "ConditionExpression": "attribute_exists(pk)"}}
    ]}))
    .await
    .unwrap();
    assert_eq!(
        pk_item(&store.operations, &table, "STOCK#sku-1").await["quantity"],
        n(3)
    );
    assert_eq!(
        pk_item(&store.operations, &table, "ORDER#1").await["status"],
        s("FULFILLED")
    );
    assert!(
        pk_item(&store.operations, &table, "RESERVATION#1")
            .await
            .is_null()
    );
    store.finish().await;
}

// ---------------------------------------------------------------------------
// TransactGetItems
// ---------------------------------------------------------------------------

/// AWS behavioural:
/// check_transact_get_items_aggregate_size_over_4mb_rejected.py
#[tokio::test]
async fn given_items_over_4mb_in_aggregate_when_transact_get_runs_then_validation_error_and_under_limit_returns_whole()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let items = (0..11u64)
        .map(|i| data_item(&format!("big-{i:02}"), 390 * 1024, 100 + i))
        .collect::<Vec<_>>();
    for item in &items {
        seed(ops, &table, item.clone()).await;
    }
    let gets = |count: usize| {
        json!({"TransactItems": items[..count].iter().map(|item| {
            json!({"Get": {"TableName": table, "Key": {"pk": item["pk"]}}})
        }).collect::<Vec<_>>()})
    };
    let response = tx_get(ops, gets(10))
        .await
        .expect("10 items stay under 4 MB");
    let responses = response["Responses"].as_array().unwrap();
    assert_eq!(responses.len(), 10);
    for (response, item) in responses.iter().zip(&items) {
        assert_eq!(response["Item"], *item);
    }

    let error = tx_get(ops, gets(11)).await.unwrap_err();
    assert_validation(&error, "Payload in response is too large.");
    let last = items.last().unwrap();
    assert_eq!(item(ops, &table, json!({"pk": last["pk"]})).await, *last);
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_get_items_at_the_100_item_cap_across_two_tables.py
#[tokio::test]
async fn given_hundred_gets_alternating_two_tables_when_transact_get_runs_then_responses_follow_request_order()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let tables = [new_table(&store).await, new_table(&store).await];
    let mut members = Vec::new();
    for i in 0..100usize {
        let table = &tables[i % 2];
        let key = json!({"pk": s(&format!("k{i}"))});
        seed(ops, table, json!({"pk": key["pk"], "slot": n(i)})).await;
        members.push(json!({"Get": {"TableName": table, "Key": key}}));
    }
    let response = tx_get(ops, json!({"TransactItems": members}))
        .await
        .unwrap();
    let responses = response["Responses"].as_array().unwrap();
    assert_eq!(responses.len(), 100);
    for (i, entry) in responses.iter().enumerate() {
        assert_eq!(entry["Item"]["slot"], n(i), "slot {i}");
    }
    store.finish().await;
}

/// AWS behavioural: check_transact_get_items_never_observes_a_torn_transfer.py
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_concurrent_transfers_when_transact_get_reads_then_every_read_sums_to_total() {
    const MOVES: usize = 10;
    const READS: usize = 10;
    const AMOUNT: u32 = 10;
    const TOTAL: u32 = 100;
    const ATTEMPTS: usize = 500;
    let store = TestStore::new().await;
    let table = new_table(&store).await;
    for name in ["A", "B"] {
        seed(
            &store.operations,
            &table,
            json!({"pk": s(name), "bal": n(TOTAL / 2)}),
        )
        .await;
    }
    let writer = {
        let (ops, table) = (Arc::clone(&store.operations), table.clone());
        tokio::spawn(async move {
            let mut failures = Vec::new();
            for i in 0..MOVES {
                let (src, dst) = if i % 2 == 0 { ("A", "B") } else { ("B", "A") };
                let mut done = false;
                for _ in 0..ATTEMPTS {
                    let request = json!({"TransactItems": [
                        {"Update": {"TableName": table, "Key": {"pk": s(src)},
                                    "UpdateExpression": "SET bal = bal - :d",
                                    "ConditionExpression": "bal >= :d",
                                    "ExpressionAttributeValues": {":d": n(AMOUNT)}}},
                        {"Update": {"TableName": table, "Key": {"pk": s(dst)},
                                    "UpdateExpression": "SET bal = bal + :d",
                                    "ExpressionAttributeValues": {":d": n(AMOUNT)}}}
                    ]});
                    match tx_write(&ops, request).await {
                        Ok(_) => {
                            done = true;
                            break;
                        }
                        Err(error) => {
                            let cancelled = error.1["__type"]
                                == "com.amazonaws.dynamodb.v20120810#TransactionCanceledException";
                            if !cancelled
                                || reason_codes(&error)
                                    .contains(&"ConditionalCheckFailed".to_owned())
                            {
                                failures.push(format!("{src}->{dst}: {:?}", error.1));
                                done = true;
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    }
                }
                if !done {
                    failures.push(format!("{src}->{dst}: still conflicting"));
                }
            }
            failures
        })
    };
    let reader = {
        let (ops, table) = (Arc::clone(&store.operations), table.clone());
        tokio::spawn(async move {
            let mut pairs = Vec::new();
            for _ in 0..READS {
                for _ in 0..ATTEMPTS {
                    let request = json!({"TransactItems": [
                        {"Get": {"TableName": table, "Key": {"pk": s("A")}}},
                        {"Get": {"TableName": table, "Key": {"pk": s("B")}}}
                    ]});
                    match tx_get(&ops, request).await {
                        Ok(response) => {
                            let balance = |slot: usize| -> u32 {
                                response["Responses"][slot]["Item"]["bal"]["N"]
                                    .as_str()
                                    .unwrap()
                                    .parse()
                                    .unwrap()
                            };
                            pairs.push((balance(0), balance(1)));
                            break;
                        }
                        Err(error) => {
                            assert_eq!(
                                error.1["__type"],
                                "com.amazonaws.dynamodb.v20120810#TransactionCanceledException"
                            );
                            tokio::task::yield_now().await;
                        }
                    }
                }
            }
            pairs
        })
    };
    let failures = writer.await.unwrap();
    let pairs = reader.await.unwrap();
    assert!(failures.is_empty(), "writer failures: {failures:?}");
    assert_eq!(pairs.len(), READS);
    let torn = pairs
        .iter()
        .filter(|(a, b)| a + b != TOTAL)
        .collect::<Vec<_>>();
    assert!(torn.is_empty(), "torn reads: {torn:?}");
    let ops = &store.operations;
    assert_eq!(pk_item(ops, &table, "A").await["bal"], n(TOTAL / 2));
    assert_eq!(pk_item(ops, &table, "B").await["bal"], n(TOTAL / 2));
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_get_items_top_level_vs_cancellation_error_class.py
#[tokio::test]
async fn given_bad_table_projection_or_key_when_transact_get_runs_then_error_class_matches_defect()
{
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = make_table(&store, "pk", Some("sk"), false).await;
    let missing = name_of(&unique_table_name());
    seed(
        ops,
        &table,
        json!({"pk": s("item1"), "sk": s("main"), "color": s("blue")}),
    )
    .await;
    let key = json!({"pk": s("item1"), "sk": s("main")});
    let valid = json!({"Get": {"TableName": table, "Key": key}});

    let control = tx_get(ops, json!({"TransactItems": [valid]}))
        .await
        .unwrap();
    assert_eq!(control["Responses"][0]["Item"]["color"], s("blue"));

    let error = tx_get(
        ops,
        json!({"TransactItems": [
            valid, {"Get": {"TableName": missing, "Key": key}}
        ]}),
    )
    .await
    .unwrap_err();
    assert_error(
        &error,
        "ResourceNotFoundException",
        "Requested resource not found",
    );
    assert!(error.1.get("CancellationReasons").is_none());

    let error = tx_get(
        ops,
        json!({"TransactItems": [
            {"Get": {"TableName": table, "Key": key, "ProjectionExpression": "color AND"}}
        ]}),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        "Invalid ProjectionExpression: Syntax error; token: \"AND\", near: \"color AND\"",
    );

    let error = tx_get(
        ops,
        json!({"TransactItems": [
            valid, {"Get": {"TableName": table, "Key": {"pk": s("item1")}}}
        ]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            (
                "ValidationError",
                Some("The provided key element does not match the schema"),
            ),
        ],
    );

    let projected = tx_get(
        ops,
        json!({"TransactItems": [
            {"Get": {"TableName": table, "Key": key, "ProjectionExpression": "absent"}}
        ]}),
    )
    .await
    .unwrap();
    assert!(projected["Responses"][0].get("Item").is_none());
    store.finish().await;
}

// ---------------------------------------------------------------------------
// TransactWriteItems: cancellation reasons and atomicity
// ---------------------------------------------------------------------------

/// AWS behavioural:
/// check_transact_update_condition_needs_item_cancels_the_passing_sibling.py
#[tokio::test]
async fn given_update_condition_needing_absent_item_when_transaction_runs_then_passing_sibling_is_cancelled_and_standalone_creates_nothing()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("sibling"), "count": n(10)})).await;
    let absent_update = json!({
        "TableName": table, "Key": {"pk": s("absent")}, "UpdateExpression": "SET seen = :one",
        "ConditionExpression": "score > :zero",
        "ExpressionAttributeValues": {":one": n(1), ":zero": n(0)}
    });
    let error = tx_write(ops, json!({"TransactItems": [
        {"Update": absent_update},
        {"Update": {"TableName": table, "Key": {"pk": s("sibling")},
                    "UpdateExpression": "SET #c = #c + :one", "ConditionExpression": "#c = :ten",
                    "ExpressionAttributeNames": {"#c": "count"},
                    "ExpressionAttributeValues": {":one": n(1), ":ten": n(10)}}}
    ]}))
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert_eq!(pk_item(ops, &table, "sibling").await["count"], n(10));

    let error = update_item(ops, absent_update).await.unwrap_err();
    assert_ccf(&error);
    assert!(pk_item(ops, &table, "absent").await.is_null());
    store.finish().await;
}

/// AWS behavioural: check_transact_write_all_or_nothing.py
#[tokio::test]
async fn given_put_first_and_failing_put_condition_when_transaction_runs_then_nothing_is_written() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("tw-existing"), "v": n(1)})).await;
    let error = tx_write(
        ops,
        json!({"TransactItems": [
            put_member(&table, json!({"pk": s("tw-new"), "v": n(1)})),
            {"Put": {"TableName": table, "Item": {"pk": s("tw-existing"), "v": n(2)},
                     "ConditionExpression": "attribute_not_exists(pk)"}}
        ]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ],
    );
    assert!(pk_item(ops, &table, "tw-new").await.is_null());
    assert_eq!(pk_item(ops, &table, "tw-existing").await["v"], n(1));

    tx_write(
        ops,
        json!({"TransactItems": [
            put_member(&table, json!({"pk": s("tw-new"), "v": n(1)})),
            put_member(&table, json!({"pk": s("tw-other"), "v": n(1)}))
        ]}),
    )
    .await
    .unwrap();
    assert!(!pk_item(ops, &table, "tw-new").await.is_null());
    assert!(!pk_item(ops, &table, "tw-other").await.is_null());
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_delete_with_failed_condition_cancels_other_deletes_too.
/// py
#[tokio::test]
async fn given_three_deletes_when_middle_condition_fails_then_none_apply_and_unconditioned_control_removes_all()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let items = ["d1", "d2", "d3"].map(|pk| json!({"pk": s(pk), "v": n(1)}));
    for item in &items {
        seed(ops, &table, item.clone()).await;
    }
    let error = tx_write(
        ops,
        json!({"TransactItems": [
            {"Delete": {"TableName": table, "Key": {"pk": s("d1")}}},
            {"Delete": {"TableName": table, "Key": {"pk": s("d2")},
                        "ConditionExpression": "attribute_not_exists(pk)"}},
            {"Delete": {"TableName": table, "Key": {"pk": s("d3")}}}
        ]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    for (pk, item) in ["d1", "d2", "d3"].iter().zip(&items) {
        assert_eq!(pk_item(ops, &table, pk).await, *item);
    }

    tx_write(
        ops,
        json!({"TransactItems": [
            {"Delete": {"TableName": table, "Key": {"pk": s("d1")}}},
            {"Delete": {"TableName": table, "Key": {"pk": s("d3")}}}
        ]}),
    )
    .await
    .unwrap();
    assert!(pk_item(ops, &table, "d1").await.is_null());
    assert!(pk_item(ops, &table, "d3").await.is_null());
    assert_eq!(pk_item(ops, &table, "d2").await, items[1]);
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_update_attribute_not_exists_upserts.py
#[tokio::test]
async fn given_update_with_attribute_not_exists_when_key_absent_then_item_is_created_and_replay_cancels()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let request = json!({"TransactItems": [
        {"Update": {"TableName": table, "Key": {"pk": s("upsert")},
                    "UpdateExpression": "SET a = :a, b = :b",
                    "ConditionExpression": "attribute_not_exists(pk)",
                    "ExpressionAttributeValues": {":a": s("one"), ":b": n(2)}}},
        put_member(&table, json!({"pk": s("sibling"), "v": n(1)}))
    ]});
    tx_write(ops, request.clone()).await.unwrap();
    let created = json!({"pk": s("upsert"), "a": s("one"), "b": n(2)});
    assert_eq!(pk_item(ops, &table, "upsert").await, created);
    assert_eq!(
        pk_item(ops, &table, "sibling").await,
        json!({"pk": s("sibling"), "v": n(1)})
    );

    let error = tx_write(ops, request).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert_eq!(pk_item(ops, &table, "upsert").await, created);
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_stale_version_update_cancels_its_companion_put.py
#[tokio::test]
async fn given_stale_version_guard_when_transaction_runs_then_companion_put_is_cancelled_and_current_version_commits_both()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = make_table(&store, "id", None, false).await;
    let account = json!({"id": s("account-7"), "version": n(41), "balance": n(100)});
    seed(ops, &table, account.clone()).await;
    let entry_key = json!({"id": s("ledger-7-42")});
    let transfer = |expected: u32| {
        json!({"TransactItems": [
            {"Update": {
                "TableName": table, "Key": {"id": s("account-7")},
                "UpdateExpression": "SET version = version + :one, balance = balance - :amt",
                "ConditionExpression": "version = :v",
                "ExpressionAttributeValues": {":one": n(1), ":amt": n(30), ":v": n(expected)}}},
            {"Put": {"TableName": table, "Item": {"id": s("ledger-7-42"), "amount": n(30)},
                     "ConditionExpression": "attribute_not_exists(id)"}}
        ]})
    };
    let entry = || item(ops, &table, entry_key.clone());
    let acct = || item(ops, &table, json!({"id": s("account-7")}));

    for stale in [40, 42] {
        let error = tx_write(ops, transfer(stale)).await.unwrap_err();
        assert_cancelled(
            &error,
            &[
                ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
                ("None", None),
            ],
        );
        assert_eq!(acct().await, account);
        assert!(entry().await.is_null());
    }
    tx_write(ops, transfer(41)).await.unwrap();
    let committed = json!({"id": s("account-7"), "version": n(42), "balance": n(70)});
    let ledger = json!({"id": s("ledger-7-42"), "amount": n(30)});
    assert_eq!(acct().await, committed);
    assert_eq!(entry().await, ledger);

    let error = tx_write(ops, transfer(41)).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ],
    );
    assert_eq!(acct().await, committed);
    assert_eq!(entry().await, ledger);
    store.finish().await;
}

/// AWS behavioural: check_transact_write_multi_table_atomicity.py
#[tokio::test]
async fn given_two_tables_when_condition_on_second_fails_then_first_table_put_rolls_back() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let (table_a, table_b) = (new_table(&store).await, new_table(&store).await);
    seed(ops, &table_b, json!({"pk": s("row-b"), "v": s("1")})).await;
    let request = |put: &str| {
        json!({"TransactItems": [
            put_member(&table_a, json!({"pk": s(put)})),
            {"Update": {"TableName": table_b, "Key": {"pk": s("row-b")},
                        "UpdateExpression": "SET v = :two", "ConditionExpression": "v = :one",
                        "ExpressionAttributeValues": {":one": s("1"), ":two": s("2")}}}
        ]})
    };
    tx_write(ops, request("row-a-1")).await.unwrap();
    assert!(!pk_item(ops, &table_a, "row-a-1").await.is_null());
    assert_eq!(pk_item(ops, &table_b, "row-b").await["v"], s("2"));

    let error = tx_write(ops, request("row-a-new")).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ],
    );
    assert!(pk_item(ops, &table_a, "row-a-new").await.is_null());
    assert_eq!(pk_item(ops, &table_b, "row-b").await["v"], s("2"));
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_parenthesized_conditions_apply_and_cancel.py
#[tokio::test]
async fn given_parenthesized_conditions_when_transaction_runs_then_they_apply_and_failures_cancel_all()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let seeds = [
        json!({"pk": s("tw-put"), "status": s("pending"), "qty": n(5)}),
        json!({"pk": s("tw-update"), "status": s("active"), "qty": n(10)}),
        json!({"pk": s("tw-delete"), "status": s("ready"), "qty": n(0)}),
        json!({"pk": s("tw-check"), "status": s("checked"), "qty": n(1)}),
    ];
    for seeded in &seeds {
        seed(ops, &table, seeded.clone()).await;
    }
    let names = json!({"#s": "status"});
    tx_write(ops, json!({"TransactItems": [
        {"Put": {"TableName": table,
                 "Item": {"pk": s("tw-put"), "status": s("done"), "qty": n(99)},
                 "ConditionExpression": "(#s = :s) AND (qty = :q)",
                 "ExpressionAttributeNames": names,
                 "ExpressionAttributeValues": {":s": s("pending"), ":q": n(5)}}},
        {"Update": {"TableName": table, "Key": {"pk": s("tw-update")},
                    "UpdateExpression": "SET qty = :newq",
                    "ConditionExpression": "(#s = :s AND qty = :q)",
                    "ExpressionAttributeNames": names,
                    "ExpressionAttributeValues": {":s": s("active"), ":q": n(10), ":newq": n(20)}}},
        {"Delete": {"TableName": table, "Key": {"pk": s("tw-delete")},
                    "ConditionExpression": "(#s = :s AND (qty = :q))",
                    "ExpressionAttributeNames": names,
                    "ExpressionAttributeValues": {":s": s("ready"), ":q": n(0)}}},
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("tw-check")},
                            "ConditionExpression": "(#s = :s) AND (qty = :q)",
                            "ExpressionAttributeNames": names,
                            "ExpressionAttributeValues": {":s": s("checked"), ":q": n(1)}}}
    ]}))
    .await
    .unwrap();
    assert_eq!(
        pk_item(ops, &table, "tw-put").await,
        json!({"pk": s("tw-put"), "status": s("done"), "qty": n(99)})
    );
    assert_eq!(
        pk_item(ops, &table, "tw-update").await,
        json!({"pk": s("tw-update"), "status": s("active"), "qty": n(20)})
    );
    assert!(pk_item(ops, &table, "tw-delete").await.is_null());
    assert_eq!(pk_item(ops, &table, "tw-check").await, seeds[3]);

    let error = tx_write(ops, json!({"TransactItems": [
        put_member(&table, json!({"pk": s("tw-neg-put")})),
        {"Update": {"TableName": table, "Key": {"pk": s("tw-update")},
                    "UpdateExpression": "SET qty = :newq",
                    "ConditionExpression": "(#s = :s AND (qty = :q))",
                    "ExpressionAttributeNames": names,
                    "ExpressionAttributeValues": {":s": s("active"), ":q": n(999), ":newq": n(1)}}}
    ]}))
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ],
    );
    assert!(pk_item(ops, &table, "tw-neg-put").await.is_null());
    assert_eq!(pk_item(ops, &table, "tw-update").await["qty"], n(20));
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_condition_non_orderable_literal_rejected.py
#[tokio::test]
async fn given_condition_ordering_against_bool_when_any_action_kind_runs_then_top_level_validation_and_false_condition_cancels()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let base = json!({"pk": s("p1"), "n": n(5)});
    seed(ops, &table, base.clone()).await;
    let bad = json!({":v": {"BOOL": true}});
    let key = json!({"pk": s("p1")});
    let other = put_member(&table, json!({"pk": s("p2"), "note": s("side")}));
    let actions = [
        json!({"Put": {"TableName": table, "Item": {"pk": s("p1"), "n": n(5), "note": s("put")},
                       "ConditionExpression": "n > :v", "ExpressionAttributeValues": bad}}),
        json!({"Delete": {"TableName": table, "Key": key, "ConditionExpression": "n > :v",
                          "ExpressionAttributeValues": bad}}),
        json!({"Update": {"TableName": table, "Key": key, "UpdateExpression": "SET note = :c",
                          "ConditionExpression": "n > :v",
                          "ExpressionAttributeValues": {":v": {"BOOL": true}, ":c": s("update")}}}),
        json!({"ConditionCheck": {"TableName": table, "Key": key, "ConditionExpression": "n > :v",
                                  "ExpressionAttributeValues": bad}}),
    ];
    for action in actions {
        let error = tx_write(ops, json!({"TransactItems": [action, other]}))
            .await
            .unwrap_err();
        assert_validation(
            &error,
            "Invalid ConditionExpression: Incorrect operand type for operator or function; \
             operator or function: >, operand type: BOOL",
        );
    }
    assert_eq!(pk_item(ops, &table, "p1").await, base);
    assert!(pk_item(ops, &table, "p2").await.is_null());

    let error = tx_write(
        ops,
        json!({"TransactItems": [{"ConditionCheck": {
        "TableName": table, "Key": key, "ConditionExpression": "n > :v",
        "ExpressionAttributeValues": {":v": n(9)}}}]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(&error, &[("ConditionalCheckFailed", Some(CCF_MESSAGE))]);

    tx_write(
        ops,
        json!({"TransactItems": [
            {"Update": {"TableName": table, "Key": key, "UpdateExpression": "SET note = :c",
                        "ConditionExpression": "n > :v",
                        "ExpressionAttributeValues": {":v": n(0), ":c": s("update")}}},
            other
        ]}),
    )
    .await
    .unwrap();
    assert_eq!(pk_item(ops, &table, "p1").await["note"], s("update"));
    assert!(!pk_item(ops, &table, "p2").await.is_null());
    store.finish().await;
}

// ---------------------------------------------------------------------------
// TransactWriteItems: validation before cancellation
// ---------------------------------------------------------------------------

/// AWS behavioural:
/// check_transact_write_items_condition_expression_defects_match_putitem_message.
/// py
#[tokio::test]
async fn given_malformed_put_condition_when_transaction_runs_then_message_is_putitem_message_minus_prefix()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    tx_write(
        ops,
        json!({"TransactItems": [{"Put": {
        "TableName": table, "Item": {"pk": s("control")},
        "ConditionExpression": "attribute_not_exists(pk)"}}]}),
    )
    .await
    .unwrap();
    assert!(!pk_item(ops, &table, "control").await.is_null());

    let over_4kb = format!(
        "attribute_exists(pk){}",
        " ".repeat(4097 - "attribute_exists(pk)".len())
    );
    let prefix = "1 validation error detected: ";
    let defects = [
        (
            "empty",
            String::new(),
            "Invalid ConditionExpression: The expression can not be empty;",
        ),
        (
            "malformed",
            "attribute_exists((".to_owned(),
            "Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"(\"",
        ),
        (
            "over-4kb",
            over_4kb,
            "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;",
        ),
    ];
    for (label, expression, expected) in defects {
        let put_key = format!("single-{label}");
        let error = put_item(
            ops,
            json!({
                "TableName": table, "Item": {"pk": s(&put_key)}, "ConditionExpression": expression
            }),
        )
        .await
        .unwrap_err();
        assert_validation(&error, &format!("{prefix}{expected}"));

        let tx_key = format!("transact-{label}");
        let error = tx_write(
            ops,
            json!({"TransactItems": [{"Put": {
            "TableName": table, "Item": {"pk": s(&tx_key)}, "ConditionExpression": expression}}]}),
        )
        .await
        .unwrap_err();
        assert_validation(&error, expected);
        for key in [put_key, tx_key] {
            assert!(
                pk_item(ops, &table, &key).await.is_null(),
                "{key} was written"
            );
        }
    }
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_first_fatal_defect_reported_depends_on_defect_class.
/// py
#[tokio::test]
async fn given_two_defects_in_one_transaction_when_listed_in_either_order_then_defect_class_decides_which_is_reported()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let missing = name_of(&unique_table_name());
    seed(ops, &table, json!({"pk": s("existing"), "v": n(1)})).await;
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, json!({"pk": s("control")}))]}),
    )
    .await
    .unwrap();

    let unused = json!({"Update": {
        "TableName": table, "Key": {"pk": s("existing")}, "UpdateExpression": "SET v = v + :inc",
        "ExpressionAttributeValues": {":inc": n(1), ":unused": n(99)}}});
    let missing_table = put_member(&missing, json!({"pk": s("x")}));
    let unused_message =
        "Value provided in ExpressionAttributeValues unused in expressions: keys: {:unused}";
    for members in [[&missing_table, &unused], [&unused, &missing_table]] {
        let error = tx_write(ops, json!({"TransactItems": members}))
            .await
            .unwrap_err();
        assert_validation(&error, unused_message);
    }

    let malformed = json!({"ConditionCheck": {
        "TableName": table, "Key": {"pk": s("cc-key")},
        "ConditionExpression": "attribute_exists(pk AND"}});
    let deep = put_member(&table, json!({"pk": s("deep33"), "blob": nested(33)}));
    let error = tx_write(ops, json!({"TransactItems": [malformed, deep]}))
        .await
        .unwrap_err();
    assert_validation(
        &error,
        "Invalid ConditionExpression: Syntax error; token: \"AND\", near: \"pk AND\"",
    );
    let error = tx_write(ops, json!({"TransactItems": [deep, malformed]}))
        .await
        .unwrap_err();
    assert_validation(&error, NESTING_MESSAGE);
    assert!(pk_item(ops, &table, "deep33").await.is_null());
    assert_eq!(pk_item(ops, &table, "existing").await["v"], n(1));
    assert_small_table_keys(
        ops,
        &table,
        ["control".to_owned(), "existing".to_owned()]
            .into_iter()
            .collect(),
    )
    .await;
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_nesting_violation_is_top_level_validation_not_cancellation.
/// py
#[tokio::test]
async fn given_33_level_item_or_set_value_when_transaction_runs_then_top_level_validation_and_nothing_lands()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let existing = json!({"pk": s("existing"), "v": n(1)});
    seed(ops, &table, existing.clone()).await;
    let sibling = {
        let table = &table;
        move || put_member(table, json!({"pk": s("new")}))
    };

    let error = tx_write(
        ops,
        json!({"TransactItems": [
            put_member(&table, json!({"pk": s("deep"), "blob": nested(32)})), sibling()
        ]}),
    )
    .await
    .unwrap_err();
    assert_validation(&error, NESTING_MESSAGE);

    let error = tx_write(
        ops,
        json!({"TransactItems": [
            {"Update": {"TableName": table, "Key": {"pk": s("existing")},
                        "UpdateExpression": "SET blob = :deep",
                        "ExpressionAttributeValues": {":deep": nested(32)}}},
            sibling()
        ]}),
    )
    .await
    .unwrap_err();
    assert_validation(&error, NESTING_MESSAGE);
    assert!(pk_item(ops, &table, "deep").await.is_null());
    assert!(pk_item(ops, &table, "new").await.is_null());
    assert_eq!(pk_item(ops, &table, "existing").await, existing);
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_put_condition_value_nesting_depth_rejected.py
#[tokio::test]
async fn given_33_level_condition_value_when_put_transaction_runs_then_top_level_validation_and_32_level_commits()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    seed(ops, &table, json!({"pk": s("sibling"), "ctr": n(1)})).await;
    let request = |key: &str, levels: usize| {
        json!({"TransactItems": [
            {"Put": {"TableName": table, "Item": {"pk": s(key)},
                     "ConditionExpression": "attribute_not_exists(pk) OR :v = :v",
                     "ExpressionAttributeValues": {":v": nested(levels)}}},
            {"Update": {"TableName": table, "Key": {"pk": s("sibling")},
                        "UpdateExpression": "ADD ctr :one",
                        "ExpressionAttributeValues": {":one": n(1)}}}
        ]})
    };
    let error = tx_write(ops, request("deep", 32)).await.unwrap_err();
    assert_validation(&error, NESTING_MESSAGE);
    assert!(pk_item(ops, &table, "deep").await.is_null());
    assert_eq!(pk_item(ops, &table, "sibling").await["ctr"], n(1));

    tx_write(ops, request("ok", 31))
        .await
        .expect("a 32-level value is accepted");
    assert!(!pk_item(ops, &table, "ok").await.is_null());
    assert_eq!(pk_item(ops, &table, "sibling").await["ctr"], n(2));
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_empty_index_key_validates_not_cancels.py
///
/// aux lacks the `IndexKey:` text of the Put message today.
#[tokio::test]
async fn given_empty_gsi_key_when_put_or_update_transaction_runs_then_top_level_validation_not_cancellation()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = make_table(&store, "pk", Some("sk"), true).await;
    let key = json!({"pk": s("b"), "sk": s("1")});
    let error = tx_write(
        ops,
        json!({"TransactItems": [put_member(
        &table, json!({"pk": s("b"), "sk": s("1"), "gpk": s("")}))]}),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        "One or more parameter values are not valid. A value specified for a secondary index key \
         is not supported. The AttributeValue for a key attribute cannot contain an empty string \
         value. IndexName: gsi1, IndexKey: gpk",
    );
    assert!(item(ops, &table, key.clone()).await.is_null());

    let error = tx_write(
        ops,
        json!({"TransactItems": [{"Update": {
        "TableName": table, "Key": key, "UpdateExpression": "SET gpk = :v",
        "ExpressionAttributeValues": {":v": s("")}}}]}),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        "One or more parameter values are not valid. The update expression attempted to update a \
         secondary index key to a value that is not supported. The AttributeValue for a key \
         attribute cannot contain an empty string value.",
    );
    assert!(item(ops, &table, key).await.is_null());
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_update_key_and_empty_index_key_rejections.py
///
/// aux quotes the attribute name in the key-update text today.
#[tokio::test]
async fn given_update_setting_key_or_empty_gsi_key_when_transaction_runs_then_key_cancels_and_empty_index_key_validates()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = make_table(&store, "pk", Some("sk"), true).await;
    let key = json!({"pk": s("item"), "sk": s("s1")});
    let original = json!({"pk": s("item"), "sk": s("s1"), "gpk": s("g1"), "val": n(1)});
    seed(ops, &table, original.clone()).await;

    let error = tx_write(
        ops,
        json!({"TransactItems": [{"Update": {
        "TableName": table, "Key": key, "UpdateExpression": "SET pk = :v",
        "ExpressionAttributeValues": {":v": s("other")}}}]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[(
            "ValidationError",
            Some(
                "One or more parameter values were invalid: Cannot update attribute pk. This \
                 attribute is part of the key",
            ),
        )],
    );

    let error = tx_write(
        ops,
        json!({"TransactItems": [{"Update": {
        "TableName": table, "Key": key, "UpdateExpression": "SET gpk = :e",
        "ExpressionAttributeValues": {":e": s("")}}}]}),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        "One or more parameter values are not valid. The update expression attempted to update a \
         secondary index key to a value that is not supported. The AttributeValue for a key \
         attribute cannot contain an empty string value.",
    );
    assert_eq!(item(ops, &table, key).await, original);
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_index_key_type_mismatch_cancels_not_validates.py
#[tokio::test]
async fn given_wrong_typed_gsi_key_when_put_transaction_runs_then_validation_error_cancels_it() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = make_table(&store, "pk", Some("sk"), true).await;
    let error = tx_write(
        ops,
        json!({"TransactItems": [put_member(
        &table, json!({"pk": s("a"), "sk": s("1"), "gpk": n(5)}))]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[(
            "ValidationError",
            Some(
                "One or more parameter values were invalid: Type mismatch for Index Key gpk \
                 Expected: S Actual: N IndexName: gsi1",
            ),
        )],
    );
    assert!(
        item(ops, &table, json!({"pk": s("a"), "sk": s("1")}))
            .await
            .is_null()
    );
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_wrong_typed_key_cancels_and_empty_put_key_validates.py
#[tokio::test]
async fn given_wrong_typed_key_when_delete_update_or_get_runs_then_validation_error_cancels_and_empty_put_key_validates()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let seeded = json!({"pk": s("seed"), "v": s("orig")});
    seed(ops, &table, seeded.clone()).await;
    let wrong = json!({"pk": n(1)});
    let update_seed = json!({"Update": {
        "TableName": table, "Key": {"pk": s("seed")}, "UpdateExpression": "SET v = :v",
        "ExpressionAttributeValues": {":v": s("changed")}}});
    let put_fresh = put_member(&table, json!({"pk": s("fresh"), "v": s("1")}));
    let key_mismatch = [
        ("None", None),
        (
            "ValidationError",
            Some("The provided key element does not match the schema"),
        ),
    ];

    let error = tx_write(
        ops,
        json!({"TransactItems": [
        update_seed, {"Delete": {"TableName": table, "Key": wrong}}]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(&error, &key_mismatch);
    let error = tx_write(
        ops,
        json!({"TransactItems": [
        put_fresh, {"Update": {"TableName": table, "Key": wrong, "UpdateExpression": "SET v = :v",
                               "ExpressionAttributeValues": {":v": s("x")}}}]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(&error, &key_mismatch);
    let error = tx_get(
        ops,
        json!({"TransactItems": [
        {"Get": {"TableName": table, "Key": {"pk": s("seed")}}},
        {"Get": {"TableName": table, "Key": wrong}}]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(&error, &key_mismatch);

    let error = tx_write(
        ops,
        json!({"TransactItems": [
        update_seed, put_member(&table, json!({"pk": s(""), "v": s("1")}))]}),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        "One or more parameter values are not valid. The AttributeValue for a key attribute \
         cannot contain an empty string value. Key: pk",
    );
    assert_eq!(pk_item(ops, &table, "seed").await, seeded);
    assert!(pk_item(ops, &table, "fresh").await.is_null());

    tx_write(ops, json!({"TransactItems": [update_seed, put_fresh]}))
        .await
        .unwrap();
    assert_eq!(pk_item(ops, &table, "seed").await["v"], s("changed"));
    assert_eq!(pk_item(ops, &table, "fresh").await["v"], s("1"));
    store.finish().await;
}

// ---------------------------------------------------------------------------
// TransactWriteItems: size limits
// ---------------------------------------------------------------------------

/// AWS behavioural: check_transact_write_aggregate_size_over_4mb_rejected.py
///
/// aux's text is 'Aggregate size of transaction write items exceeds 4 MB'.
#[tokio::test]
async fn given_eleven_390kb_puts_when_transaction_runs_then_aggregate_over_4mb_is_validation_and_two_items_commit()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let filler_len = 390 * 1024;
    let items = (0..11u64)
        .map(|i| data_item(&format!("big-{i:02}"), filler_len, 200 + i))
        .collect::<Vec<_>>();
    let aggregate = (0..11)
        .map(|i| data_item_size(&format!("big-{i:02}"), filler_len))
        .sum::<usize>();
    let error = tx_write(
        ops,
        json!({"TransactItems": items.iter()
        .map(|item| put_member(&table, item.clone())).collect::<Vec<_>>()}),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        &format!("Transaction payload size cannot exceed 4MB. Payload Size: {aggregate}"),
    );
    for item in &items {
        assert!(item_of(ops, &table, item).await.is_null());
    }

    tx_write(
        ops,
        json!({"TransactItems": items[..2].iter()
        .map(|item| put_member(&table, item.clone())).collect::<Vec<_>>()}),
    )
    .await
    .unwrap();
    for item in &items[..2] {
        assert_eq!(item_of(ops, &table, item).await, *item);
    }
    store.finish().await;
}

async fn item_of(ops: &Ops, table: &str, item: &Value) -> Value {
    self::item(ops, table, json!({"pk": item["pk"]})).await
}

/// AWS behavioural: check_transact_write_items_near_4mb_aggregate_commits.py
#[tokio::test]
async fn given_ten_350kb_puts_when_transaction_runs_then_all_commit_and_read_back_exactly() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let items = (0..10u64)
        .map(|i| data_item(&format!("near-{i:02}"), 350 * 1024, 300 + i))
        .collect::<Vec<_>>();
    tx_write(
        ops,
        json!({"TransactItems": items.iter()
        .map(|item| put_member(&table, item.clone())).collect::<Vec<_>>()}),
    )
    .await
    .unwrap();
    for item in &items {
        assert_eq!(item_of(ops, &table, item).await, *item);
    }
    store.finish().await;
}

/// AWS behavioural:
/// check_transact_write_items_put_and_update_accept_flat_409600_byte_item.py
///
/// The AWS case uses long generated keys. Its literal fits the assignment
/// limit, so only the finished item exceeds the limit and cancels the
/// transaction.
#[tokio::test]
async fn given_item_of_exactly_409600_bytes_when_put_or_update_transaction_runs_then_accepted_and_one_byte_more_cancels()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let put_pk = "limit-put";
    let put = data_item(put_pk, ITEM_LIMIT_BYTES - data_item_size(put_pk, 0), 400);
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, put.clone())]}),
    )
    .await
    .unwrap();
    assert_eq!(item_of(ops, &table, &put).await, put);

    let update_pk = "sim2real-behav-update-unique-key";
    seed(ops, &table, json!({"pk": s(update_pk), "data": s("start")})).await;
    let grow = |length: usize| {
        json!({"TransactItems": [{"Update": {
            "TableName": table, "Key": {"pk": s(update_pk)},
            "UpdateExpression": "SET #d = :v", "ExpressionAttributeNames": {"#d": "data"},
            "ExpressionAttributeValues": {":v": s(&filler(401, length))}}}]})
    };
    let exact = ITEM_LIMIT_BYTES - data_item_size(update_pk, 0);
    tx_write(ops, grow(exact)).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, update_pk).await,
        json!({"pk": s(update_pk), "data": s(&filler(401, exact))})
    );

    let over_pk = "sim2real-behav-over-unique-key";
    seed(ops, &table, json!({"pk": s(over_pk), "data": s("start")})).await;
    let error = tx_write(
        ops,
        json!({"TransactItems": [{"Update": {
        "TableName": table, "Key": {"pk": s(over_pk)},
        "UpdateExpression": "SET #d = :v", "ExpressionAttributeNames": {"#d": "data"},
        "ExpressionAttributeValues": {
            ":v": s(&filler(402, ITEM_LIMIT_BYTES + 1 - data_item_size(over_pk, 0)))}}}]}),
    )
    .await
    .unwrap_err();
    assert_error(
        &error,
        "TransactionCanceledException",
        &cancelled_message(&["ValidationError"]),
    );
    assert_eq!(reason_codes(&error), ["ValidationError"]);
    assert_eq!(pk_item(ops, &table, over_pk).await["data"], s("start"));
    store.finish().await;
}

// ---------------------------------------------------------------------------
// UpdateTable
// ---------------------------------------------------------------------------

/// AWS behavioural: check_disabling_a_stream_that_does_not_exist_rejected.py
///
/// aux accepts the disable silently today.
/// AWS behavioral mixed GSI/LSI script: retain GSI insertion, movement and
/// deletion.
#[tokio::test]
async fn given_transactional_indexed_items_when_put_update_delete_commit_then_gsi_partitions_show_exact_members()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = name_of(&unique_table_name());
    ops.create_table(CreateTableRequest::try_from(json!({
        "TableName": table, "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}, {"AttributeName": "gpk", "AttributeType": "S"}, {"AttributeName": "gsk", "AttributeType": "N"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
        "GlobalSecondaryIndexes": [{"IndexName": "by-g", "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}, {"AttributeName": "gsk", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}}]
    })).unwrap()).await.unwrap();
    let a = json!({"pk": s("p"), "sk": s("a"), "gpk": s("g1"), "gsk": n(1), "lsk": n(10)});
    let b = json!({"pk": s("p"), "sk": s("b"), "gpk": s("g1"), "gsk": n(2), "lsk": n(20)});
    let c = json!({"pk": s("p"), "sk": s("c"), "gpk": s("g1"), "gsk": n(3), "lsk": n(5)});
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, a.clone()), put_member(&table, b.clone())]}),
    )
    .await
    .unwrap();
    let query = |gpk: &str| {
        storage_types::QueryRequest::try_from(json!({"TableName": table, "IndexName": "by-g", "KeyConditionExpression": "gpk = :g", "ExpressionAttributeValues": {":g": s(gpk)}})).unwrap()
    };
    let expected = json!([a, b]);
    for attempt in 0..100 {
        let response = serde_json::to_value(ops.query(query("g1")).await.unwrap()).unwrap();
        if response["Items"] == expected {
            break;
        }
        assert!(attempt < 99, "initial GSI items: {response}");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    tx_write(ops, json!({"TransactItems": [
        {"Update": {"TableName": table, "Key": {"pk": s("p"), "sk": s("a")}, "UpdateExpression": "SET gpk = :g, lsk = :l", "ExpressionAttributeValues": {":g": s("g2"), ":l": n(30)}}},
        {"Delete": {"TableName": table, "Key": {"pk": s("p"), "sk": s("b")}}}, put_member(&table, c.clone())
    ]})).await.unwrap();
    let mut moved = a;
    moved["gpk"] = s("g2");
    moved["lsk"] = n(30);
    for (gpk, expected) in [("g1", json!([c])), ("g2", json!([moved]))] {
        for attempt in 0..100 {
            let response = serde_json::to_value(ops.query(query(gpk)).await.unwrap()).unwrap();
            if response["Items"] == expected {
                break;
            }
            assert!(attempt < 99, "moved GSI items: {response}");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
    assert_eq!(
        item(ops, &table, json!({"pk": s("p"), "sk": s("a")})).await,
        moved
    );
    assert!(
        item(ops, &table, json!({"pk": s("p"), "sk": s("b")}))
            .await
            .is_null()
    );
    assert_eq!(
        item(ops, &table, json!({"pk": s("p"), "sk": s("c")})).await,
        c
    );
    store.finish().await;
}

/// AWS behavioral: a malformed key suppresses other per-item cancellation
/// reasons.
#[tokio::test]
async fn given_transaction_schema_mismatch_when_other_actions_also_fail_then_only_bad_key_reason_remains()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let original = json!({"pk": s("typed"), "v": s("not-a-number")});
    seed(ops, &table, original.clone()).await;
    let condition = json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s("absent-target")}, "ConditionExpression": "attribute_exists(pk)"}});
    let runtime = json!({"Update": {"TableName": table, "Key": {"pk": s("typed")}, "UpdateExpression": "ADD v :inc", "ExpressionAttributeValues": {":inc": n(1)}}});
    let mismatch = json!({"Delete": {"TableName": table, "Key": {"pk": n(1)}}});
    for (index, (action, code, message)) in [
        (condition.clone(), "ConditionalCheckFailed", CCF_MESSAGE),
        (
            runtime.clone(),
            "ValidationError",
            "An operand in the update expression has an incorrect data type",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let error = tx_write(ops, json!({"TransactItems": [action, put_member(&table, json!({"pk": s(&format!("baseline-{index}"))}))]})).await.unwrap_err();
        assert_cancelled(&error, &[(code, Some(message)), ("None", None)]);
        assert!(
            pk_item(ops, &table, &format!("baseline-{index}"))
                .await
                .is_null()
        );
    }
    for (actions, bad_index) in [
        (vec![condition.clone(), mismatch.clone()], 1),
        (vec![mismatch.clone(), condition], 0),
        (vec![runtime, mismatch], 1),
    ] {
        let error = tx_write(ops, json!({"TransactItems": actions}))
            .await
            .unwrap_err();
        let mut reasons = [("None", None); 2];
        reasons[bad_index] = (
            "ValidationError",
            Some("The provided key element does not match the schema"),
        );
        assert_cancelled(&error, &reasons);
        assert_eq!(
            error.1["CancellationReasons"][1 - bad_index],
            json!({"Code": "None"})
        );
    }
    assert_eq!(pk_item(ops, &table, "typed").await, original);
    assert!(pk_item(ops, &table, "absent-target").await.is_null());
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, json!({"pk": s("control")}))]}),
    )
    .await
    .unwrap();
    assert_eq!(
        pk_item(ops, &table, "control").await,
        json!({"pk": s("control")})
    );
    assert_small_table_keys(
        ops,
        &table,
        ["typed".to_owned(), "control".to_owned()]
            .into_iter()
            .collect(),
    )
    .await;
    store.finish().await;
}

/// AWS behavioral: transactional placeholder-only actions succeed while
/// ordinary PutItem rejects them.
#[tokio::test]
async fn given_placeholder_maps_without_expressions_when_single_or_transactional_then_only_transactions_accept_them()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    for (field, extra) in [
        ("ExpressionAttributeNames", json!({"#n": "color"})),
        ("ExpressionAttributeValues", json!({":v": s("red")})),
    ] {
        let mut request = json!({"TableName": table, "Item": {"pk": s("single")}});
        request[field] = extra.clone();
        let error = put_item(ops, request).await.unwrap_err();
        assert_validation(
            &error,
            &format!(
                "1 validation error detected: {field} can only be specified when using expressions"
            ),
        );
        assert!(pk_item(ops, &table, "single").await.is_null());
        let original = json!({"pk": s(field), "color": s("blue")});
        let mut action = json!({"TableName": table, "Item": original});
        action[field] = extra.clone();
        tx_write(ops, json!({"TransactItems": [{"Put": action}]}))
            .await
            .unwrap();
        assert_eq!(pk_item(ops, &table, field).await, original);
        let mut action = json!({"TableName": table, "Key": {"pk": s(field)}});
        action[field] = extra;
        tx_write(ops, json!({"TransactItems": [{"Delete": action}]}))
            .await
            .unwrap();
        assert!(pk_item(ops, &table, field).await.is_null());
    }
    let full = json!({"pk": s("read"), "color": s("green"), "size": n(3)});
    seed(ops, &table, full.clone()).await;
    let response = tx_get(ops, json!({"TransactItems": [{"Get": {"TableName": table, "Key": {"pk": s("read")}, "ExpressionAttributeNames": {"#n": "color"}}}]})).await.unwrap();
    assert_eq!(response["Responses"], json!([{"Item": full}]));
    store.finish().await;
}

/// AWS behavioral: distinct Deletes, absent Deletes, duplicate targets and
/// multi-action members.
#[tokio::test]
async fn given_transactional_deletes_when_targets_are_distinct_or_duplicated_then_only_valid_operations_apply()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let survivor = json!({"pk": s("survivor"), "v": n(1)});
    seed(ops, &table, survivor.clone()).await;
    for key in ["a", "b", "c"] {
        seed(ops, &table, json!({"pk": s(key)})).await;
        assert_eq!(pk_item(ops, &table, key).await, json!({"pk": s(key)}));
    }
    let deletes =
        ["a", "b", "c"].map(|pk| json!({"Delete": {"TableName": table, "Key": {"pk": s(pk)}}}));
    tx_write(ops, json!({"TransactItems": deletes}))
        .await
        .unwrap();
    for key in ["a", "b", "c"] {
        assert!(pk_item(ops, &table, key).await.is_null());
    }
    assert_eq!(pk_item(ops, &table, "survivor").await, survivor);
    seed(ops, &table, json!({"pk": s("existing")})).await;
    assert!(pk_item(ops, &table, "ghost").await.is_null());
    assert_eq!(
        pk_item(ops, &table, "existing").await,
        json!({"pk": s("existing")})
    );
    let response = tx_write(
        ops,
        json!({"TransactItems": [
            {"Delete": {"TableName": table, "Key": {"pk": s("ghost")}}},
            {"Delete": {"TableName": table, "Key": {"pk": s("existing")}}}
        ]}),
    )
    .await
    .unwrap();
    assert_eq!(response, json!({}));
    assert!(pk_item(ops, &table, "ghost").await.is_null());
    assert!(pk_item(ops, &table, "existing").await.is_null());
    assert_eq!(pk_item(ops, &table, "survivor").await, survivor);
    let error = tx_write(ops, json!({"TransactItems": [put_member(&table, json!({"pk": s("duplicate")})), put_member(&table, json!({"pk": s("duplicate")}))]})).await.unwrap_err();
    assert_validation(
        &error,
        "Transaction request cannot include multiple operations on one item",
    );
    assert!(pk_item(ops, &table, "duplicate").await.is_null());
    let error = tx_write(ops, json!({"TransactItems": [put_member(&table, json!({"pk": s("a")})), {"Put": {"TableName": table, "Item": {"pk": s("b")}, "ConditionExpression": "attribute_not_exists(pk)", "ExpressionAttributeValues": {":unused": s("x")}}}]})).await.unwrap_err();
    assert_validation(
        &error,
        "Value provided in ExpressionAttributeValues unused in expressions: keys: {:unused}",
    );
    assert!(pk_item(ops, &table, "a").await.is_null());
    assert!(pk_item(ops, &table, "b").await.is_null());
    let error = tx_write(ops, json!({"TransactItems": [{"Update": {"TableName": table, "Key": {"pk": s("multi")}, "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": {":v": s("x")}}, "Delete": {"TableName": table, "Key": {"pk": s("multi")}}}]})).await.unwrap_err();
    assert_validation(
        &error,
        "TransactItems can only contain one of Check, Put, Update or Delete",
    );
    assert!(pk_item(ops, &table, "multi").await.is_null());
    assert_eq!(pk_item(ops, &table, "survivor").await, survivor);
    assert_small_table_keys(ops, &table, ["survivor".to_owned()].into_iter().collect()).await;
    store.finish().await;
}

/// AWS behavioral: token replay skips non-idempotent ADD and create-once
/// conditions, including concurrent submissions.
#[tokio::test]
async fn given_transaction_tokens_when_replayed_or_submitted_concurrently_then_every_item_is_applied_once()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let increment = |token: &str| json!({"ClientRequestToken": token, "TransactItems": [{"Update": {"TableName": table, "Key": {"pk": s("ctr")}, "UpdateExpression": "ADD n :one", "ExpressionAttributeValues": {":one": n(1)}}}]});
    tx_write(ops, increment("increment")).await.unwrap();
    assert_eq!(pk_item(ops, &table, "ctr").await["n"], n(1));
    for _ in 0..3 {
        tx_write(ops, increment("increment")).await.unwrap();
        assert_eq!(pk_item(ops, &table, "ctr").await["n"], n(1));
    }
    tx_write(ops, increment("increment-fresh")).await.unwrap();
    assert_eq!(pk_item(ops, &table, "ctr").await["n"], n(2));
    let once = |token: &str| json!({"ClientRequestToken": token, "TransactItems": [{"Put": {"TableName": table, "Item": {"pk": s("once"), "payload": s("first")}, "ConditionExpression": "attribute_not_exists(pk)"}}]});
    for _ in 0..2 {
        tx_write(ops, once("once")).await.unwrap();
        assert_eq!(
            pk_item(ops, &table, "once").await,
            json!({"pk": s("once"), "payload": s("first")})
        );
    }
    let error = tx_write(ops, once("once-fresh")).await.unwrap_err();
    assert_cancelled(&error, &[("ConditionalCheckFailed", Some(CCF_MESSAGE))]);
    for round in 0..4 {
        let token = format!("race-{round}");
        let actions = (0..12).map(|index| json!({"Update": {"TableName": table, "Key": {"pk": s(&format!("round-{round}#{index}"))}, "UpdateExpression": "ADD applied :one", "ExpressionAttributeValues": {":one": n(1)}}})).collect::<Vec<_>>();
        let request = json!({"ClientRequestToken": token, "TransactItems": actions});
        let outcomes = race(6, |_| {
            let ops = Arc::clone(ops);
            let request = request.clone();
            async move { tx_write(&ops, request).await }
        })
        .await;
        assert!(!winners(&outcomes).is_empty());
        for (_, error) in losers(&outcomes) {
            assert_eq!(error.0, 400);
            assert_eq!(
                error.1["__type"],
                "com.amazonaws.dynamodb.v20120810#TransactionInProgressException"
            );
        }
        for index in 0..12 {
            assert_eq!(
                pk_item(ops, &table, &format!("round-{round}#{index}")).await,
                json!({"pk": s(&format!("round-{round}#{index}")), "applied": n(1)})
            );
        }
    }
    store.finish().await;
}

/// AWS behavioral: mixed condition functions cancel together and then apply
/// every action.
#[tokio::test]
async fn given_mixed_transaction_condition_functions_when_one_or_three_fail_then_all_items_wait_for_valid_conditions()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let originals = [
        json!({"pk": s("cc-target"), "roles": {"SS": ["admin"]}, "status": s("active")}),
        json!({"pk": s("put-target"), "kind": s("legacy"), "blob": {"B": "eHl6LWJpbmFyeQ=="}}),
        json!({"pk": s("delete-target"), "code": s("abc-123"), "roles": {"SS": ["admin"]}}),
        json!({"pk": s("update-target"), "flags": {"SS": ["x", "y"]}, "kind": s("doc"), "notes": {"L": [s("a"), s("b"), s("c")]}, "code": s("xyz-code")}),
    ];
    for original in &originals {
        seed(ops, &table, original.clone()).await;
    }
    let replacement = json!({"pk": s("put-target"), "kind": s("legacy-v2")});
    let mixed = |floor: usize| {
        json!({"TransactItems": [
            {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc-target")}, "ConditionExpression": "contains(#r, :v)", "ExpressionAttributeNames": {"#r": "roles"}, "ExpressionAttributeValues": {":v": s("admin")}}},
            {"Put": {"TableName": table, "Item": replacement, "ConditionExpression": "attribute_type(#k, :t)", "ExpressionAttributeNames": {"#k": "kind"}, "ExpressionAttributeValues": {":t": s("S")}}},
            {"Delete": {"TableName": table, "Key": {"pk": s("delete-target")}, "ConditionExpression": "begins_with(#c, :p)", "ExpressionAttributeNames": {"#c": "code"}, "ExpressionAttributeValues": {":p": s("abc")}}},
            {"Update": {"TableName": table, "Key": {"pk": s("update-target")}, "UpdateExpression": "SET #s = :s", "ConditionExpression": "contains(#f, :v) AND attribute_type(#k, :t) AND size(#n) > :cnt", "ExpressionAttributeNames": {"#f": "flags", "#k": "kind", "#n": "notes", "#s": "status"}, "ExpressionAttributeValues": {":v": s("x"), ":t": s("S"), ":cnt": n(floor), ":s": s("touched")}}}
        ]})
    };
    let error = tx_write(ops, mixed(5)).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            ("None", None),
            ("None", None),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ],
    );
    for original in &originals {
        assert_eq!(
            pk_item(ops, &table, original["pk"]["S"].as_str().unwrap()).await,
            *original
        );
    }
    tx_write(ops, mixed(2)).await.unwrap();
    assert_eq!(pk_item(ops, &table, "cc-target").await, originals[0]);
    assert_eq!(pk_item(ops, &table, "put-target").await, replacement);
    assert!(pk_item(ops, &table, "delete-target").await.is_null());
    let mut updated = originals[3].clone();
    updated["status"] = s("touched");
    assert_eq!(pk_item(ops, &table, "update-target").await, updated);
    for original in &originals {
        seed(ops, &table, original.clone()).await;
    }
    let replacement = json!({"pk": s("put-target"), "blob": {"B": "bmV3LWJpbmFyeQ=="}});
    let binary = |valid: bool| {
        json!({"TransactItems": [
            {"Put": {"TableName": table, "Item": replacement, "ConditionExpression": "begins_with(#b, :p)", "ExpressionAttributeNames": {"#b": "blob"}, "ExpressionAttributeValues": {":p": {"B": if valid {"eHl6"} else {"YWJj"}}}}},
            {"Delete": {"TableName": table, "Key": {"pk": s("delete-target")}, "ConditionExpression": "contains(#r, :v)", "ExpressionAttributeNames": {"#r": "roles"}, "ExpressionAttributeValues": {":v": s(if valid {"admin"} else {"owner"})}}},
            {"Update": {"TableName": table, "Key": {"pk": s("update-target")}, "UpdateExpression": "SET #s = :s", "ConditionExpression": "begins_with(#c, :p)", "ExpressionAttributeNames": {"#c": "code", "#s": "status"}, "ExpressionAttributeValues": {":p": s(if valid {"xyz"} else {"abc"}), ":s": s("touched")}}},
            {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc-target")}, "ConditionExpression": "attribute_exists(#s)", "ExpressionAttributeNames": {"#s": "status"}}}
        ]})
    };
    let error = tx_write(ops, binary(false)).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    for original in &originals {
        assert_eq!(
            pk_item(ops, &table, original["pk"]["S"].as_str().unwrap()).await,
            *original
        );
    }
    tx_write(ops, binary(true)).await.unwrap();
    assert_eq!(pk_item(ops, &table, "put-target").await, replacement);
    assert!(pk_item(ops, &table, "delete-target").await.is_null());
    assert_eq!(pk_item(ops, &table, "update-target").await, updated);
    assert_eq!(pk_item(ops, &table, "cc-target").await, originals[0]);
    store.finish().await;
}

/// AWS behavioral: reserved names on nested map/list paths remain usable
/// through aliases.
#[tokio::test]
async fn given_transactional_nested_aliases_when_functions_match_then_all_writes_apply_and_failed_check_rolls_back()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let originals = [
        json!({"pk": s("cc"), "m": {"M": {"status": s("active"), "name": s("alpha-widget-beta")}}}),
        json!({"pk": s("put"), "m": {"M": {"name": s("beta-item")}}}),
        json!({"pk": s("del"), "l": {"L": [{"M": {"status": s("done")}}, s("tail")]}}),
        json!({"pk": s("upd"), "m": {"M": {"tags": {"L": [s("a"), s("b")]}, "year": n(2020)}}}),
    ];
    for original in &originals {
        seed(ops, &table, original.clone()).await;
    }
    let replacement = json!({"pk": s("put"), "m": {"M": {"name": s("gamma-item")}}, "seq": n(1)});
    tx_write(ops, json!({"TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc")}, "ConditionExpression": "attribute_exists(#m.#status) AND #m.#status = :active AND contains(#m.#name, :needle)", "ExpressionAttributeNames": {"#m": "m", "#status": "status", "#name": "name"}, "ExpressionAttributeValues": {":active": s("active"), ":needle": s("widget")}}},
        {"Put": {"TableName": table, "Item": replacement, "ConditionExpression": "attribute_type(#m.#name, :s) AND begins_with(#m.#name, :b)", "ExpressionAttributeNames": {"#m": "m", "#name": "name"}, "ExpressionAttributeValues": {":s": s("S"), ":b": s("beta")}}},
        {"Delete": {"TableName": table, "Key": {"pk": s("del")}, "ConditionExpression": "#l[0].#status = :done AND attribute_not_exists(#l[0].#missing)", "ExpressionAttributeNames": {"#l": "l", "#status": "status", "#missing": "missing"}, "ExpressionAttributeValues": {":done": s("done")}}},
        {"Update": {"TableName": table, "Key": {"pk": s("upd")}, "UpdateExpression": "SET #m.#year = :newyear", "ConditionExpression": "size(#m.#tags) = :two AND #m.#year = :oldyear", "ExpressionAttributeNames": {"#m": "m", "#year": "year", "#tags": "tags"}, "ExpressionAttributeValues": {":two": n(2), ":oldyear": n(2020), ":newyear": n(2021)}}}
    ]})).await.unwrap();
    assert_eq!(pk_item(ops, &table, "cc").await, originals[0]);
    assert_eq!(pk_item(ops, &table, "put").await, replacement);
    assert!(pk_item(ops, &table, "del").await.is_null());
    let mut updated = originals[3].clone();
    updated["m"]["M"]["year"] = n(2021);
    assert_eq!(pk_item(ops, &table, "upd").await, updated);
    let error = tx_write(ops, json!({"TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc")}, "ConditionExpression": "#m.#status = :wrong", "ExpressionAttributeNames": {"#m": "m", "#status": "status"}, "ExpressionAttributeValues": {":wrong": s("inactive")}}}, put_member(&table, json!({"pk": s("side")}))
    ]})).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert!(pk_item(ops, &table, "side").await.is_null());
    assert_eq!(pk_item(ops, &table, "cc").await, originals[0]);
    let error = tx_write(ops, json!({"TransactItems": [
        put_member(&table, json!({"pk": s("side"), "v": s("1")})),
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc")}, "ConditionExpression": "m.status = :v", "ExpressionAttributeValues": {":v": s("active")}}}
    ]})).await.unwrap_err();
    assert_validation(
        &error,
        "Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: \
         status",
    );
    assert!(pk_item(ops, &table, "side").await.is_null());
    assert_eq!(pk_item(ops, &table, "cc").await, originals[0]);
    tx_write(ops, json!({"TransactItems": [
        put_member(&table, json!({"pk": s("side"), "v": s("1")})),
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc")}, "ConditionExpression": "#m.#status = :v", "ExpressionAttributeNames": {"#m": "m", "#status": "status"}, "ExpressionAttributeValues": {":v": s("active")}}}
    ]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "side").await,
        json!({"pk": s("side"), "v": s("1")})
    );
    assert_eq!(pk_item(ops, &table, "cc").await, originals[0]);
    store.finish().await;
}

/// AWS behavioral: malformed expressions are request errors for every
/// transactional action.
#[tokio::test]
async fn given_transactional_expression_defects_when_any_action_parses_then_no_sibling_or_target_changes()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let original = json!({"pk": s("seed"), "status": s("active"), "foo": s("orig")});
    seed(ops, &table, original.clone()).await;
    for kind in ["Update", "ConditionCheck", "Put", "Delete"] {
        let mut action =
            json!({"TableName": table, "ExpressionAttributeValues": {":v": s("active")}});
        if kind == "Put" {
            action["Item"] = json!({"pk": s("put")});
        } else {
            action["Key"] = json!({"pk": s("seed")});
        }
        let expression_kind = if kind == "Update" {
            "Update"
        } else {
            "Condition"
        };
        action[format!("{expression_kind}Expression")] = json!(if kind == "Update" {
            "SET status = :v"
        } else {
            "status = :v"
        });
        let error = tx_write(ops, json!({"TransactItems": [put_member(&table, json!({"pk": s("side")})), {kind: action}]})).await.unwrap_err();
        assert_validation(
            &error,
            &format!(
                "Invalid {expression_kind}Expression: Attribute name is a reserved keyword; \
                 reserved keyword: status"
            ),
        );
        assert!(pk_item(ops, &table, "side").await.is_null());
        assert!(pk_item(ops, &table, "put").await.is_null());
        assert_eq!(pk_item(ops, &table, "seed").await, original);
    }
    let cases = [
        (
            json!({"Update": {"TableName": table, "Key": {"pk": s("seed")}, "UpdateExpression": "SET foo ="}}),
            "Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"=\"",
        ),
        (
            json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s("seed")}, "ConditionExpression": "((pk = :k))", "ExpressionAttributeValues": {":k": s("seed")}}}),
            "Invalid ConditionExpression: The expression has redundant parentheses;",
        ),
        (
            json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s("seed")}, "ConditionExpression": "attribute_exists(profile.COMMENT)"}}),
            "Invalid ConditionExpression: Attribute name is a reserved keyword; reserved keyword: \
             COMMENT",
        ),
        (
            json!({"Update": {"TableName": table, "Key": {"pk": s("seed")}, "UpdateExpression": "SET foo = :v", "ExpressionAttributeValues": {":v": s("new"), ":unused": n(1)}}}),
            "Value provided in ExpressionAttributeValues unused in expressions: keys: {:unused}",
        ),
    ];
    for (action, expected) in cases {
        let error = tx_write(
            ops,
            json!({"TransactItems": [put_member(&table, json!({"pk": s("side")})), action]}),
        )
        .await
        .unwrap_err();
        assert_validation(&error, expected);
        assert!(pk_item(ops, &table, "side").await.is_null());
        assert_eq!(pk_item(ops, &table, "seed").await, original);
    }
    tx_write(ops, json!({"TransactItems": [{"Update": {"TableName": table, "Key": {"pk": s("seed")}, "UpdateExpression": "SET #s = :d", "ConditionExpression": "#s = :v", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":v": s("active"), ":d": s("done")}}}]})).await.unwrap();
    let mut updated = original;
    updated["status"] = s("done");
    assert_eq!(pk_item(ops, &table, "seed").await, updated);
    store.finish().await;
}

/// AWS behavioral: oversized transaction hash keys cancel all action kinds and
/// valid siblings.
#[tokio::test]
async fn given_transaction_hash_keys_when_over_native_limit_then_each_action_cancels_and_limit_control_survives()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let original = json!({"pk": s(&"a".repeat(2048)), "v": s("at-limit")});
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, original.clone())]}),
    )
    .await
    .unwrap();
    assert_eq!(
        item(ops, &table, json!({"pk": original["pk"]})).await,
        original
    );
    let key = json!({"pk": s(&"a".repeat(2049))});
    for kind in ["Put", "Delete", "Update", "ConditionCheck", "Get"] {
        let mut action = json!({"TableName": table});
        if kind == "Put" {
            action["Item"] = json!({"pk": key["pk"], "v": s("x")});
        } else {
            action["Key"] = key.clone();
        }
        if kind == "Update" {
            action["UpdateExpression"] = json!("SET v = :v");
            action["ExpressionAttributeValues"] = json!({":v": s("x")});
        }
        if kind == "ConditionCheck" {
            action["ConditionExpression"] = json!("attribute_not_exists(pk)");
        }
        let request = json!({"TransactItems": [{kind: action}]});
        let error = if kind == "Get" {
            tx_get(ops, request).await.unwrap_err()
        } else {
            tx_write(ops, request).await.unwrap_err()
        };
        assert_cancelled(
            &error,
            &[(
                "ValidationError",
                Some(
                    "One or more parameter values were invalid: Size of hashkey has exceeded the \
                     maximum size limit of2048 bytes",
                ),
            )],
        );
    }
    let error = tx_write(ops, json!({"TransactItems": [put_member(&table, json!({"pk": s("sibling")})), put_member(&table, json!({"pk": key["pk"], "v": s("x")}))]})).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            (
                "ValidationError",
                Some(
                    "One or more parameter values were invalid: Size of hashkey has exceeded the \
                     maximum size limit of2048 bytes",
                ),
            ),
        ],
    );
    assert!(pk_item(ops, &table, "sibling").await.is_null());
    assert_eq!(
        item(ops, &table, json!({"pk": original["pk"]})).await,
        original
    );
    assert_small_table_keys(ops, &table, ["a".repeat(2048)].into_iter().collect()).await;
    store.finish().await;
}

/// AWS behavioral mixed capacity scripts: retain complete reads and cross-table
/// writes independently of billing.
#[tokio::test]
async fn given_capacity_options_when_transactions_read_or_write_then_items_and_missing_slots_are_unchanged()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let present = json!({"pk": s("present"), "v": s("small")});
    seed(ops, &table, present.clone()).await;
    let present_get = json!({"Get": {"TableName": table, "Key": {"pk": s("present")}}});
    let missing_get = json!({"Get": {"TableName": table, "Key": {"pk": s("missing")}}});
    for (members, mode, expected) in [
        (vec![missing_get.clone()], "TOTAL", json!([{}])),
        (
            vec![present_get.clone(), missing_get],
            "TOTAL",
            json!([{"Item": present}, {}]),
        ),
        (vec![present_get], "INDEXES", json!([{"Item": present}])),
    ] {
        let response = tx_get(
            ops,
            json!({"TransactItems": members, "ReturnConsumedCapacity": mode}),
        )
        .await
        .unwrap();
        assert_eq!(response["Responses"], expected);
    }
    let mut expected_reads = Vec::new();
    let mut keys = Vec::new();
    for index in 0..4 {
        let pk = format!("K#{index:02}");
        let stored = json!({"pk": s(&pk), "v": n(index), "payload": s(&"z".repeat(900))});
        seed(ops, &table, stored.clone()).await;
        expected_reads.push(stored);
        keys.push(json!({"pk": s(&pk)}));
    }
    for consistent in [false, true] {
        let request = storage_types::BatchGetItemRequest::try_from(json!({"RequestItems": {&table: {"Keys": keys, "ConsistentRead": consistent}}, "ReturnConsumedCapacity": "TOTAL"})).unwrap();
        let response = serde_json::to_value(ops.batch_get_item(request).await.unwrap()).unwrap();
        assert!(
            response["UnprocessedKeys"]
                .as_object()
                .is_none_or(serde_json::Map::is_empty)
        );
        let mut actual = response["Responses"][&table].as_array().unwrap().clone();
        actual.sort_by(|a, b| a["pk"]["S"].as_str().cmp(&b["pk"]["S"].as_str()));
        assert_eq!(actual, expected_reads);
    }
    let reads = keys
        .iter()
        .map(|key| json!({"Get": {"TableName": table, "Key": key}}))
        .collect::<Vec<_>>();
    let response = tx_get(
        ops,
        json!({"TransactItems": reads, "ReturnConsumedCapacity": "TOTAL"}),
    )
    .await
    .unwrap();
    let actual = response["Responses"]
        .as_array()
        .unwrap()
        .iter()
        .map(|response| response["Item"].clone())
        .collect::<Vec<_>>();
    assert_eq!(actual, expected_reads);
    let check_table = new_table(&store).await;
    let plain_table = new_table(&store).await;
    let condition_table = new_table(&store).await;
    let checked = json!({"pk": s("watched"), "status": s("ok")});
    seed(ops, &check_table, checked.clone()).await;
    let written = json!({"pk": s("row"), "v": s("x")});
    tx_write(ops, json!({"ReturnConsumedCapacity": "INDEXES", "TransactItems": [
        {"ConditionCheck": {"TableName": check_table, "Key": {"pk": s("watched")}, "ConditionExpression": "#s = :ok", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":ok": s("ok")}}},
        put_member(&plain_table, written.clone()),
        {"Put": {"TableName": condition_table, "Item": written, "ConditionExpression": "attribute_not_exists(pk)"}}
    ]})).await.unwrap();
    assert_eq!(pk_item(ops, &plain_table, "row").await, written);
    assert_eq!(pk_item(ops, &condition_table, "row").await, written);
    assert_eq!(pk_item(ops, &check_table, "watched").await, checked);
    let original = json!({"pk": s("conflict"), "version": n(1), "payload": s("original")});
    seed(ops, &table, original.clone()).await;
    let error = tx_write(ops, json!({"ReturnConsumedCapacity": "INDEXES", "ReturnItemCollectionMetrics": "SIZE", "TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("conflict")}, "ConditionExpression": "version = :stale", "ExpressionAttributeValues": {":stale": n(99)}, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}},
        put_member(&table, json!({"pk": s("other")}))
    ]})).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert_eq!(error.1["CancellationReasons"][0]["Item"], original);
    assert_eq!(error.1["CancellationReasons"][1], json!({"Code": "None"}));
    assert!(error.1.get("ConsumedCapacity").is_none());
    assert!(error.1.get("ItemCollectionMetrics").is_none());
    assert_eq!(pk_item(ops, &table, "conflict").await, original);
    assert!(pk_item(ops, &table, "other").await.is_null());
    tx_write(ops, json!({"ReturnConsumedCapacity": "INDEXES", "ReturnItemCollectionMetrics": "SIZE", "TransactItems": [put_member(&table, json!({"pk": s("free"), "alt": s("a3")}))]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "free").await,
        json!({"pk": s("free"), "alt": s("a3")})
    );
    store.finish().await;
}

/// AWS behavioral: multiple runtime failures follow each action when the
/// request is reordered.
#[tokio::test]
async fn given_multiple_transaction_failures_when_actions_swap_then_reason_messages_follow_their_items()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let tagged = json!({"pk": s("tagged"), "tags": {"SS": ["red", "blue"]}});
    seed(ops, &table, tagged.clone()).await;
    let check = json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s("missing")}, "ConditionExpression": "attribute_exists(pk)"}});
    let wrong_delete = json!({"Update": {"TableName": table, "Key": {"pk": s("tagged")}, "UpdateExpression": "DELETE tags :v", "ExpressionAttributeValues": {":v": {"NS": ["1", "2"]}}}});
    let type_error = "An operand in the update expression has an incorrect data type";
    for reverse in [false, true] {
        let actions = if reverse {
            vec![check.clone(), wrong_delete.clone()]
        } else {
            vec![wrong_delete.clone(), check.clone()]
        };
        let error = tx_write(ops, json!({"TransactItems": actions}))
            .await
            .unwrap_err();
        let mut expected = vec![
            ("ValidationError", Some(type_error)),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ];
        if reverse {
            expected.reverse();
        }
        assert_cancelled(&error, &expected);
        crate::test_support::assert_conformance_body(
            &pk_item(ops, &table, "tagged").await,
            &tagged,
            "transaction set remains unchanged",
        );
    }
    seed(ops, &table, json!({"pk": s("missing")})).await;
    let mut correct_delete = wrong_delete;
    correct_delete["Update"]["ExpressionAttributeValues"][":v"] = json!({"SS": ["red"]});
    tx_write(ops, json!({"TransactItems": [correct_delete, check]}))
        .await
        .unwrap();
    assert_eq!(
        pk_item(ops, &table, "tagged").await,
        json!({"pk": s("tagged"), "tags": {"SS": ["blue"]}})
    );
    let document =
        json!({"pk": s("document"), "items": {"L": [{"M": {"child": n(1)}}, s("not-a-map")]}});
    seed(ops, &table, document.clone()).await;
    seed(
        ops,
        &table,
        json!({"pk": s("locked"), "status": s("LOCKED")}),
    )
    .await;
    let request = |valid: bool| {
        json!({"TransactItems": [
            {"ConditionCheck": {"TableName": table, "Key": {"pk": s("locked")}, "ConditionExpression": "#s = :expected", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":expected": s(if valid {"LOCKED"} else {"UNLOCKED"})}}},
            {"Update": {"TableName": table, "Key": {"pk": s("document")}, "UpdateExpression": if valid {"SET #i[0].#c = :v"} else {"SET #i[1].#c = :v"}, "ExpressionAttributeNames": {"#i": "items", "#c": "child"}, "ExpressionAttributeValues": {":v": if valid {n(2)} else {s("x")}}}}
        ]})
    };
    let error = tx_write(ops, request(false)).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            (
                "ValidationError",
                Some("The document path provided in the update expression is invalid for update"),
            ),
        ],
    );
    assert_eq!(pk_item(ops, &table, "document").await, document);
    tx_write(ops, request(true)).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "document").await,
        json!({"pk": s("document"), "items": {"L": [{"M": {"child": n(2)}}, s("not-a-map")]}})
    );
    let counter = json!({"pk": s("counter"), "n": s("not-a-number")});
    let deletable = json!({"pk": s("deletable"), "v": s("keep")});
    seed(ops, &table, counter.clone()).await;
    seed(ops, &table, deletable.clone()).await;
    let check = json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s("locked")}, "ConditionExpression": "#s = :s", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":s": s("UNLOCKED")}}});
    let arithmetic = json!({"Update": {"TableName": table, "Key": {"pk": s("counter")}, "UpdateExpression": "SET n = n + :one", "ExpressionAttributeValues": {":one": n(1)}}});
    let error = tx_write(ops, json!({"TransactItems": [check, arithmetic, put_member(&table, json!({"pk": s("harmless")}))]})).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("ValidationError", Some(type_error)),
            ("None", None),
        ],
    );
    assert_eq!(error.1["CancellationReasons"][2], json!({"Code": "None"}));
    assert_eq!(pk_item(ops, &table, "counter").await, counter);
    assert!(pk_item(ops, &table, "harmless").await.is_null());
    let error = tx_write(ops, json!({"TransactItems": [{"Delete": {"TableName": table, "Key": {"pk": s("deletable")}}}, arithmetic, check]})).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("None", None),
            ("ValidationError", Some(type_error)),
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
        ],
    );
    assert_eq!(pk_item(ops, &table, "counter").await, counter);
    assert_eq!(pk_item(ops, &table, "deletable").await, deletable);
    seed(ops, &table, json!({"pk": s("numeric"), "n": n(5)})).await;
    tx_write(ops, json!({"TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("locked")}, "ConditionExpression": "#s = :s", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":s": s("LOCKED")}}},
        {"Update": {"TableName": table, "Key": {"pk": s("numeric")}, "UpdateExpression": "SET n = n + :one", "ExpressionAttributeValues": {":one": n(1)}}}, put_member(&table, json!({"pk": s("harmless")}))
    ]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "numeric").await,
        json!({"pk": s("numeric"), "n": n(6)})
    );
    assert_eq!(
        pk_item(ops, &table, "harmless").await,
        json!({"pk": s("harmless")})
    );
    store.finish().await;
}

/// AWS behavioral: unknown type names and unused aliases fail before conditions
/// or writes are evaluated.
#[tokio::test]
async fn given_transactional_checks_when_type_name_or_alias_is_invalid_then_top_level_error_preserves_state()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let original = json!({"pk": s("doc"), "s": s("text"), "color": s("red")});
    seed(ops, &table, original.clone()).await;
    for name in ["X", "s", "N", "S"] {
        let outcome = tx_write(ops, json!({"TransactItems": [
            put_member(&table, json!({"pk": s("sibling"), "v": n(1)})),
            {"ConditionCheck": {"TableName": table, "Key": {"pk": s("doc")}, "ConditionExpression": "attribute_type(s, :t)", "ExpressionAttributeValues": {":t": s(name)}}}
        ]})).await;
        if matches!(name, "X" | "s") {
            let error = outcome.unwrap_err();
            assert_eq!(error.0, 400);
            assert_eq!(error.1["__type"], COERAL_VALIDATION);
            assert!(error.1.get("CancellationReasons").is_none());
            let prefix = format!(
                "Invalid ConditionExpression: Invalid attribute type name found; type: {name}, \
                 valid types: {{"
            );
            let types = message(&error)
                .strip_prefix(&prefix)
                .unwrap()
                .strip_suffix('}')
                .unwrap()
                .split(',')
                .collect::<BTreeSet<_>>();
            assert_eq!(
                types,
                ["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"]
                    .into_iter()
                    .collect()
            );
            assert!(pk_item(ops, &table, "sibling").await.is_null());
        } else if name == "N" {
            let error = outcome.unwrap_err();
            assert_cancelled(
                &error,
                &[
                    ("None", None),
                    ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
                ],
            );
            assert_eq!(
                error.1["CancellationReasons"],
                json!([{"Code": "None"}, {"Code": "ConditionalCheckFailed", "Message": CCF_MESSAGE}])
            );
            assert!(pk_item(ops, &table, "sibling").await.is_null());
        } else {
            outcome.unwrap();
            assert_eq!(
                pk_item(ops, &table, "sibling").await,
                json!({"pk": s("sibling"), "v": n(1)})
            );
        }
    }
    let unused = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#n}";
    let error = tx_write(ops, json!({"TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("doc")}, "ConditionExpression": "attribute_exists(pk)", "ExpressionAttributeNames": {"#n": "color"}}},
        put_member(&table, json!({"pk": s("new"), "v": s("1")}))
    ]})).await.unwrap_err();
    assert_validation(&error, unused);
    assert!(pk_item(ops, &table, "new").await.is_null());
    let error = tx_get(ops, json!({"TransactItems": [{"Get": {"TableName": table, "Key": {"pk": s("doc")}, "ProjectionExpression": "pk", "ExpressionAttributeNames": {"#n": "color"}}}]})).await.unwrap_err();
    assert_validation(&error, unused);
    let response = tx_get(ops, json!({"TransactItems": [{"Get": {"TableName": table, "Key": {"pk": s("doc")}, "ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": "color"}}}]})).await.unwrap();
    assert_eq!(
        response["Responses"],
        json!([{"Item": {"color": s("red")}}])
    );
    tx_write(ops, json!({"TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("doc")}, "ConditionExpression": "attribute_exists(#n)", "ExpressionAttributeNames": {"#n": "color"}}},
        put_member(&table, json!({"pk": s("new"), "v": s("1")}))
    ]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "new").await,
        json!({"pk": s("new"), "v": s("1")})
    );
    assert_eq!(pk_item(ops, &table, "doc").await, original);
    let missing = unique_table_name();
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, json!({"pk": s("control")}))]}),
    )
    .await
    .unwrap();
    assert_eq!(
        pk_item(ops, &table, "control").await,
        json!({"pk": s("control")})
    );
    let error = tx_write(ops, json!({"TransactItems": [put_member(missing.as_ref(), json!({"pk": s("x")})), put_member(&table, json!({"pk": s("missing-table-sibling")}))]})).await.unwrap_err();
    assert_error(
        &error,
        "ResourceNotFoundException",
        "Requested resource not found",
    );
    assert!(error.1.get("CancellationReasons").is_none());
    assert!(
        pk_item(ops, &table, "missing-table-sibling")
            .await
            .is_null()
    );
    store.finish().await;
}

/// AWS behavioral: 100 writes commit, 101 writes reject before mutation, and
/// final-slot cancellation rolls back 99 puts.
#[tokio::test]
async fn given_transaction_sizes_when_at_or_above_hundred_then_bounds_and_last_slot_are_atomic() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let puts = |prefix: &str, count: usize| {
        (0..count)
            .map(|index| {
                put_member(
                    &table,
                    json!({"pk": s(&format!("{prefix}-{index}")), "n": n(index)}),
                )
            })
            .collect::<Vec<_>>()
    };
    tx_write(ops, json!({"TransactItems": puts("atlimit", 100)}))
        .await
        .unwrap();
    for index in 0..100 {
        assert_eq!(
            pk_item(ops, &table, &format!("atlimit-{index}")).await,
            json!({"pk": s(&format!("atlimit-{index}")), "n": n(index)})
        );
    }
    let error = tx_write(ops, json!({"TransactItems": puts("overlimit", 101)}))
        .await
        .unwrap_err();
    assert_validation(
        &error,
        "1 validation error detected: Value at 'TransactItems' failed to satisfy constraint: \
         Member must have length less than or equal to 100",
    );
    for index in 0..101 {
        assert!(
            pk_item(ops, &table, &format!("overlimit-{index}"))
                .await
                .is_null()
        );
    }
    seed(ops, &table, json!({"pk": s("guard"), "rev": n(1)})).await;
    let mut actions = puts("lastcheck", 99);
    actions.push(json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s("guard")}, "ConditionExpression": "rev = :v", "ExpressionAttributeValues": {":v": n(2)}}}));
    let error = tx_write(ops, json!({"TransactItems": actions}))
        .await
        .unwrap_err();
    let mut reasons = vec![("None", None); 99];
    reasons.push(("ConditionalCheckFailed", Some(CCF_MESSAGE)));
    assert_cancelled(&error, &reasons);
    for reason in error.1["CancellationReasons"]
        .as_array()
        .unwrap()
        .iter()
        .take(99)
    {
        assert!(reason.get("Message").is_none());
    }
    for index in 0..99 {
        assert!(
            pk_item(ops, &table, &format!("lastcheck-{index}"))
                .await
                .is_null()
        );
    }
    assert_eq!(
        pk_item(ops, &table, "guard").await,
        json!({"pk": s("guard"), "rev": n(1)})
    );
    actions[99]["ConditionCheck"]["ExpressionAttributeValues"][":v"] = n(1);
    tx_write(ops, json!({"TransactItems": actions}))
        .await
        .unwrap();
    for index in 0..99 {
        assert_eq!(
            pk_item(ops, &table, &format!("lastcheck-{index}")).await,
            json!({"pk": s(&format!("lastcheck-{index}")), "n": n(index)})
        );
    }
    assert_eq!(
        pk_item(ops, &table, "guard").await,
        json!({"pk": s("guard"), "rev": n(1)})
    );
    let expected = (0..100)
        .map(|index| format!("atlimit-{index}"))
        .chain((0..99).map(|index| format!("lastcheck-{index}")))
        .chain(["guard".to_owned()])
        .collect();
    assert_small_table_keys(ops, &table, expected).await;
    store.finish().await;
}

/// AWS behavioral: if_not_exists and list_append seed and then reuse one absent
/// item.
#[tokio::test]
async fn given_absent_transactional_update_when_counter_and_list_append_repeat_then_values_and_siblings_accumulate()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    assert!(pk_item(ops, &table, "doc").await.is_null());
    for (index, tail) in ["a", "b"].iter().enumerate() {
        let marker = format!("marker-{index}");
        tx_write(ops, json!({"TransactItems": [
            put_member(&table, json!({"pk": s(&marker)})),
            {"Update": {"TableName": table, "Key": {"pk": s("doc")}, "UpdateExpression": "SET c = if_not_exists(c, :zero) + :one, h = list_append(if_not_exists(h, :empty), :tail)", "ExpressionAttributeValues": {":zero": n(0), ":one": n(1), ":empty": {"L": []}, ":tail": {"L": [s(tail)]}}}}
        ]})).await.unwrap();
        let history = if index == 0 {
            vec![s("a")]
        } else {
            vec![s("a"), s("b")]
        };
        assert_eq!(
            pk_item(ops, &table, "doc").await,
            json!({"pk": s("doc"), "c": n(index + 1), "h": {"L": history}})
        );
        assert_eq!(
            pk_item(ops, &table, &marker).await,
            json!({"pk": s(&marker)})
        );
    }
    store.finish().await;
}

/// AWS behavioral: condition functions compare stored types, exact list
/// members, and existing paths.
#[tokio::test]
async fn given_transactional_checks_when_function_or_document_path_does_not_match_then_siblings_wait_for_valid_control()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let cases = [
        (
            json!({"pk": s("number-item"), "v": n(5), "sv": s("hello")}),
            "begins_with(v, :p)",
            "begins_with(sv, :p)",
            json!({}),
            json!({}),
            json!({":p": s("5")}),
            json!({":p": s("he")}),
        ),
        (
            json!({"pk": s("list-item"), "tags": {"L": [s("hello"), s("world")]}}),
            "contains(tags, :p)",
            "contains(tags, :p)",
            json!({}),
            json!({}),
            json!({":p": s("ell")}),
            json!({":p": s("hello")}),
        ),
        (
            json!({"pk": s("holder"), "roles": {"SS": ["admin", "viewer"]}}),
            "contains(#r, :v)",
            "contains(#r, :v)",
            json!({"#r": "roles"}),
            json!({"#r": "roles"}),
            json!({":v": s("owner")}),
            json!({":v": s("admin")}),
        ),
        (
            json!({"pk": s("owner-list"), "tags": {"L": [s("red"), s("blue")]}, "profile": {"M": {"name": s("Jane Doe")}}}),
            "#t[5] = :v",
            "#t[0] = :v AND attribute_exists(#p.#n)",
            json!({"#t": "tags"}),
            json!({"#t": "tags", "#p": "profile", "#n": "name"}),
            json!({":v": s("red")}),
            json!({":v": s("red")}),
        ),
        (
            json!({"pk": s("owner-map"), "tags": {"L": [s("red"), s("blue")]}, "profile": {"M": {"name": s("Jane Doe")}}}),
            "attribute_exists(#p.#c)",
            "#t[0] = :v AND attribute_exists(#p.#n)",
            json!({"#p": "profile", "#c": "contact"}),
            json!({"#t": "tags", "#p": "profile", "#n": "name"}),
            json!({}),
            json!({":v": s("red")}),
        ),
    ];
    for (index, (original, invalid, valid, bad_names, good_names, bad_values, good_values)) in
        cases.iter().enumerate()
    {
        seed(ops, &table, original.clone()).await;
        let marker = format!("companion-{index}");
        let companion = json!({"pk": s(&marker)});
        for should_commit in [false, true] {
            let mut check = json!({"TableName": table, "Key": {"pk": original["pk"]}, "ConditionExpression": if should_commit {valid} else {invalid}, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"});
            let names = if should_commit { good_names } else { bad_names };
            let values = if should_commit {
                good_values
            } else {
                bad_values
            };
            if !names.as_object().unwrap().is_empty() {
                check["ExpressionAttributeNames"] = names.clone();
            }
            if !values.as_object().unwrap().is_empty() {
                check["ExpressionAttributeValues"] = values.clone();
            }
            let outcome = tx_write(ops, json!({"TransactItems": [{"ConditionCheck": check}, put_member(&table, companion.clone())]})).await;
            if should_commit {
                outcome.unwrap();
                assert_eq!(pk_item(ops, &table, &marker).await, companion);
            } else {
                let error = outcome.unwrap_err();
                assert_cancelled(
                    &error,
                    &[
                        ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
                        ("None", None),
                    ],
                );
                assert_eq!(error.1["CancellationReasons"][0]["Item"], *original);
                assert_eq!(error.1["CancellationReasons"][1], json!({"Code": "None"}));
                assert!(pk_item(ops, &table, &marker).await.is_null());
            }
            assert_eq!(
                pk_item(ops, &table, original["pk"]["S"].as_str().unwrap()).await,
                *original
            );
        }
    }
    store.finish().await;
}

/// AWS behavioral: simultaneous failures retain maps, lists and sets, and omit
/// a missing item's old image.
#[tokio::test]
async fn given_four_action_failures_when_all_old_is_requested_then_complete_typed_items_and_missing_delete_are_returned()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let originals = [
        json!({"pk": s("cc-target"), "status": s("LOCKED"), "attrs": {"M": {"owner": s("ops"), "retries": n(3)}}}),
        json!({"pk": s("put-target"), "tags": {"L": [s("a"), s("b"), n(7)]}}),
        json!({"pk": s("update-target"), "version": n(41), "owners": {"SS": ["alice", "bob"]}}),
    ];
    for original in &originals {
        seed(ops, &table, original.clone()).await;
    }
    let request = |valid: bool| {
        json!({"TransactItems": [
            {"ConditionCheck": {"TableName": table, "Key": {"pk": s("cc-target")}, "ConditionExpression": "#s = :expected", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":expected": s(if valid { "LOCKED" } else { "UNLOCKED" })}, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}},
            {"Put": {"TableName": table, "Item": {"pk": s("put-target"), "tags": {"L": [s("replaced")]}}, "ConditionExpression": if valid { "attribute_exists(pk)" } else { "attribute_not_exists(pk)" }, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}},
            {"Update": {"TableName": table, "Key": {"pk": s("update-target")}, "UpdateExpression": "SET version = version + :one", "ConditionExpression": "version = :v", "ExpressionAttributeValues": {":one": n(1), ":v": n(if valid {41} else {99})}, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}},
            {"Delete": {"TableName": table, "Key": {"pk": s("delete-target-never-created")}, "ConditionExpression": if valid { "attribute_not_exists(pk)" } else { "attribute_exists(pk)" }, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}}
        ]})
    };
    let error = tx_write(ops, request(false)).await.unwrap_err();
    assert_cancelled(&error, &[("ConditionalCheckFailed", Some(CCF_MESSAGE)); 4]);
    for (index, original) in originals.iter().enumerate() {
        assert_eq!(&error.1["CancellationReasons"][index]["Item"], original);
        assert_eq!(
            pk_item(ops, &table, original["pk"]["S"].as_str().unwrap()).await,
            *original
        );
    }
    assert!(error.1["CancellationReasons"][3].get("Item").is_none());
    assert!(
        pk_item(ops, &table, "delete-target-never-created")
            .await
            .is_null()
    );
    tx_write(ops, request(true)).await.unwrap();
    assert_eq!(pk_item(ops, &table, "cc-target").await, originals[0]);
    assert_eq!(
        pk_item(ops, &table, "put-target").await,
        json!({"pk": s("put-target"), "tags": {"L": [s("replaced")]}})
    );
    let mut updated = originals[2].clone();
    updated["version"] = n(42);
    assert_eq!(pk_item(ops, &table, "update-target").await, updated);
    assert!(
        pk_item(ops, &table, "delete-target-never-created")
            .await
            .is_null()
    );
    store.finish().await;
}

/// AWS behavioral: stored operand types and paths cancel only after the
/// condition passes.
#[tokio::test]
async fn given_transactional_updates_when_stored_types_or_paths_are_invalid_then_reasons_and_state_match()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let wrong_type = "An operand in the update expression has an incorrect data type";
    let invalid_path = "The document path provided in the update expression is invalid for update";
    let stored = json!({"pk": s("doc"), "s": s("text"), "n": n(5), "h": {"L": [s("a")]}});
    seed(ops, &table, stored.clone()).await;
    for (expression, values) in [
        ("ADD s :one", json!({":one": n(1)})),
        ("SET s = s - :one", json!({":one": n(1)})),
        (
            "SET n = list_append(n, :tail)",
            json!({":tail": {"L": [s("b")]}}),
        ),
    ] {
        let error = tx_write(ops, json!({"TransactItems": [
            put_member(&table, json!({"pk": s("sibling"), "v": n(1)})),
            {"Update": {"TableName": table, "Key": {"pk": s("doc")}, "UpdateExpression": expression, "ExpressionAttributeValues": values}}
        ]})).await.unwrap_err();
        assert_cancelled(
            &error,
            &[("None", None), ("ValidationError", Some(wrong_type))],
        );
        assert_eq!(
            error.1["CancellationReasons"],
            json!([{"Code": "None"}, {"Code": "ValidationError", "Message": wrong_type}])
        );
        assert!(pk_item(ops, &table, "sibling").await.is_null());
        assert_eq!(pk_item(ops, &table, "doc").await, stored);
    }
    tx_write(ops, json!({"TransactItems": [
        put_member(&table, json!({"pk": s("sibling"), "v": n(1)})),
        {"Update": {"TableName": table, "Key": {"pk": s("doc")}, "UpdateExpression": "ADD n :one SET h = list_append(h, :tail)", "ExpressionAttributeValues": {":one": n(1), ":tail": {"L": [s("b")]}}}}
    ]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "sibling").await,
        json!({"pk": s("sibling"), "v": n(1)})
    );
    assert_eq!(
        pk_item(ops, &table, "doc").await,
        json!({"pk": s("doc"), "s": s("text"), "n": n(6), "h": {"L": [s("a"), s("b")]}})
    );
    let stored = json!({"pk": s("paths"), "m": {"M": {"x": n(1)}}, "l": {"L": [n(1)]}});
    seed(ops, &table, stored.clone()).await;
    for expression in ["SET m.x.y = :v", "SET l.x = :v", "SET l[0].child = :v"] {
        let error = tx_write(ops, json!({"TransactItems": [
            put_member(&table, json!({"pk": s("path-sibling"), "v": n(1)})),
            {"Update": {"TableName": table, "Key": {"pk": s("paths")}, "UpdateExpression": expression, "ExpressionAttributeValues": {":v": n(2)}, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}}
        ]})).await.unwrap_err();
        assert_cancelled(
            &error,
            &[("None", None), ("ValidationError", Some(invalid_path))],
        );
        assert_eq!(
            error.1["CancellationReasons"],
            json!([{"Code": "None"}, {"Code": "ValidationError", "Message": invalid_path}])
        );
        assert!(pk_item(ops, &table, "path-sibling").await.is_null());
        assert_eq!(pk_item(ops, &table, "paths").await, stored);
    }
    tx_write(ops, json!({"TransactItems": [
        put_member(&table, json!({"pk": s("path-sibling"), "v": n(1)})),
        {"Update": {"TableName": table, "Key": {"pk": s("paths")}, "UpdateExpression": "SET m.y = :v, l[0] = :v", "ExpressionAttributeValues": {":v": n(2)}}}
    ]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "paths").await,
        json!({"pk": s("paths"), "m": {"M": {"x": n(1), "y": n(2)}}, "l": {"L": [n(2)]}})
    );
    assert_eq!(
        pk_item(ops, &table, "path-sibling").await,
        json!({"pk": s("path-sibling"), "v": n(1)})
    );
    let original = json!({"pk": s("counter"), "n": s("not-a-number"), "status": s("ON")});
    seed(ops, &table, original.clone()).await;
    for (expected, sibling, all_old) in [
        ("OFF", false, true),
        ("ON", false, false),
        ("OFF", true, false),
    ] {
        let mut update = json!({"TableName": table, "Key": {"pk": s("counter")}, "UpdateExpression": "SET n = n + :one", "ConditionExpression": "#s = :expected", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":one": n(1), ":expected": s(expected)}});
        if all_old {
            update["ReturnValuesOnConditionCheckFailure"] = json!("ALL_OLD");
        }
        let mut actions = vec![json!({"Update": update})];
        if sibling {
            actions.push(put_member(&table, json!({"pk": s("condition-sibling")})));
        }
        let error = tx_write(ops, json!({"TransactItems": actions}))
            .await
            .unwrap_err();
        let mut reasons = vec![if expected == "ON" {
            ("ValidationError", Some(wrong_type))
        } else {
            ("ConditionalCheckFailed", Some(CCF_MESSAGE))
        }];
        if sibling {
            reasons.push(("None", None));
        }
        assert_cancelled(&error, &reasons);
        if all_old {
            assert_eq!(error.1["CancellationReasons"][0]["Item"], original);
        }
        assert_eq!(pk_item(ops, &table, "counter").await, original);
        assert!(pk_item(ops, &table, "condition-sibling").await.is_null());
    }
    seed(
        ops,
        &table,
        json!({"pk": s("numeric"), "n": n(5), "status": s("ON")}),
    )
    .await;
    tx_write(ops, json!({"TransactItems": [{"Update": {"TableName": table, "Key": {"pk": s("numeric")}, "UpdateExpression": "SET n = n + :one", "ConditionExpression": "#s = :expected", "ExpressionAttributeNames": {"#s": "status"}, "ExpressionAttributeValues": {":one": n(1), ":expected": s("ON")}}}]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "numeric").await,
        json!({"pk": s("numeric"), "n": n(6), "status": s("ON")})
    );
    store.finish().await;
}

/// AWS behavioral: absent ConditionCheck does not create its target; duplicate
/// action targets fail before writes.
#[tokio::test]
async fn given_condition_checks_when_absent_or_repeated_target_then_checks_do_not_create_or_partially_write()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let check = |pk: &str| json!({"ConditionCheck": {"TableName": table, "Key": {"pk": s(pk)}, "ConditionExpression": "attribute_not_exists(pk)"}});
    tx_write(ops, json!({"TransactItems": [check("ghost"), put_member(&table, json!({"pk": s("after-ghost"), "v": s("ok")}))]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "after-ghost").await,
        json!({"pk": s("after-ghost"), "v": s("ok")})
    );
    assert!(pk_item(ops, &table, "ghost").await.is_null());
    let error = tx_write(ops, json!({"TransactItems": [check("after-ghost"), put_member(&table, json!({"pk": s("after-present")}))]})).await.unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert!(pk_item(ops, &table, "after-present").await.is_null());
    seed(ops, &table, json!({"pk": s("order"), "version": n(1)})).await;
    let update = |version: u32| json!({"Update": {"TableName": table, "Key": {"pk": s("order")}, "UpdateExpression": "SET version = :next", "ConditionExpression": "version = :v", "ExpressionAttributeValues": {":v": n(version), ":next": n(version + 1)}}});
    let error = tx_write(ops, json!({"TransactItems": [
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("order")}, "ConditionExpression": "version = :v", "ExpressionAttributeValues": {":v": n(1)}}},
        update(1), put_member(&table, json!({"pk": s("marker-split")}))
    ]})).await.unwrap_err();
    assert_validation(
        &error,
        "Transaction request cannot include multiple operations on one item",
    );
    assert_eq!(
        pk_item(ops, &table, "order").await,
        json!({"pk": s("order"), "version": n(1)})
    );
    assert!(pk_item(ops, &table, "marker-split").await.is_null());
    tx_write(ops, json!({"TransactItems": [update(1), put_member(&table, json!({"pk": s("marker-folded")}))]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "order").await,
        json!({"pk": s("order"), "version": n(2)})
    );
    assert_eq!(
        pk_item(ops, &table, "marker-folded").await,
        json!({"pk": s("marker-folded")})
    );
    let error = tx_write(
        ops,
        json!({"TransactItems": [update(1), put_member(&table, json!({"pk": s("marker-stale")}))]}),
    )
    .await
    .unwrap_err();
    assert_cancelled(
        &error,
        &[
            ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ("None", None),
        ],
    );
    assert_eq!(
        pk_item(ops, &table, "order").await,
        json!({"pk": s("order"), "version": n(2)})
    );
    assert!(pk_item(ops, &table, "marker-stale").await.is_null());
    store.finish().await;
}

/// AWS behavioral: mixed-table reads retain missing response slots and exact
/// projection fields.
#[tokio::test]
async fn given_transactional_gets_when_empty_or_mixed_tables_then_validation_and_response_order_match()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let a = new_table(&store).await;
    let b = new_table(&store).await;
    let error = tx_get(ops, json!({"TransactItems": []})).await.unwrap_err();
    assert_validation(
        &error,
        "1 validation error detected: Value at 'TransactItems' failed to satisfy constraint: \
         Member must have length greater than or equal to 1",
    );
    seed(ops, &a, json!({"pk": s("same"), "src": s("a"), "v": n(10)})).await;
    seed(ops, &b, json!({"pk": s("same"), "src": s("b"), "v": n(20)})).await;
    let response = tx_get(
        ops,
        json!({"TransactItems": [
            {"Get": {"TableName": a, "Key": {"pk": s("same")}}},
            {"Get": {"TableName": b, "Key": {"pk": s("same")}}},
            {"Get": {"TableName": a, "Key": {"pk": s("missing")}}}
        ]}),
    )
    .await
    .unwrap();
    assert_eq!(
        response["Responses"],
        json!([
            {"Item": {"pk": s("same"), "src": s("a"), "v": n(10)}},
            {"Item": {"pk": s("same"), "src": s("b"), "v": n(20)}}, {}
        ])
    );
    let response = tx_get(ops, json!({"TransactItems": [{"Get": {"TableName": a, "Key": {"pk": s("same")}, "ProjectionExpression": "src, v"}}]})).await.unwrap();
    assert_eq!(
        response["Responses"],
        json!([{"Item": {"src": s("a"), "v": n(10)}}])
    );
    let numeric = name_of(&unique_table_name());
    ops.create_table(CreateTableRequest::try_from(json!({"TableName": numeric, "BillingMode": "PAY_PER_REQUEST", "AttributeDefinitions": [{"AttributeName": "slot", "AttributeType": "N"}], "KeySchema": [{"AttributeName": "slot", "KeyType": "HASH"}]})).unwrap()).await.unwrap();
    let mut gets = Vec::new();
    let mut expected = Vec::new();
    for index in 0..100 {
        let label = if index == 50 {
            "fifty".to_owned()
        } else {
            format!("label-{index}")
        };
        let stored = json!({"slot": n(index), "label": s(&label)});
        seed(ops, &numeric, stored.clone()).await;
        gets.push(json!({"Get": {"TableName": numeric, "Key": {"slot": n(index)}}}));
        expected.push(json!({"Item": stored}));
    }
    let single = tx_get(
        ops,
        json!({"TransactItems": [{"Get": {"TableName": numeric, "Key": {"slot": n(50)}}}]}),
    )
    .await
    .unwrap();
    assert_eq!(
        single["Responses"],
        json!([{"Item": {"slot": n(50), "label": s("fifty")}}])
    );
    gets.reverse();
    expected.reverse();
    let ordered = tx_get(ops, json!({"TransactItems": gets})).await.unwrap();
    assert_eq!(ordered["Responses"], json!(expected));
    let error = tx_get(ops, json!({"TransactItems": (0..101).map(|index| json!({"Get": {"TableName": numeric, "Key": {"slot": n(index)}}})).collect::<Vec<_>>()})).await.unwrap_err();
    assert_validation(
        &error,
        "1 validation error detected: Value at 'TransactItems' failed to satisfy constraint: \
         Member must have length less than or equal to 100",
    );
    store.finish().await;
}

/// AWS behavioral: expression name boundaries on transactional Get, Check, Put
/// and Update.
#[tokio::test]
async fn given_transactional_expression_names_when_length_crosses_limit_then_rejection_preserves_items()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let longest = "q".repeat(65_535);
    let over = "q".repeat(65_536);
    let original = json!({"pk": s("anchor"), &longest: s("present"), "colour": s("teal")});
    seed(ops, &table, original.clone()).await;
    for (name, expected) in [
        (longest.as_str(), None),
        (
            over.as_str(),
            Some("Attribute name is too large, must be less than 65536 bytes for key #n"),
        ),
        (
            "",
            Some(
                "ExpressionAttributeNames contains invalid value: Empty attribute name for key #n",
            ),
        ),
        ("colour", None),
    ] {
        let get = tx_get(ops, json!({"TransactItems": [{"Get": {"TableName": table, "Key": {"pk": s("anchor")}, "ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": name}}}]})).await;
        if let Some(expected) = expected {
            assert_validation(&get.unwrap_err(), expected);
        } else {
            assert_eq!(
                get.unwrap()["Responses"],
                json!([{"Item": {name: original[name]}}])
            );
        }
        let marker = if name == longest {
            "at-limit"
        } else if name == over {
            "over-limit"
        } else if name.is_empty() {
            "empty-name"
        } else {
            "short-name"
        };
        let check = tx_write(ops, json!({"TransactItems": [
            {"ConditionCheck": {"TableName": table, "Key": {"pk": s("anchor")}, "ConditionExpression": "attribute_exists(#n)", "ExpressionAttributeNames": {"#n": name}}},
            put_member(&table, json!({"pk": s(marker), "v": s("written")}))
        ]})).await;
        if let Some(expected) = expected {
            assert_validation(&check.unwrap_err(), expected);
            assert!(pk_item(ops, &table, marker).await.is_null());
        } else {
            check.unwrap();
            assert_eq!(
                pk_item(ops, &table, marker).await,
                json!({"pk": s(marker), "v": s("written")})
            );
        }
    }
    assert_eq!(pk_item(ops, &table, "anchor").await, original);
    let replacement = json!({"pk": s("anchor"), "phase": s("replaced")});
    let put = |name: &str, condition: &str| json!({"TransactItems": [{"Put": {"TableName": table, "Item": replacement, "ConditionExpression": condition, "ExpressionAttributeNames": {"#n": name}}}]});
    let error = tx_write(ops, put(&over, "attribute_not_exists(#n)"))
        .await
        .unwrap_err();
    assert_validation(
        &error,
        "Attribute name is too large, must be less than 65536 bytes for key #n",
    );
    assert_eq!(pk_item(ops, &table, "anchor").await, original);
    tx_write(ops, put(&longest, "attribute_exists(#n)"))
        .await
        .unwrap();
    assert_eq!(pk_item(ops, &table, "anchor").await, replacement);
    let update = |name: &str| json!({"TransactItems": [{"Update": {"TableName": table, "Key": {"pk": s("anchor")}, "UpdateExpression": "SET #n = :v", "ExpressionAttributeNames": {"#n": name}, "ExpressionAttributeValues": {":v": n(42)}}}]});
    let error = tx_write(ops, update(&over)).await.unwrap_err();
    assert_validation(
        &error,
        "Attribute name is too large, must be less than 65536 bytes for key #n",
    );
    assert_eq!(pk_item(ops, &table, "anchor").await, replacement);
    tx_write(ops, update(&longest)).await.unwrap();
    let mut updated = replacement;
    updated[&longest] = n(42);
    assert_eq!(pk_item(ops, &table, "anchor").await, updated);
    store.finish().await;
}

/// AWS behavioral: nested map names in items and condition values share the
/// byte limit.
#[tokio::test]
async fn given_transactional_map_keys_when_length_exceeds_limit_then_no_member_is_written() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let longest = "w".repeat(65_535);
    let over = "w".repeat(65_536);
    let original =
        json!({"pk": s("target"), "doc": {"M": {&longest: s("alpha")}}, "version": n(1)});
    tx_write(
        ops,
        json!({"TransactItems": [put_member(&table, original.clone())]}),
    )
    .await
    .unwrap();
    assert_eq!(pk_item(ops, &table, "target").await, original);
    let replacement = json!({"pk": s("target"), "label": s("matched"), "version": n(2)});
    let guarded = |name: &str, value: &str| json!({"Put": {"TableName": table, "Item": replacement, "ConditionExpression": "#d = :expected", "ExpressionAttributeNames": {"#d": "doc"}, "ExpressionAttributeValues": {":expected": {"M": {name: s(value)}}}}});
    let error = tx_write(ops, json!({"TransactItems": [guarded(&longest, "beta")]}))
        .await
        .unwrap_err();
    assert_cancelled(&error, &[("ConditionalCheckFailed", Some(CCF_MESSAGE))]);
    tx_write(ops, json!({"TransactItems": [guarded(&longest, "alpha")]}))
        .await
        .unwrap();
    assert_eq!(pk_item(ops, &table, "target").await, replacement);
    for bad_action in [
        guarded(&over, "alpha"),
        put_member(
            &table,
            json!({"pk": s("over-limit"), "doc": {"M": {&over: s("too long")}}}),
        ),
    ] {
        let error = tx_write(ops, json!({"TransactItems": [put_member(&table, json!({"pk": s("bystander")})), bad_action]})).await.unwrap_err();
        assert_validation(
            &error,
            "Attribute name is too large, must be less than 65536 bytes",
        );
        assert!(pk_item(ops, &table, "bystander").await.is_null());
        assert!(pk_item(ops, &table, "over-limit").await.is_null());
        assert_eq!(pk_item(ops, &table, "target").await, replacement);
    }
    store.finish().await;
}

/// AWS behavioral: per-item ALL_OLD opt-in across all four action kinds.
#[tokio::test]
async fn given_four_failed_conditions_when_old_values_are_requested_per_slot_then_only_opted_in_items_return()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let originals = ["A", "B", "C", "D"].map(|pk| json!({"pk": s(pk), "ver": n(1), "tag": s(pk)}));
    for original in &originals {
        seed(ops, &table, original.clone()).await;
    }
    for old_mode in 0..3 {
        let mut actions = vec![put_member(&table, json!({"pk": s("E"), "tag": s("echo")}))];
        for (index, kind) in ["ConditionCheck", "Update", "Delete", "Put"]
            .iter()
            .enumerate()
        {
            let mut action = json!({"TableName": table,
                "ConditionExpression": "ver = :stale", "ExpressionAttributeValues": {":stale": n(99)}});
            if *kind == "Put" {
                action["Item"] = json!({"pk": s("D"), "ver": n(2), "tag": s("clobbered")});
            } else {
                action["Key"] = json!({"pk": originals[index]["pk"]});
            }
            if *kind == "Update" {
                action["UpdateExpression"] = json!("SET tag = :new");
                action["ExpressionAttributeValues"][":new"] = s("clobbered");
            }
            if old_mode == 2 || (old_mode == 1 && index % 2 == 0) {
                action["ReturnValuesOnConditionCheckFailure"] = json!("ALL_OLD");
            }
            actions.push(json!({*kind: action}));
        }
        let error = tx_write(ops, json!({"TransactItems": actions}))
            .await
            .unwrap_err();
        assert_cancelled(
            &error,
            &[
                ("None", None),
                ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
                ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
                ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
                ("ConditionalCheckFailed", Some(CCF_MESSAGE)),
            ],
        );
        let reasons = error.1["CancellationReasons"].as_array().unwrap();
        assert_eq!(reasons[0], json!({"Code": "None"}));
        for (index, original) in originals.iter().enumerate() {
            if old_mode == 2 || (old_mode == 1 && index % 2 == 0) {
                assert_eq!(&reasons[index + 1]["Item"], original);
            } else {
                assert!(reasons[index + 1].get("Item").is_none());
            }
            assert_eq!(
                pk_item(ops, &table, original["pk"]["S"].as_str().unwrap()).await,
                *original
            );
        }
        assert!(pk_item(ops, &table, "E").await.is_null());
    }
    tx_write(ops, json!({"TransactItems": [
        put_member(&table, json!({"pk": s("E"), "tag": s("echo")})),
        {"ConditionCheck": {"TableName": table, "Key": {"pk": s("A")}, "ConditionExpression": "ver = :v", "ExpressionAttributeValues": {":v": n(1)}}},
        {"Update": {"TableName": table, "Key": {"pk": s("B")}, "UpdateExpression": "SET tag = :new", "ConditionExpression": "ver = :v", "ExpressionAttributeValues": {":v": n(1), ":new": s("updated")}}},
        {"Delete": {"TableName": table, "Key": {"pk": s("C")}, "ConditionExpression": "ver = :v", "ExpressionAttributeValues": {":v": n(1)}}},
        {"Put": {"TableName": table, "Item": {"pk": s("D"), "ver": n(2), "tag": s("updated")}, "ConditionExpression": "ver = :v", "ExpressionAttributeValues": {":v": n(1)}}}
    ]})).await.unwrap();
    assert_eq!(
        pk_item(ops, &table, "E").await,
        json!({"pk": s("E"), "tag": s("echo")})
    );
    assert_eq!(pk_item(ops, &table, "A").await, originals[0]);
    assert_eq!(
        pk_item(ops, &table, "B").await,
        json!({"pk": s("B"), "ver": n(1), "tag": s("updated")})
    );
    assert!(pk_item(ops, &table, "C").await.is_null());
    assert_eq!(
        pk_item(ops, &table, "D").await,
        json!({"pk": s("D"), "ver": n(2), "tag": s("updated")})
    );
    store.finish().await;
}

/// AWS behavioral: 100 mixed actions across two tables, and the final-slot
/// cancellation.
#[tokio::test]
async fn given_hundred_mixed_actions_when_final_check_fails_then_no_writes_apply_and_valid_control_commits_all()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let ledger = new_table(&store).await;
    let journal = new_table(&store).await;
    let mut actions = Vec::new();
    for index in 0..25 {
        let credit = format!("credit-{index:02}");
        let close = format!("close-{index:02}");
        let audit = format!("audit-{index:02}");
        seed(ops, &ledger, json!({"pk": s(&credit), "balance": n(40)})).await;
        seed(ops, &ledger, json!({"pk": s(&close), "balance": n(0)})).await;
        seed(ops, &ledger, json!({"pk": s(&audit), "state": s("frozen")})).await;
        actions.push(json!({"Update": {"TableName": ledger, "Key": {"pk": s(&credit)}, "UpdateExpression": "SET balance = balance + :amount", "ConditionExpression": "attribute_exists(pk)", "ExpressionAttributeValues": {":amount": n(index + 1)}}}));
        actions.push(json!({"Delete": {"TableName": ledger, "Key": {"pk": s(&close)}, "ConditionExpression": "balance = :zero", "ExpressionAttributeValues": {":zero": n(0)}}}));
        actions.push(put_member(
            &journal,
            json!({"pk": s(&format!("entry-{index:02}")), "closes": s(&close)}),
        ));
        actions.push(json!({"ConditionCheck": {"TableName": ledger, "Key": {"pk": s(&audit)}, "ConditionExpression": "#st = :frozen", "ExpressionAttributeNames": {"#st": "state"}, "ExpressionAttributeValues": {":frozen": s("frozen")}}}));
    }
    assert_eq!(actions.len(), 100);
    actions[99]["ConditionCheck"]["ExpressionAttributeValues"][":frozen"] = s("changed");
    let error = tx_write(ops, json!({"TransactItems": actions}))
        .await
        .unwrap_err();
    let mut reasons = vec![("None", None); 99];
    reasons.push(("ConditionalCheckFailed", Some(CCF_MESSAGE)));
    assert_cancelled(&error, &reasons);
    for index in 0..25 {
        assert_eq!(
            pk_item(ops, &ledger, &format!("credit-{index:02}")).await,
            json!({"pk": s(&format!("credit-{index:02}")), "balance": n(40)})
        );
        assert_eq!(
            pk_item(ops, &ledger, &format!("close-{index:02}")).await,
            json!({"pk": s(&format!("close-{index:02}")), "balance": n(0)})
        );
        assert!(
            pk_item(ops, &journal, &format!("entry-{index:02}"))
                .await
                .is_null()
        );
    }
    actions[99]["ConditionCheck"]["ExpressionAttributeValues"][":frozen"] = s("frozen");
    tx_write(ops, json!({"TransactItems": actions}))
        .await
        .unwrap();
    for index in 0..25 {
        assert_eq!(
            pk_item(ops, &ledger, &format!("credit-{index:02}")).await,
            json!({"pk": s(&format!("credit-{index:02}")), "balance": n(41 + index)})
        );
        assert!(
            pk_item(ops, &ledger, &format!("close-{index:02}"))
                .await
                .is_null()
        );
        assert_eq!(
            pk_item(ops, &ledger, &format!("audit-{index:02}")).await,
            json!({"pk": s(&format!("audit-{index:02}")), "state": s("frozen")})
        );
        assert_eq!(
            pk_item(ops, &journal, &format!("entry-{index:02}")).await,
            json!({"pk": s(&format!("entry-{index:02}")), "closes": s(&format!("close-{index:02}"))})
        );
    }
    assert_small_table_keys(
        ops,
        &ledger,
        (0..25)
            .flat_map(|index| [format!("credit-{index:02}"), format!("audit-{index:02}")])
            .collect(),
    )
    .await;
    assert_small_table_keys(
        ops,
        &journal,
        (0..25).map(|index| format!("entry-{index:02}")).collect(),
    )
    .await;
    store.finish().await;
}

#[tokio::test]
async fn given_table_without_stream_when_update_table_disables_stream_then_validation_exception() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let error = update_table(
        ops,
        json!({
            "TableName": table, "StreamSpecification": {"StreamEnabled": false}
        }),
    )
    .await
    .unwrap_err();
    assert_validation(
        &error,
        &format!("Table has no stream to disable: TableName: {table}"),
    );
    store.finish().await;
}

/// check_transact_write_items_update_shares_update_items_floor_bound_ceiling_at_a_short_key.py
/// check_transact_write_items_update_grows_item_over_size_limit.py
/// check_transact_write_items_update_over_size_limit_new_and_existing_item_both_regions.py
/// check_update_item_size_ceiling_counts_key_and_untouched_attribute_bytes.py
/// check_transact_write_items_put_over_item_size_limit.py
#[tokio::test]
async fn given_short_key_when_literal_exceeds_update_ceiling_then_whole_request_fails_before_mutation()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let message = "Item size to update has exceeded the maximum allowed size";
    for transaction in [false, true] {
        for (id, existing) in [("fresh", false), ("existing", true)] {
            let ceiling = ITEM_LIMIT_BYTES - "pk".len() - id.len() - "data".len();
            if existing {
                seed(ops, &table, json!({"pk":s(id),"data":s("old")})).await;
            }
            let request = |len| {
                json!({"TableName":table,"Key":{"pk":s(id)},"UpdateExpression":"SET #d = :v",
                "ExpressionAttributeNames":{"#d":"data"},"ExpressionAttributeValues":{":v":s(&"x".repeat(len))}})
            };
            let err = if transaction {
                let write = |len| json!({"TransactItems":[{"Update":request(len)},{"Put":{"TableName":table,"Item":{"pk":s("sibling")}}}]});
                // An oversized finished item cancels the transaction; an
                // oversized operand refuses the whole request.
                let cancelled = tx_write(ops, write(ceiling + 1)).await.unwrap_err();
                let cancelled = serde_json::to_string(&cancelled).unwrap();
                assert!(cancelled.contains("#TransactionCanceledException"));
                assert!(cancelled.contains(message));
                tx_write(ops, write(ITEM_LIMIT_BYTES - "data".len() + 1))
                    .await
                    .unwrap_err()
            } else {
                update_item(ops, request(ceiling + 1)).await.unwrap_err()
            };
            assert_validation(&err, message);
            assert_eq!(
                pk_item(ops, &table, id).await,
                if existing {
                    json!({"pk":s(id),"data":s("old")})
                } else {
                    Value::Null
                }
            );
            assert_eq!(pk_item(ops, &table, "sibling").await, Value::Null);
            if transaction {
                tx_write(ops, json!({"TransactItems":[{"Update":request(ceiling)}]}))
                    .await
                    .unwrap();
            } else {
                update_item(ops, request(ceiling)).await.unwrap();
            }
            assert_eq!(
                pk_item(ops, &table, id).await["data"]["S"]
                    .as_str()
                    .unwrap()
                    .len(),
                ceiling
            );
            delete_item(ops, json!({"TableName":table,"Key":{"pk":s(id)}}))
                .await
                .unwrap();
        }
    }
    let oversized = data_item(
        "over-limit",
        ITEM_LIMIT_BYTES + 1 - data_item_size("over-limit", 0),
        12,
    );
    let err = tx_write(ops, json!({"TransactItems":[put_member(&table,oversized)]}))
        .await
        .unwrap_err();
    assert_validation(&err, "Item size has exceeded the maximum allowed size");
    assert_eq!(pk_item(ops, &table, "over-limit").await, Value::Null);
    store.finish().await;
}

/// check_update_item_set_remove_fixed_action_cost_ceiling.py
/// check_update_item_set_size_ceiling_bisected_and_stable.py
/// check_update_item_size_ceiling_counts_key_and_untouched_attribute_bytes.py
#[tokio::test]
async fn given_multiple_update_actions_when_one_byte_over_limit_then_previous_item_survives() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    for key_name in [
        "k",
        "partition_key_attribute_name_that_contributes_to_the_final_item_size",
    ] {
        let table = make_table(&store, key_name, None, false).await;
        let key = json!({(key_name):s("0")});
        for (expression, extra_values, result_names_and_values) in [
            ("SET v = :v", json!({}), 1),
            ("SET v1 = :one, v2 = :v", json!({":one":s("z")}), 5),
            ("SET v = :v REMOVE w", json!({}), 1),
            ("SET v = :v REMOVE ww", json!({}), 1),
        ] {
            for untouched_length in [0, 19, 20] {
                let mut before = key.clone();
                let mut retained_bytes = key_name.len() + 1;
                if untouched_length > 0 {
                    before["u"] = s(&"z".repeat(untouched_length));
                    retained_bytes += 1 + untouched_length;
                }
                if expression.ends_with("REMOVE w") {
                    before["w"] = s("present");
                }
                seed(ops, &table, before.clone()).await;
                let ceiling = ITEM_LIMIT_BYTES - result_names_and_values - retained_bytes;
                let request = |size| {
                    let mut values = extra_values.clone();
                    values[":v"] = s(&"x".repeat(size));
                    json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":values})
                };
                update_item(ops, request(ceiling)).await.unwrap();
                let saved = item(ops, &table, key.clone()).await;
                let target = if expression.contains("v2") { "v2" } else { "v" };
                assert_eq!(saved[target]["S"].as_str().unwrap().len(), ceiling);
                assert_eq!(saved["u"], before["u"]);
                assert!(saved.get("w").is_none());
                let err = update_item(ops, request(ceiling + 1)).await.unwrap_err();
                assert_validation(
                    &err,
                    "Item size to update has exceeded the maximum allowed size",
                );
                assert_eq!(item(ops, &table, key.clone()).await, saved);
            }
        }
    }
    store.finish().await;
}

/// check_update_item_addition_and_if_not_exists_overhead_ignores_growth_and_path_absence.py
#[tokio::test]
async fn given_update_with_numeric_assignment_when_precision_grows_then_the_string_has_less_room() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let key = json!({"pk":s("00000001")});
    let mut ceilings = Vec::new();
    for (clause, additional_values, existing) in [
        ("#n = :x", json!({":x":{"N":"98"}}), json!({"n":{"N":"0"}})),
        ("#n = :x", json!({":x":{"N":"198"}}), json!({"n":{"N":"0"}})),
        (
            "#n = :x + :y",
            json!({":x":{"N":"49"},":y":{"N":"49"}}),
            json!({"n":{"N":"0"}}),
        ),
        (
            "#n = :x + :y",
            json!({":x":{"N":"99"},":y":{"N":"99"}}),
            json!({"n":{"N":"0"}}),
        ),
        (
            "#n = if_not_exists(#n,:x)",
            json!({":x":s("a")}),
            json!({"n":s("a")}),
        ),
        ("#n = if_not_exists(#n,:x)", json!({":x":s("a")}), json!({})),
    ] {
        let request = |size| {
            let mut values = additional_values.clone();
            values[":v"] = s(&"x".repeat(size));
            json!({"TableName":table,"Key":key,"UpdateExpression":format!("SET v = :v, {clause}"),
                "ExpressionAttributeNames":{"#n":"n"},"ExpressionAttributeValues":values})
        };
        let mut base = key.clone();
        base.as_object_mut()
            .unwrap()
            .extend(existing.as_object().unwrap().clone());
        let (mut low, mut high) = (ITEM_LIMIT_BYTES - 256, ITEM_LIMIT_BYTES);
        while high - low > 1 {
            let size = (high + low) / 2;
            seed(ops, &table, base.clone()).await;
            match update_item(ops, request(size)).await {
                Ok(_) => low = size,
                Err(err) => {
                    assert_validation(
                        &err,
                        "Item size to update has exceeded the maximum allowed size",
                    );
                    high = size;
                }
            }
        }
        seed(ops, &table, base.clone()).await;
        update_item(ops, request(low)).await.unwrap();
        let saved = item(ops, &table, key.clone()).await;
        assert_eq!(saved["v"]["S"].as_str().unwrap().len(), low);
        if additional_values[":y"]["N"] == "99" {
            assert_eq!(saved["n"], json!({"N":"198"}));
        }
        seed(ops, &table, base.clone()).await;
        let err = update_item(ops, request(high)).await.unwrap_err();
        assert_validation(
            &err,
            "Item size to update has exceeded the maximum allowed size",
        );
        assert_eq!(item(ops, &table, key.clone()).await, base);
        ceilings.push(low);
    }
    assert!(ceilings[0] > ceilings[1]);
    assert_eq!(ceilings[2], ceilings[3] + 1);
    assert_eq!(ceilings[4], ceilings[5]);
    store.finish().await;
}

/// check_concurrent_add_returns_exact_permutation_of_counter_values.py
/// check_concurrent_add_put_interleave_final_counter_matches_last_add.py
#[tokio::test]
async fn given_racing_adds_and_replacements_when_writes_complete_then_responses_explain_the_stored_counter()
 {
    let store = TestStore::new().await;
    let table = new_table(&store).await;
    let ops = &store.operations;
    for interleave in [false, true] {
        let pk = if interleave { "resets" } else { "increments" };
        put_item(
            ops,
            json!({"TableName":table,"Item":{"pk":s(pk),"a":n(0),"b":s("init")}}),
        )
        .await
        .unwrap();
        let replies=race(20,|i|{
            let ops=ops.clone();
            let table=table.clone();
            async move {
                if interleave && i%2==1 {
                    put_item(&ops,json!({"TableName":table,"Item":{"pk":s(pk),"a":n(0),"b":s("put")}})).await
                } else {
                    update_item(&ops,json!({"TableName":table,"Key":{"pk":s(pk)},"UpdateExpression":"ADD a :one","ExpressionAttributeValues":{":one":n(1)},"ReturnValues":"UPDATED_NEW"})).await
                }
            }
        }).await;
        let mut returned = Vec::new();
        for (index, reply) in replies.into_iter().enumerate() {
            let body = reply.unwrap();
            if !interleave || index % 2 == 0 {
                returned.push(
                    body["Attributes"]["a"]["N"]
                        .as_str()
                        .unwrap()
                        .parse::<usize>()
                        .unwrap(),
                );
            }
        }
        let item = pk_item(ops, &table, pk).await;
        let stored = item["a"]["N"].as_str().unwrap().parse::<usize>().unwrap();
        assert_eq!(item.as_object().unwrap().len(), 3);
        assert_eq!(item["pk"], s(pk));
        if interleave {
            assert_eq!(returned.len(), 10);
            assert_eq!(item["b"], s("put"));
            assert!(stored <= 10);
            assert!(stored == 0 || returned.contains(&stored));
        } else {
            returned.sort_unstable();
            assert_eq!(returned, (1..=20).collect::<Vec<_>>());
            assert_eq!(stored, 20);
        }
    }
    store.finish().await;
}

/// check_concurrent_conditional_put_distinct_writers_winner_matches_read.py
/// check_concurrent_put_item_last_writer_wins_without_condition.py
#[tokio::test]
async fn given_distinct_writers_when_puts_race_then_a_consistent_read_identifies_the_winning_payload()
 {
    let store = TestStore::new().await;
    let table = new_table(&store).await;
    let ops = &store.operations;
    for conditional in [true, false] {
        let key = if conditional { "new" } else { "overwrite" };
        let outcomes = race(if conditional { 20 } else { 10 }, |i| {
            let mut request =
                json!({"TableName":table,"Item":{"pk":s(key),"writer":s(&format!("worker{i}"))}});
            if conditional {
                request["ConditionExpression"] = json!("attribute_not_exists(pk)");
            }
            let ops = ops.clone();
            async move { put_item(&ops, request).await }
        })
        .await;
        let successful = winners(&outcomes);
        if conditional {
            assert_eq!(successful.len(), 1);
            for (_, error) in losers(&outcomes) {
                assert_ccf(error);
            }
        } else {
            assert_eq!(successful.len(), outcomes.len());
        }
        let final_item = pk_item(ops, &table, key).await;
        assert!(
            successful
                .iter()
                .any(|i| final_item == json!({"pk":s(key),"writer":s(&format!("worker{i}"))}))
        );
        assert_eq!(pk_item(ops, &table, key).await, final_item);
    }
    store.finish().await;
}

/// check_transact_delete_unknown_return_values_on_condition_check_failure_rejected.py
#[tokio::test]
async fn given_a_transactional_delete_when_return_mode_or_condition_changes_then_the_old_item_and_final_absence_match()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let key = json!({"pk":s("order-7")});
    let original = json!({"pk":s("order-7"),"qty":n(3),"state":s("open")});
    seed(ops, &table, original.clone()).await;
    let request = |state: &str, mode: &str| {
        json!({"TransactItems":[{"Delete":{
            "TableName":table,"Key":key,"ConditionExpression":"#s = :s",
            "ExpressionAttributeNames":{"#s":"state"},"ExpressionAttributeValues":{":s":s(state)},
            "ReturnValuesOnConditionCheckFailure":mode
        }}]})
    };
    let error = tx_write(ops, request("open", "ALL_NEW")).await.unwrap_err();
    assert_validation(
        &error,
        "1 validation error detected: Value 'ALL_NEW' at \
         'transactItems.1.member.delete.returnValuesOnConditionCheckFailure' failed to satisfy \
         constraint: Member must satisfy enum value set: [ALL_OLD, NONE]",
    );
    assert_eq!(item(ops, &table, key.clone()).await, original);
    let error = tx_write(ops, request("closed", "ALL_OLD"))
        .await
        .unwrap_err();
    assert_cancelled(&error, &[("ConditionalCheckFailed", Some(CCF_MESSAGE))]);
    assert_eq!(error.1["CancellationReasons"][0]["Item"], original);
    tx_write(ops, request("open", "ALL_OLD")).await.unwrap();
    assert!(item(ops, &table, key).await.is_null());
    store.finish().await;
}

#[tokio::test]
async fn given_invalid_members_when_transaction_runs_then_the_first_is_named_and_duplicates_come_last()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let valid = put_member(&table, json!({"pk": s("k1")}));
    let keyless = put_member(&table, json!({"other": s("x")}));
    let extra_key = json!({"Delete": {"TableName": table,
        "Key": {"pk": s("k3"), "extra": s("x")}}});
    for (members, reasons) in [
        (
            [valid.clone(), keyless.clone(), keyless.clone()],
            ["None", "ValidationError", "None"],
        ),
        (
            [valid.clone(), keyless, extra_key.clone()],
            ["None", "ValidationError", "None"],
        ),
        (
            [valid.clone(), valid, extra_key],
            ["None", "None", "ValidationError"],
        ),
    ] {
        let error = tx_write(ops, json!({"TransactItems": members}))
            .await
            .unwrap_err();
        assert_cancelled(&error, &reasons.map(|code| (code, None)));
        assert!(pk_item(ops, &table, "k1").await.is_null());
    }
    store.finish().await;
}

#[tokio::test]
async fn given_every_attempt_conflicting_when_transactions_run_then_members_name_the_conflict() {
    let (store, probe) = probed_store().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let write = json!({"TransactItems": [
        put_member(&table, json!({"pk": s("a")})),
        put_member(&table, json!({"pk": s("b")})),
    ]});
    let get = json!({"TransactItems": [{"Get": {"TableName": table, "Key": {"pk": s("a")}}}]});
    let conflict = (
        "TransactionConflict",
        Some("Transaction is ongoing for the item"),
    );

    probe.fail_commits.store(true, Ordering::SeqCst);
    let error = tx_write(ops, write.clone()).await.unwrap_err();
    assert_cancelled(&error, &[conflict, conflict]);
    let read = tx_get(ops, get).await;
    if cfg!(any(feature = "rocksdb", feature = "foundationdb")) {
        // A key-value read has no commit that could conflict.
        read.expect("snapshot read");
    } else {
        assert_cancelled(&read.unwrap_err(), &[conflict]);
    }
    // A single-item write keeps its own exception.
    let error = put_item(ops, json!({"TableName": table, "Item": {"pk": s("a")}}))
        .await
        .unwrap_err();
    assert_eq!(
        error.1["__type"],
        "com.amazonaws.dynamodb.v20120810#TransactionConflictException"
    );
    probe.fail_commits.store(false, Ordering::SeqCst);
    assert!(pk_item(ops, &table, "a").await.is_null());

    // A lost answer is not a conflict: the outcome stays unknown.
    probe.lose_next_answer.store(true, Ordering::SeqCst);
    let error = tx_write(ops, write).await.unwrap_err();
    assert!(
        error.1.get("CancellationReasons").is_none(),
        "{:?}",
        error.1
    );
    assert_eq!(pk_item(ops, &table, "b").await, json!({"pk": s("b")}));
    store.finish().await;
}

#[tokio::test]
async fn given_large_stored_items_when_deleted_or_checked_in_one_transaction_then_only_the_request_size_counts()
 {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let keys = (0..11u64)
        .map(|i| {
            let pk = format!("big-{i:02}");
            (json!({"pk": s(&pk)}), data_item(&pk, 390 * 1024, 500 + i))
        })
        .collect::<Vec<_>>();
    for (_, item) in &keys {
        seed(ops, &table, item.clone()).await;
    }
    let checks = keys
        .iter()
        .map(|(key, _)| {
            json!({"ConditionCheck": {"TableName": table, "Key": key,
                "ConditionExpression": "attribute_exists(pk)"}})
        })
        .collect::<Vec<_>>();
    tx_write(ops, json!({"TransactItems": checks}))
        .await
        .expect("stored sizes are not charged to checks");
    let deletes = keys
        .iter()
        .map(|(key, _)| json!({"Delete": {"TableName": table, "Key": key}}))
        .collect::<Vec<_>>();
    tx_write(ops, json!({"TransactItems": deletes}))
        .await
        .expect("stored sizes are not charged to deletes");
    assert!(item(ops, &table, keys[0].0.clone()).await.is_null());

    // Small updates of large items succeed: resolved sizes are not charged.
    for (_, item) in &keys {
        seed(ops, &table, item.clone()).await;
    }
    let small = keys
        .iter()
        .map(|(key, _)| {
            json!({"Update": {"TableName": table, "Key": key,
                "UpdateExpression": "SET touched = :t",
                "ExpressionAttributeValues": {":t": n(1)}}})
        })
        .collect::<Vec<_>>();
    tx_write(ops, json!({"TransactItems": small}))
        .await
        .expect("resolved update sizes are not charged");

    // Expression values are carried by the request and count toward 4 MB.
    let updates = keys
        .iter()
        .map(|(key, item)| {
            json!({"Update": {"TableName": table, "Key": key,
                "UpdateExpression": "SET #d = :d",
                "ExpressionAttributeNames": {"#d": "data"},
                "ExpressionAttributeValues": {":d": item["data"]}}})
        })
        .collect::<Vec<_>>();
    let aggregate = 11 * (390 * 1024 + "pk".len() + "big-00".len());
    let error = tx_write(ops, json!({"TransactItems": updates}))
        .await
        .unwrap_err();
    assert_validation(
        &error,
        &format!("Transaction payload size cannot exceed 4MB. Payload Size: {aggregate}"),
    );
    store.finish().await;
}

#[tokio::test]
async fn given_large_items_when_transact_get_projects_them_then_only_returned_bytes_count() {
    let store = TestStore::new().await;
    let ops = &store.operations;
    let table = new_table(&store).await;
    let keys = (0..11u64)
        .map(|i| format!("big-{i:02}"))
        .collect::<Vec<_>>();
    for (i, pk) in keys.iter().enumerate() {
        seed(ops, &table, data_item(pk, 390 * 1024, 600 + i as u64)).await;
    }
    let gets = keys
        .iter()
        .map(|pk| {
            json!({"Get": {"TableName": table, "Key": {"pk": s(pk)},
                "ProjectionExpression": "pk"}})
        })
        .collect::<Vec<_>>();
    let response = tx_get(ops, json!({"TransactItems": gets}))
        .await
        .expect("the projected response is tiny");
    for (response, pk) in response["Responses"].as_array().unwrap().iter().zip(&keys) {
        assert_eq!(response["Item"], json!({"pk": s(pk)}));
    }
    store.finish().await;
}
